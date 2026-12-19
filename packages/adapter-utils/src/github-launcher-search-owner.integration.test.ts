// Black box: the generated gh launcher runs as its own process, as a runtime installs it,
// and asks a real HTTP broker for a credential. The test reads only what crosses those
// boundaries: the repository hint the broker receives, the token the next gh receives,
// the exit code and stderr. When a run can use two GitHub accounts, a gh search that
// names an owner must ask for that owner's account.
import { execFile } from "node:child_process";
import { createServer } from "node:http";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { githubBrokerEnvironment, githubLauncherSource } from "./github-launcher.js";

const exec = promisify(execFile);

describe("gh launcher: the owner a search or repo list names chooses the account", () => {
  let root = "", checkout = "", empty = "", bin = "", real = "", port = 0;
  const hints: Array<string | undefined> = [];
  let close: () => Promise<void> = async () => {};

  beforeAll(async () => {
    root = await mkdtemp(path.join(os.tmpdir(), "paperclip-gh-search-owner-"));
    bin = path.join(root, "managed"); real = path.join(root, "real");
    checkout = path.join(root, "checkout"); empty = path.join(root, "no-checkout");
    for (const directory of [bin, real, checkout, empty]) await mkdir(directory);
    await exec("git", ["init", "-q", checkout]);
    await exec("git", ["-C", checkout, "remote", "add", "origin", "https://github.com/example-org/fetch.git"]);
    await writeFile(path.join(bin, "gh"), githubLauncherSource(), { mode: 0o700 });
    // The next gh in PATH prints the token it was given, so the test sees which account ran.
    await writeFile(path.join(real, "gh"), `#!${process.execPath}\nprocess.stdout.write(process.env.GH_TOKEN || '');\n`, { mode: 0o700 });
    const server = createServer((req, res) => {
      const header = req.headers["x-paperclip-github-repository"];
      const repository = typeof header === "string" ? header : undefined;
      hints.push(repository);
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ status: "available", env: { GH_TOKEN: `token-${repository ?? "default"}` } }));
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    port = (server.address() as { port: number }).port;
    close = () => new Promise<void>(resolve => server.close(() => resolve()));
  });
  afterAll(async () => {
    await close();
    if (root) await rm(root, { recursive: true, force: true });
  });

  const run = async (args: string[], options: { cwd?: string; ghRepo?: string } = {}) => {
    hints.length = 0;
    const env: NodeJS.ProcessEnv = {
      ...process.env,
      ...githubBrokerEnvironment({}, { url: `http://127.0.0.1:${port}`, token: "run-capability" }),
      PATH: `${bin}:${real}:${process.env.PATH}`,
    };
    delete env.GH_REPO;
    if (options.ghRepo) env.GH_REPO = options.ghRepo;
    try {
      const { stdout, stderr } = await exec(path.join(bin, "gh"), args, { cwd: options.cwd ?? empty, env });
      return { code: 0, stdout, stderr, hints: [...hints] };
    } catch (error) {
      const failed = error as { code?: number; stdout?: string; stderr?: string };
      return { code: failed.code ?? -1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "", hints: [...hints] };
    }
  };

  it.each<[string, string[], { cwd?: "checkout"; ghRepo?: string }, string]>([
    ["--owner, no checkout (the reported command)", ["search", "repos", "app", "--owner", "Example-Org", "--json", "fullName"], {}, "example-org"],
    ["--owner=", ["search", "prs", "shell credential test", "--owner=Example-Org"], {}, "example-org"],
    ["--owner before GH_REPO and the checkout", ["search", "prs", "x", "--owner", "second-org"], { cwd: "checkout", ghRepo: "example-org/env" }, "second-org"],
    ["the same owner named twice", ["search", "issues", "x", "--owner", "Example-Org,example-org"], {}, "example-org"],
    ["org: in the query", ["search", "issues", "org:Example-Org", "label:bug"], {}, "example-org"],
    ["org: after other words in one argument", ["search", "issues", "crash org:Example-Org"], {}, "example-org"],
    ["user: as its own word", ["search", "commits", "fix", "user:second-org"], {}, "second-org"],
    ["one repo: in the query", ["search", "code", "repo:Example-Org/App", "launcher"], {}, "example-org/app"],
    ["a query after a switch", ["search", "issues", "--locked", "org:example-org"], {}, "example-org"],
    ["a query after a short flag and its value", ["search", "repos", "-L", "5", "user:example-org"], {}, "example-org"],
    ["a query after --", ["search", "issues", "--", "crash", "org:example-org"], {}, "example-org"],
    ["org: in a group of its own", ["search", "issues", "crash", "(org:second-org)"], {}, "second-org"],
    ["repo: and its own owner", ["search", "prs", "repo:example-org/app", "--owner", "example-org"], {}, "example-org"],
    ["gh repo list <owner>", ["repo", "list", "Example-Org", "--json", "name", "-L", "5"], { cwd: "checkout" }, "example-org"],
    ["gh repo list with flags first", ["repo", "list", "--limit", "5", "second-org"], {}, "second-org"],
  ])("routes %s to the owner it names", async (_name, args, options, expected) => {
    const result = await run(args, { ...options, cwd: options.cwd === "checkout" ? checkout : empty });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected] });
    expect(result.stderr).toBe("");
  });

  it.each([
    [["search", "repos", "x", "--owner", "example-org", "--owner", "second-org"]],
    [["search", "repos", "x", "--owner", "example-org,second-org"]],
    [["search", "issues", "org:example-org", "--owner", "second-org"]],
    [["search", "code", "repo:example-org/app", "repo:second-org/app"]],
    [["search", "issues", "https://github.com/third-org/app", "--owner", "example-org", "--owner", "second-org"]],
    [["search", "issues", "(org:example-org", "OR", "org:second-org)"]],
    [["search", "issues", "needle", "--owner", "example-org,second-org\r"]],
  ])("refuses a search across two owners before any credential is asked: %j", async args => {
    const result = await run(args);
    expect(result).toMatchObject({ code: 1, stdout: "", hints: [] });
    expect(result.stderr).toContain("owner_target_ambiguous");
    expect(result.stderr).toContain("example-org, second-org");
  });

  // A flag's value, a quoted phrase, a negated qualifier and a value gh quotes are not owners for
  // GitHub, so they choose no account: the search keeps the owner it names, or else its checkout.
  it.each<[string, string[], string]>([
    ["--label org:<other> with --owner", ["search", "issues", "crash", "--label", "org:second-org", "--owner", "example-org"], "example-org"],
    ["--label org:<other> alone", ["search", "issues", "crash", "--label", "org:second-org"], "example-org/fetch"],
    ["--label repo:<word>", ["search", "issues", "--label", "repo:triage", "crash"], "example-org/fetch"],
    ["org: inside a quoted phrase, with --owner", ["search", "issues", '"error org:second-org"', "--owner", "example-org"], "example-org"],
    ["org: whose text gh quotes as one value", ["search", "issues", "org:second-org crash"], "example-org/fetch"],
    ["NOT org:<other>", ["search", "issues", "crash", "NOT", "org:second-org"], "example-org/fetch"],
    ["NOT (org:<other>)", ["search", "issues", "crash", "NOT", "(org:second-org)"], "example-org/fetch"],
    ["-org:<other>", ["search", "issues", "--", "crash", "-org:second-org"], "example-org/fetch"],
    ["gh repo list <a login the server cannot take>", ["repo", "list", "example_corp"], "example-org/fetch"],
    ["a GitHub URL in the query, with --owner", ["search", "issues", "https://github.com/second-org/app/issues/1", "--owner", "example-org"], "example-org"],
    ["a GitHub URL in the query alone", ["search", "code", "https://github.com/second-org/app"], "example-org/fetch"],
  ])("does not read %s as the owner", async (_name, args, expected) => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: "" });
  });

  // NOT before a group, or a '-' on it, negates every qualifier in the group, at any depth. None of
  // them chooses the account, refuses the search or hides an owner named outside the group.
  it.each<[string, string[], string]>([
    ["NOT (org:<a> OR org:<b>)", ["search", "issues", "crash", "NOT", "(org:example-org", "OR", "org:second-org)"], "example-org/fetch"],
    ["NOT (org:<a> OR org:<b>) with --owner", ["search", "issues", "crash", "NOT", "(org:example-org", "OR", "org:second-org)", "--owner", "third-org"], "third-org"],
    ["NOT (three owners)", ["search", "issues", "NOT", "(org:example-org", "OR", "org:second-org", "OR", "org:third-org)"], "example-org/fetch"],
    ["-(org:<a> OR org:<b>)", ["search", "issues", "--", "crash", "-(org:example-org", "OR", "org:second-org)"], "example-org/fetch"],
    ["NOT (repo:<a> OR repo:<b>)", ["search", "code", "NOT", "(repo:example-org/x", "OR", "repo:second-org/y)"], "example-org/fetch"],
    ["org:<c> before the negated group", ["search", "issues", "org:third-org", "NOT", "(org:example-org", "OR", "org:second-org)"], "third-org"],
    ["org:<c> after the negated group", ["search", "issues", "NOT", "(crash", "OR", "org:second-org)", "org:third-org"], "third-org"],
    ["a group nested in a negated group", ["search", "issues", "NOT", "(crash", "OR", "(org:second-org", "OR", "org:third-org))"], "example-org/fetch"],
    ["a negated group left open to the end", ["search", "issues", "org:third-org", "NOT", "(crash", "OR", "org:second-org"], "third-org"],
  ])("a negated group chooses no account: %s", async (_name, args, expected) => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: "" });
  });

  // gh reads an argument after a flag that takes a value as that flag's value, so the launcher never
  // reads it as -R or --repo, in gh search and in gh repo list. A real -R or --repo keeps its place.
  it.each<[string, string[], string]>([
    ["--label --repo=<repo> with --owner", ["search", "issues", "crash", "--label", "--repo=second-org/app", "--owner", "example-org"], "example-org"],
    ["--label -R<repo> with --owner", ["search", "issues", "crash", "--label", "-Rsecond-org/app", "--owner", "example-org"], "example-org"],
    ["--label -R<word> with --owner", ["search", "issues", "crash", "--label", "-Rbug", "--owner", "example-org"], "example-org"],
    ["--label --repo with --owner", ["search", "issues", "crash", "--label", "--repo", "--owner", "example-org"], "example-org"],
    ["--label -R <repo> with --owner", ["search", "issues", "crash", "--label", "-R", "second-org/app", "--owner", "example-org"], "example-org"],
    ["--owner before --label --repo=<repo>", ["search", "issues", "crash", "--owner", "example-org", "--label", "--repo=second-org/app"], "example-org"],
    ["--label --repo=<repo> with org:", ["search", "issues", "crash", "--label", "--repo=second-org/app", "org:example-org"], "example-org"],
    ["--label --repo=<repo> alone", ["search", "issues", "crash", "--label", "--repo=second-org/app"], "example-org/fetch"],
    ["--author --repo=<repo> with --owner", ["search", "prs", "crash", "--author", "--repo=second-org/app", "--owner", "example-org"], "example-org"],
    ["-q -R<repo> with --owner", ["search", "issues", "crash", "--json", "number", "-q", "-Rsecond-org/app", "--owner", "example-org"], "example-org"],
    ["--topic --repo=<repo> in gh search repos", ["search", "repos", "app", "--topic", "--repo=second-org/app", "--owner", "example-org"], "example-org"],
    ["--topic --repo=<repo> after gh repo list <owner>", ["repo", "list", "example-org", "--topic", "--repo=second-org/app"], "example-org"],
    ["--topic --repo=<repo> before gh repo list's owner", ["repo", "list", "--topic", "--repo=second-org/app", "example-org"], "example-org"],
    ["-l -R<repo> in gh repo list", ["repo", "list", "example-org", "-l", "-Rsecond-org/app"], "example-org"],
    ["--topic -R<word> in gh repo list", ["repo", "list", "example-org", "--topic", "-Rbug"], "example-org"],
    ["a real -R <repo>", ["search", "issues", "crash", "-R", "second-org/app"], "second-org/app"],
    ["--label=--repo=<repo> with --owner", ["search", "issues", "crash", "--label=--repo=second-org/app", "--owner", "example-org"], "example-org"],
    ["--label <word> with --owner", ["search", "issues", "crash", "--label", "bug", "--owner", "example-org"], "example-org"],
    ["gh repo list <owner> --topic <word>", ["repo", "list", "example-org", "--topic", "bug"], "example-org"],
  ])("a flag's value is never -R or --repo: %s", async (_name, args, expected) => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: "" });
  });

  // gh search and gh repo list are read once, by gh's own (pflag) rules: a flag that takes a value takes
  // the next argument whatever it is, '--' included; short flags join, and the first that takes a value
  // takes the rest of the group or else the next argument; -R=x/y is x/y. Each expected value follows
  // from gh 2.97.0's own reading of the same arguments (its --web query, or gh repo list's GraphQL
  // variables), shown in the row's name.
  it.each<[string, string[], string]>([
    ["--label -- -R <repo> (label:-- repo:<repo>)", ["search", "issues", "crash", "--label", "--", "-R", "second-org/app"], "second-org/app"],
    ["--label -- -R <repo> --owner (label:-- repo:<repo> user:)", ["search", "issues", "crash", "--label", "--", "-R", "second-org/app", "--owner", "example-org"], "second-org/app"],
    ["-wR <repo> (repo:<repo>)", ["search", "issues", "crash", "-wR", "second-org/app"], "second-org/app"],
    ["-wR<repo> (repo:<repo>)", ["search", "issues", "crash", "-wRsecond-org/app"], "second-org/app"],
    ["--owner then -wR <repo> (repo:<repo> user:)", ["search", "issues", "crash", "--owner", "example-org", "-wR", "second-org/app"], "second-org/app"],
    ["-R=<repo> (repo:<repo>)", ["search", "issues", "crash", "-R=second-org/app"], "second-org/app"],
    ["-wB -R<repo> --owner (base:-R<repo> user:)", ["search", "prs", "crash", "-wB", "-Rsecond-org/app", "--owner", "example-org"], "example-org"],
    ["-wB -R --owner (base:-R user:)", ["search", "prs", "crash", "-wB", "-R", "--owner", "example-org"], "example-org"],
    ["-wB -- --owner (base:-- user:)", ["search", "prs", "crash", "-wB", "--", "--owner", "example-org"], "example-org"],
    ["-wB -R -- -R <repo> (base:-R, -R <repo> as words)", ["search", "prs", "crash", "-wB", "-R", "--", "-R", "second-org/app"], "example-org/fetch"],
    ["-wB -R<repo> -- -R <repo> (base:-R<repo>, -R <repo> as words)", ["search", "prs", "crash", "-wB", "-Rsecond-org/app", "--", "-R", "second-org/app"], "example-org/fetch"],
    ["--size -- -R <repo> in gh search code (repo:<repo> size:--)", ["search", "code", "crash", "--size", "--", "-R", "second-org/app"], "second-org/app"],
    ["--owner --hash -- -R <repo> in gh search commits (hash:-- repo:<repo> user:)", ["search", "commits", "crash", "--owner", "third-org", "--hash", "--", "-R", "second-org/app"], "second-org/app"],
    ["-w -R=<repo> -R <repo> (repo:<repo> twice)", ["search", "issues", "crash", "-w", "-R=second-org/app", "-R", "second-org/app"], "second-org/app"],
    ["-R <repo>,<repo of the same owner> (repo:<repo> repo:<repo>)", ["search", "prs", "crash", "-R", "second-org/app,second-org/lib"], "second-org"],
    ["--repo <repo>,<repo of the same owner> in gh search code (repo:<repo> repo:<repo>)", ["search", "code", "crash", "--repo", "second-org/app,second-org/lib"], "second-org"],
    ["-wR=<repo>,<repo of the same owner> (repo:<repo> repo:<repo>)", ["search", "issues", "crash", "-wR=second-org/app,second-org/lib"], "second-org"],
    ["-R ,<repo> (repo:<repo>; gh drops the empty field)", ["search", "issues", "crash", "-R", ",second-org/app"], "second-org/app"],
    ["-R \"<repo>\" (repo:<repo>; a quoted field)", ["search", "issues", "crash", "-R", '"second-org/app"'], "second-org/app"],
    ["--owner \"<owner>\" (user:<owner>; a quoted field)", ["search", "issues", "crash", "--owner", '"example-org"'], "example-org"],
    ["--repo= in gh search code (no repo:)", ["search", "code", "crash", "--repo="], "example-org/fetch"],
    ["-R <empty> (no repo:)", ["search", "issues", "crash", "-R", ""], "example-org/fetch"],
    ["-wR <empty> (no repo:)", ["search", "issues", "crash", "-wR", ""], "example-org/fetch"],
    ["--owner <owner>CR (user:<owner>; one CR at the end is dropped)", ["search", "code", "needle", "--owner", "second-org\r"], "second-org"],
    ["-R <repo>CR (repo:<repo>)", ["search", "code", "needle", "-R", "second-org/app\r"], "second-org/app"],
    ["--owner <owner>CR,<other> (user:\"<owner>CR\" user:<other>)", ["search", "code", "needle", "--owner", "second-org\r,third-org"], "third-org"],
    ["--owner <owner>LF<other> (user:<owner>; the first line only)", ["search", "code", "needle", "--owner", "second-org\nthird-org"], "second-org"],
    ["--owner LF<owner> (user:<owner>; an empty first line is skipped)", ["search", "code", "needle", "--owner", "\nsecond-org"], "second-org"],
    ["gh search -R <repo> issues (repo:<repo>)", ["search", "-R", "second-org/app", "issues", "needle"], "second-org/app"],
    ["gh search --owner <owner> code (user:<owner>)", ["search", "--owner", "second-org", "code", "needle"], "second-org"],
    ["gh search --label issues prs (label:issues type:pr)", ["search", "--label", "issues", "prs", "needle"], "example-org/fetch"],
    ["gh repo --topic -R<repo> list <owner> (topic:-R<repo> user:<owner>)", ["repo", "--topic", "-Rsecond-org/app", "list", "third-org"], "third-org"],
    ["gh repo --limit=2 list <owner> (owner: <owner>)", ["repo", "--limit=2", "list", "third-org"], "third-org"],
    ["gh repo --limit 2 ls <owner> (owner: <owner>)", ["repo", "--limit", "2", "ls", "third-org"], "third-org"],
    ["-R <repo> with repo:<repo of the same owner> (repo:<a> repo:<b>)", ["search", "code", "ledger", "-R", "second-org/lib", "repo:second-org/app"], "second-org"],
    ["-R <repo> with repo:<the same repo> (repo:<repo> twice)", ["search", "issues", "notebook", "-R", "second-org/app", "repo:second-org/app"], "second-org/app"],
    ["-R <repo> with NOT repo:<other> (NOT repo:<other> repo:<repo>)", ["search", "issues", "notebook", "-R", "second-org/app", "NOT", "repo:third-org/notes"], "second-org/app"],
    ["-R <repo>, repo:<same owner> and --owner <other> (repo:<a> repo:<b> user:<other>)", ["search", "issues", "notebook", "-R", "second-org/app", "repo:second-org/lib", "--owner", "third-org"], "second-org"],
    ["gh repo ls <owner> (owner: <owner>)", ["repo", "ls", "example-org"], "example-org"],
    ["gh repo list --topic <repo> (topic:<repo> user:@me)", ["repo", "list", "--topic", "second-org/app"], "example-org/fetch"],
  ])("reads the arguments as gh does: %s", async (_name, args, expected) => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: "" });
  });

  // A repository that gh reads from -R but that is not a repository (repo:-R, repo:--) is refused,
  // as any other -R value that is not a repository, before any credential is asked.
  it.each([
    [["search", "issues", "crash", "-wR-R", "--owner", "example-org"]],
    [["search", "issues", "crash", "-wR", "--", "-R", "second-org/app"]],
  ])("refuses an -R value that gh reads but that names no repository: %j", async args => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 1, stdout: "", hints: [] });
    expect(result.stderr).toContain("repository_target_required");
  });

  // -R and --repo are lists, and gh reads every repository in them; repositories of two owners cannot
  // share one account, so the search is refused before any credential is asked.
  it.each([
    [["search", "issues", "crash", "-R", "second-org/app,example-org/lib"]],
    [["search", "issues", "crash", "-R", "second-org/app", "-R", "example-org/lib"]],
    [["search", "code", "crash", "--repo=example-org/lib", "-wRsecond-org/app"]],
    [["search", "code", "ledger", "-R", "example-org/notes", "repo:second-org/app"]],
    [["search", "issues", "notebook", "-wRsecond-org/app", "repo:example-org/notes"]],
  ])("refuses -R repositories of two owners: %j", async args => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 1, stdout: "", hints: [] });
    expect(result.stderr).toContain("owner_target_ambiguous");
    expect(result.stderr).toContain("example-org, second-org");
  });

  // --help is a switch whose last value counts: with --help=false gh runs the search (notebook type:issue),
  // so a search naming no owner still gets the note; a final true value shows help and needs none.
  it.each([
    [["search", "issues", "notebook", "--help=false"]],
    [["search", "issues", "notebook", "--help=0"]],
    [["search", "issues", "notebook", "--help", "--help=false"]],
  ])("reads --help's last value, so a real search still gets the note: %j", async args => {
    const result = await run(args);
    expect(result).toMatchObject({ code: 0, stdout: "token-default", hints: [undefined] });
    expect(result.stderr).toContain("names no owner or repository");
  });

  it("gives no note when --help's last value asks for help", async () => {
    const result = await run(["search", "issues", "notebook", "--help=false", "--help"]);
    expect(result).toMatchObject({ code: 0, stdout: "token-default", hints: [undefined], stderr: "" });
  });

  it("runs a search whose owner the server cannot take on the default account, with the note", async () => {
    const result = await run(["search", "repos", "app", "--owner", "example_corp"]);
    expect(result).toMatchObject({ code: 0, stdout: "token-default", hints: [undefined] });
    expect(result.stderr).toContain("names no owner or repository that can choose a GitHub account");
  });

  it("says on stderr that a search naming no owner ran on the default account", async () => {
    const result = await run(["search", "repos", "app", "--json", "fullName"]);
    expect(result).toMatchObject({ code: 0, stdout: "token-default", hints: [undefined] });
    expect(result.stderr).toContain("names no owner or repository");
    // gh search repos takes no --repo, so the note names only what every gh search takes.
    expect(result.stderr).toContain("Name the owner with --owner or org:, or set GH_REPO");
    expect(result.stderr).not.toContain("--repo");
  });

  it("keeps the checkout as the target of a search naming no owner, without the note", async () => {
    const result = await run(["search", "prs", "x"], { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: "token-example-org/fetch", hints: ["example-org/fetch"], stderr: "" });
  });

  it("keeps --repo ahead of the owner", async () => {
    const result = await run(["search", "prs", "x", "--repo", "example-org/app", "--owner", "second-org"]);
    expect(result).toMatchObject({ code: 0, stdout: "token-example-org/app", hints: ["example-org/app"], stderr: "" });
  });

  // gh 2.107.0, which the Dockerfiles install, adds --search-type (lexical, semantic or hybrid) to gh search
  // issues. Each expected value follows from gh 2.107.0's own reading of the same arguments: the q of the
  // search request it sends (it refuses --web with semantic and hybrid), shown in the row's name.
  it.each<[string, string[], string]>([
    ["--search-type semantic --owner (( crash ) type:issue user:<owner>)", ["search", "issues", "crash", "--search-type", "semantic", "--owner", "example-org"], "example-org"],
    ["--owner --search-type=hybrid (( crash ) type:issue user:<owner>)", ["search", "issues", "crash", "--owner", "example-org", "--search-type=hybrid"], "example-org"],
    ["--search-type lexical -R <repo> (( crash ) repo:<repo> type:issue)", ["search", "issues", "crash", "--search-type", "lexical", "-R", "second-org/app"], "second-org/app"],
  ])("reads gh 2.107.0's --search-type: %s", async (_name, args, expected) => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: "" });
  });

  // What the launcher does not know (a flag gh's tables do not hold, a flag left without its value, a gh
  // search subcommand the tables do not hold) is not read at all: the whole command chooses its account
  // as every other gh command does, as the launcher did before it read gh search, and says so in a note
  // that prints no argument. Each expected value is what the launcher at the merge base does with the
  // same arguments. The made-up names and value occur nowhere else.
  const notRead = "Paperclip: this gh command has an argument that the launcher does not know, so its arguments were not read the way gh reads them to choose the GitHub account. To choose the account, set GH_REPO to a repository of the owner.\n";
  const madeUp = ["quux", "7kq", "-Y", "zx9QpTv4"];
  it.each<[string, string[], string]>([
    ["a made-up long flag before --owner", ["search", "issues", "crash", "--quux-7kq", "--owner", "example-org"], "example-org/fetch"],
    ["a made-up long flag after --owner", ["search", "issues", "crash", "--owner", "example-org", "--quux-7kq"], "example-org/fetch"],
    ["a made-up long flag before -R", ["search", "issues", "crash", "--quux-7kq", "-R", "second-org/app"], "second-org/app"],
    ["a made-up long flag after -R", ["search", "issues", "crash", "-R", "second-org/app", "--quux-7kq"], "second-org/app"],
    ["a made-up long flag=value before --owner", ["search", "issues", "crash", "--quux-7kq=zx9QpTv4-probe", "--owner", "example-org"], "example-org/fetch"],
    ["a made-up long flag=value after --owner", ["search", "issues", "crash", "--owner", "example-org", "--quux-7kq=zx9QpTv4-probe"], "example-org/fetch"],
    ["a made-up long flag=value before -R", ["search", "issues", "crash", "--quux-7kq=zx9QpTv4-probe", "-R", "second-org/app"], "second-org/app"],
    ["a made-up long flag=value after -R", ["search", "issues", "crash", "-R", "second-org/app", "--quux-7kq=zx9QpTv4-probe"], "second-org/app"],
    ["a made-up long flag and a value before --owner", ["search", "issues", "crash", "--quux-7kq", "zx9QpTv4-probe", "--owner", "example-org"], "example-org/fetch"],
    ["a made-up long flag and a value after --owner", ["search", "issues", "crash", "--owner", "example-org", "--quux-7kq", "zx9QpTv4-probe"], "example-org/fetch"],
    ["a made-up long flag and a value before -R", ["search", "issues", "crash", "--quux-7kq", "zx9QpTv4-probe", "-R", "second-org/app"], "second-org/app"],
    ["a made-up long flag and a value after -R", ["search", "issues", "crash", "-R", "second-org/app", "--quux-7kq", "zx9QpTv4-probe"], "second-org/app"],
    ["a made-up short flag before --owner", ["search", "issues", "crash", "-Y", "--owner", "example-org"], "example-org/fetch"],
    ["a made-up short flag after --owner", ["search", "issues", "crash", "--owner", "example-org", "-Y"], "example-org/fetch"],
    ["a made-up short flag before -R", ["search", "issues", "crash", "-Y", "-R", "second-org/app"], "second-org/app"],
    ["a made-up short flag after -R", ["search", "issues", "crash", "-R", "second-org/app", "-Y"], "second-org/app"],
    ["a made-up short flag with its value before --owner", ["search", "issues", "crash", "-Yzx9QpTv4-probe", "--owner", "example-org"], "example-org/fetch"],
    ["a made-up short flag with its value after --owner", ["search", "issues", "crash", "--owner", "example-org", "-Yzx9QpTv4-probe"], "example-org/fetch"],
    ["a made-up short flag with its value before -R", ["search", "issues", "crash", "-Yzx9QpTv4-probe", "-R", "second-org/app"], "second-org/app"],
    ["a made-up short flag with its value after -R", ["search", "issues", "crash", "-R", "second-org/app", "-Yzx9QpTv4-probe"], "second-org/app"],
    ["a made-up short flag after -w before --owner", ["search", "issues", "crash", "-wY", "--owner", "example-org"], "example-org/fetch"],
    ["a made-up short flag after -w after --owner", ["search", "issues", "crash", "--owner", "example-org", "-wY"], "example-org/fetch"],
    ["a made-up short flag after -w before -R", ["search", "issues", "crash", "-wY", "-R", "second-org/app"], "second-org/app"],
    ["a made-up short flag after -w after -R", ["search", "issues", "crash", "-R", "second-org/app", "-wY"], "second-org/app"],
    ["a made-up gh search subcommand with --owner", ["search", "quux7kq", "crash", "--owner", "example-org"], "example-org/fetch"],
    ["a made-up gh search subcommand with -R", ["search", "quux7kq", "crash", "-R", "second-org/app"], "second-org/app"],
    ["a made-up flag after -h", ["search", "issues", "crash", "-h", "--quux-7kq", "-R", "second-org/app"], "second-org/app"],
    ["a made-up flag in gh repo list", ["repo", "list", "example-org", "--quux-7kq=zx9QpTv4-probe"], "example-org/fetch"],
    ["--label as the last argument, with --owner", ["search", "issues", "crash", "--owner", "example-org", "--label"], "example-org/fetch"],
    ["--label as the last argument, with -R", ["search", "issues", "crash", "-R", "second-org/app", "--label"], "second-org/app"],
    ["-L as the last argument in gh search repos", ["search", "repos", "crash", "--owner", "example-org", "-L"], "example-org/fetch"],
  ])("does not read a command it does not know, as before: %s", async (_name, args, expected) => {
    const result = await run(args, { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: notRead });
    for (const text of madeUp) expect(result.stderr).not.toContain(text);
    expect(result.stderr).not.toMatch(/--(?:label|owner)|-L\b/);
  });

  it("exits as before for -R as the last argument, without printing it", async () => {
    const result = await run(["search", "issues", "crash", "--owner", "example-org", "-R"], { cwd: checkout });
    expect(result).toMatchObject({ code: 1, stdout: "", hints: [], stderr: notRead +
      "Paperclip: GitHub repository_target_required; supply a supported repository target, not an implicit origin. GraphQL must use the connection tools.\n" });
    expect(result.stderr).not.toMatch(/-R\b|--owner/);
  });

  // gh shows help at an unknown -h and reads nothing after it, but what the launcher does not know still
  // sends the whole command down the old path wherever it stands, the rest of -h's own short group too:
  // each grouped form does what the same flags split after -h do, which is what the merge base does.
  it.each<[string, string[], string]>([
    ["-hY after two owners", ["--owner", "example-org", "--owner", "second-org", "-hY"], "example-org/fetch"],
    ["-h -Y after two owners", ["--owner", "example-org", "--owner", "second-org", "-h", "-Y"], "example-org/fetch"],
    ["-hY after --owner", ["--owner", "second-org", "-hY"], "example-org/fetch"],
    ["-h -Y after --owner", ["--owner", "second-org", "-h", "-Y"], "example-org/fetch"],
    ["-whY after --owner", ["--owner", "second-org", "-whY"], "example-org/fetch"],
    ["-wh -Y after --owner", ["--owner", "second-org", "-wh", "-Y"], "example-org/fetch"],
    ["-hY=value after --owner", ["--owner", "second-org", "-hY=zx9QpTv4-probe"], "example-org/fetch"],
    ["-h -Y=value after --owner", ["--owner", "second-org", "-h", "-Y=zx9QpTv4-probe"], "example-org/fetch"],
    ["-hY before -R", ["-hY", "-R", "second-org/app"], "second-org/app"],
    ["-h -Y before -R", ["-h", "-Y", "-R", "second-org/app"], "second-org/app"],
    ["-hL as the last argument, after --owner", ["--owner", "second-org", "-hL"], "example-org/fetch"],
    ["-h -L as the last arguments, after --owner", ["--owner", "second-org", "-h", "-L"], "example-org/fetch"],
    ["-whL as the last argument, after two owners", ["--owner", "example-org", "--owner", "second-org", "-whL"], "example-org/fetch"],
    ["-wh -L as the last arguments, after two owners", ["--owner", "example-org", "--owner", "second-org", "-wh", "-L"], "example-org/fetch"],
  ])("does not read a command with what it does not know in -h's group, as before: %s", async (_name, args, expected) => {
    const result = await run(["search", "issues", "crash", ...args], { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: notRead });
    for (const text of madeUp) expect(result.stderr).not.toContain(text);
    expect(result.stderr).not.toMatch(/--owner|-L\b|-w?hL?\b/);
  });

  // With nothing unknown, -h's group is help as before: values before -h choose the account, a value a flag
  // in the group takes is not used (the next argument, as for the same flags split after -h), and two
  // owners before -h are still refused.
  it.each<[string, string[], string]>([
    ["-hL and its value", ["--owner", "second-org", "-hL", "5"], "second-org"],
    ["-hL taking -Y as its value", ["--owner", "second-org", "-hL", "-Y"], "second-org"],
    ["-h -L taking -Y as its value", ["--owner", "second-org", "-h", "-L", "-Y"], "second-org"],
    ["-hR and a value that is not used", ["--owner", "second-org", "-hR", "third-org/lib"], "second-org"],
  ])("reads -h's group of known flags as help: %s", async (_name, args, expected) => {
    const result = await run(["search", "issues", "crash", ...args], { cwd: checkout });
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], stderr: "" });
  });

  it.each([[["-h"]], [["-wh"]], [["-hw"]]])("still refuses two owners before a help group of known flags: %j", async help => {
    const result = await run(["search", "issues", "crash", "--owner", "example-org", "--owner", "second-org", ...help], { cwd: checkout });
    expect(result).toMatchObject({ code: 1, stdout: "", hints: [], stderr: "Paperclip: GitHub owner_target_ambiguous; this gh search names more than one owner (example-org, second-org), and each owner can need a different GitHub account. Run one search per owner.\n" });
  });
});

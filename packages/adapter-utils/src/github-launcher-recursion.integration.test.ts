// Black box: the generated git and gh launchers run as their own processes, with a stand-in
// git first on PATH and a real HTTP broker. The test reads only what crosses those
// boundaries: the calls the stand-in receives, the repository hint the broker receives,
// the output, the exit code and the processes that stay. A stand-in git can call the
// launcher by its full path, so each of the two takes the other for the next command.
import { execFile, spawn } from "node:child_process";
import { createServer } from "node:http";
import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import { githubBrokerEnvironment, githubLauncherSource } from "./github-launcher.js";

const exec = promisify(execFile);
const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

// The stand-in stops calling anything after this many calls, so a circle ends by itself.
const CALL_LIMIT = 5;

async function fixture(standIn: (paths: { launcher: string; answers: string }) => string) {
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-github-circle-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  const managed = path.join(root, "managed"), shim = path.join(root, "shim"), real = path.join(root, "real");
  const checkout = path.join(root, "checkout"), calls = path.join(root, "calls"), answers = path.join(root, "answers");
  for (const directory of [managed, shim, real, checkout]) await mkdir(directory);
  await exec("git", ["init", "-q", checkout]);
  for (const [remote, repository] of [["origin", "example-org/fetch"], ["other", "second-org/other"]] as const) {
    await exec("git", ["-C", checkout, "remote", "add", remote, `https://github.com/${repository}.git`]);
    await exec("git", ["-C", checkout, "remote", "set-url", "--push", remote, `https://github.com/${repository}-push.git`]);
  }
  for (const name of ["git", "gh"]) await writeFile(path.join(managed, name), githubLauncherSource(), { mode: 0o700 });
  await writeFile(path.join(real, "gh"), `#!${process.execPath}\nprocess.stdout.write(process.env.GH_TOKEN || '');\n`, { mode: 0o700 });
  await writeFile(path.join(shim, "git"), `#!${process.execPath}
const fs = require("node:fs"), {spawnSync} = require("node:child_process");
const args = process.argv.slice(2);
fs.appendFileSync(${JSON.stringify(calls)}, JSON.stringify(args) + "\\n");
if (fs.readFileSync(${JSON.stringify(calls)}, "utf8").trim().split("\\n").length > ${CALL_LIMIT}) process.exit(99);
${standIn({ launcher: path.join(managed, "git"), answers })}
`, { mode: 0o700 });

  const hints: Array<string | undefined> = [];
  const server = createServer((req, res) => {
    const header = req.headers["x-paperclip-github-repository"];
    const repository = typeof header === "string" ? header : undefined;
    hints.push(repository);
    res.setHeader("content-type", "application/json");
    const token = `token-${repository ?? "default"}`;
    res.end(JSON.stringify({ status: "available", env: { GH_TOKEN: token, PAPERCLIP_GIT_TOKEN: token } }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(() => new Promise<void>(resolve => server.close(() => resolve())));
  const { port } = server.address() as { port: number };

  const env: NodeJS.ProcessEnv = {
    ...process.env,
    ...githubBrokerEnvironment({}, { url: `http://127.0.0.1:${port}`, token: "run-capability" }),
    PATH: [shim, managed, real, path.dirname(process.execPath), "/usr/bin", "/bin"].join(path.delimiter),
  };
  delete env.GH_REPO;

  const lines = async (file: string) => (await readFile(file, "utf8").catch(() => "")).split("\n").filter(Boolean).map(line => JSON.parse(line));
  // The command gets its own process group, so any process it leaves behind can be seen and stopped.
  const run = async (command: string, args: string[]) => {
    const child = spawn(command, args, { cwd: checkout, env, detached: true, stdio: ["ignore", "pipe", "pipe"] });
    const alive = () => { try { process.kill(-child.pid!, 0); return true; } catch { return false; } };
    const stop = () => { if (alive()) process.kill(-child.pid!, "SIGKILL"); };
    cleanups.push(async () => stop());
    let stdout = "", stderr = "", leftProcesses = false;
    child.stdout.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", chunk => { stderr += chunk; });
    const code = await new Promise<number | null>((resolve, reject) => {
      child.once("error", reject);
      child.once("exit", () => { leftProcesses = alive(); });
      child.once("close", resolve);
    });
    return { code, stdout, stderr, leftProcesses, calls: await lines(calls), answers: await lines(answers), hints };
  };
  return { run, standInGit: path.join(shim, "git"), launcher: (program: "git" | "gh") => path.join(managed, program) };
}

describe("launcher and a stand-in git that calls it back", () => {
  // The stand-in hands every command to the launcher and records what the launcher answers.
  const callsBack = ({ launcher, answers }: { launcher: string; answers: string }) => `
const result = spawnSync(${JSON.stringify(launcher)}, args, {encoding: "utf8"});
fs.appendFileSync(${JSON.stringify(answers)}, JSON.stringify({args, status: result.status,
  refused: (result.stderr || "").includes("launcher_recursion_rejected")}) + "\\n");
process.stdout.write(result.stdout || "");
process.stderr.write(result.stderr || "");
process.exit(result.status ?? 98);`;
  const probe = ["remote", "get-url", "origin"];

  it("ends the circle of git fetch at the first repeat", async () => {
    const { run, standInGit } = await fixture(callsBack);
    const result = await run(standInGit, ["fetch"]);
    // The command itself, then the launcher's two calls: for the repository and to run the command.
    expect(result.calls).toEqual([["fetch"], probe, ["fetch"]]);
    expect(result.answers).toEqual([
      { args: probe, status: 126, refused: true },
      { args: ["fetch"], status: 126, refused: true },
      { args: ["fetch"], status: 126, refused: true },
    ]);
    expect(result).toMatchObject({ code: 126, leftProcesses: false });
    expect(result.stderr).toContain("launcher_recursion_rejected");
  }, 30_000);

  it("ends the circle of a gh command at the first repeat", async () => {
    const { run, launcher } = await fixture(callsBack);
    const result = await run(launcher("gh"), ["pr", "list"]);
    expect(result.calls).toEqual([probe]);
    expect(result.answers).toEqual([{ args: probe, status: 126, refused: true }]);
    // gh does not need the stand-in to run, so it runs on the default account.
    expect(result).toMatchObject({ code: 0, stdout: "token-default", hints: [undefined], leftProcesses: false });
  }, 30_000);
});

describe("launcher and a stand-in git that does not call it", () => {
  // Reads remotes with real Git. A show command asks for a password as Git does
  // when it fetches a blob that a blobless clone left at the origin.
  const passesOn = () => `
if (args[0] === "remote") process.exit(spawnSync("/usr/bin/git", args, {stdio: "inherit"}).status ?? 97);
if (args[0] === "show") process.exit(spawnSync(process.env.GIT_ASKPASS, ["Password for 'https://github.com': "], {stdio: "inherit"}).status ?? 96);
process.stdout.write(process.env.GH_TOKEN || "");`;

  it.each<["git" | "gh", string[], string]>([
    ["gh", ["pr", "list"], "example-org/fetch"],
    ["git", ["fetch"], "example-org/fetch"],
    ["git", ["pull"], "example-org/fetch"],
    // paperclip:allow-git-push: the stand-in prints the fixture token instead of pushing to origin.
    ["git", ["push"], "example-org/fetch-push"],
    ["git", ["fetch", "other"], "second-org/other"],
    // paperclip:allow-git-push: the stand-in prints the fixture token instead of pushing to the named remote.
    ["git", ["push", "other"], "second-org/other-push"],
  ])("finds the repository of %s %j", async (program, args, expected) => {
    const { run, launcher } = await fixture(passesOn);
    const result = await run(launcher(program), args);
    expect(result).toMatchObject({ code: 0, stdout: `token-${expected}`, hints: [expected], leftProcesses: false });
  }, 30_000);

  it("signs in for a blob that a local command fetches later", async () => {
    const { run, launcher } = await fixture(passesOn);
    const result = await run(launcher("git"), ["show"]);
    expect(result).toMatchObject({ code: 0, stdout: "token-example-org/fetch\n", hints: ["example-org/fetch"], leftProcesses: false });
    expect(result.calls).toEqual([["show"], ["remote", "get-url", "origin"]]);
  }, 30_000);
});

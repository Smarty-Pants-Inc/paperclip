import { execFile } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, asc, eq } from "drizzle-orm";
import { agents, companies, createDb, executionWorkspaces, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { remoteWorkspaceArchiveScript } from "../remote-workspace-snapshot-archive.js";
import { finishWorkspaceSaveCheck, WORKSPACE_SAVE_CHECK_EVENT_TYPE } from "./native-workspace-save-check.js";

const run = promisify(execFile);
const gitEnv = {
  ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null", GIT_TERMINAL_PROMPT: "0",
  GIT_AUTHOR_NAME: "Save check", GIT_COMMITTER_NAME: "Save check",
  GIT_AUTHOR_EMAIL: "save-check@example.test", GIT_COMMITTER_EMAIL: "save-check@example.test",
};
const git = async (cwd: string, ...args: string[]) => (await run("git", args, { cwd, env: gitEnv })).stdout.trim();
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;
const portableUrl = "https://example.invalid/public/repo.git";

/**
 * Ours: the finish's question whether a Git repository in the workspace misses objects. It can take long in a large
 * repository: it must never cost a refusal that the quick questions give, a small broken repository must be heard
 * before a large one uses up the time, and a repository that the save accepts must never be refused.
 * The real check script and the real save script run as processes on real Git repositories in a temporary folder. The
 * sandbox's command runner is a local process runner; the run events are real rows in an embedded Postgres.
 */
describeEmbeddedPostgres("the finish's workspace save check on a Git repository that misses files", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let scripts: string;
  const made: string[] = [];
  const companyId = randomUUID(), agentId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-missing-files-save-check-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
    await db.insert(companies).values({ id: companyId, name: "Missing files save check", issuePrefix: "MFS" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Missing files agent", adapterType: "paperclip_runner", status: "running" });
    scripts = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "missing-files-scripts-")));
    made.push(scripts);
    await fs.writeFile(path.join(scripts, "save.cjs"), remoteWorkspaceArchiveScript());
  }, 120_000);

  afterAll(async () => {
    for (const dir of made.splice(0)) await fs.rm(dir, { recursive: true, force: true });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** An empty workspace with its run, beside a four-commit source repository. `slowIn` names the folders in which the
   *  sandbox's `git <slow>`, by default a search for missing files, never ends by itself, as in a repository too large
   *  for the check's time. */
  async function seed(slowIn: string[] = [], slow = ["rev-list", "fsck"]) {
    const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "missing-files-save-check-")));
    made.push(root);
    const source = path.join(root, "source"), workspace = path.join(root, "workspace");
    await fs.mkdir(source);
    await fs.mkdir(workspace);
    await git(source, "init", "-q", "-b", "main");
    await git(source, "config", "uploadpack.allowFilter", "true");
    for (let version = 1; version <= 4; version++) await commit(source, `version ${version}\n`);
    let toolPath = process.env.PATH ?? "";
    if (slowIn.length) {
      const bin = path.join(root, "bin"), real = path.join(await git(root, "--exec-path"), "git");
      await fs.mkdir(bin);
      await fs.writeFile(path.join(bin, "git"), `#!/bin/sh\necho "$*" >> ${path.join(root, "calls")}\ncase " $* " in ${slowIn.flatMap(name => slow.map(command => `*"/${name} "*"${command} "*`)).join("|")}) exec tail -f /dev/null;; esac\nexec ${real} "$@"\n`, { mode: 0o755 });
      toolPath = `${bin}:${toolPath}`;
    }
    const runner: Pick<CommandManagedRuntimeRunner, "execute"> = {
      async execute(input) {
        const startedAt = new Date().toISOString();
        try {
          const { stdout, stderr } = await run(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs,
            env: { ...gitEnv, ...input.env, PATH: toolPath }, maxBuffer: 8 * 1024 * 1024 });
          return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt };
        } catch (error) {
          const failed = error as { code?: number; signal?: string | null; killed?: boolean; stdout?: string; stderr?: string };
          return { exitCode: typeof failed.code === "number" ? failed.code : 1, signal: failed.signal ?? null, timedOut: failed.killed === true,
            stdout: failed.stdout ?? "", stderr: failed.stderr ?? "", pid: null, startedAt };
        }
      },
    };
    const runId = randomUUID(), workspaceId = randomUUID(), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", startedAt: new Date() });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, mode: "isolated_workspace", strategyType: "remote_sandbox",
      name: "Missing files box", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null, source: { kind: "empty" },
        location: { environmentId: randomUUID(), leaseId, providerLeaseId: "missing-files-lease", remoteCwd: workspace },
        writerRunId: runId, dirty: true } } });
    const finish = (blocked = false) => finishWorkspaceSaveCheck({
      db: db as never, binding: { companyId, agentId, executionWorkspaceId: workspaceId }, runId, pluginTask: null,
      remoteTarget: { leaseId }, runner, result: { reportedWorkDisposition: blocked ? "blocked" : null } })
      .then(() => "went through", (error: Error) => `handed back: ${error.message}`);
    const outcomes = async () => (await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE)))
      .orderBy(asc(heartbeatRunEvents.seq))).map(row => {
        const payload = row.payload as { outcome?: string; reason?: string | null };
        return `${payload.outcome}${payload.reason ? `:${payload.reason}` : ""}`;
      });
    /** The save after the turn, as the sandbox runs it. */
    const save = () => run(process.execPath, [path.join(scripts, "save.cjs"), "capture", workspace, path.join(root, `${randomUUID()}.pcws`)],
      { cwd: root, env: { ...gitEnv, NODE_OPTIONS: "" }, maxBuffer: 8 * 1024 * 1024 })
      .then(() => "saved", (error: { stderr?: string }) => `refused: ${error.stderr}`);
    /** The repositories for which the sandbox started `git <slow>`. */
    const asked = async () => (await fs.readFile(path.join(root, "calls"), "utf8")).split("\n").filter(call => slow.some(command => ` ${call} `.includes(` ${command} `)))
      .map(call => path.basename(/-C (\S+)/.exec(call)![1]!));
    return { root, source, workspace, finish, outcomes, save, asked };
  }

  async function commit(repo: string, text: string) {
    await fs.writeFile(path.join(repo, "work.txt"), text);
    await git(repo, "add", ".");
    await git(repo, "commit", "-qm", "A version");
  }

  /** A clone that never downloaded its old files; its remote's filter says so. */
  async function partialClone(source: string, target: string) {
    await git(path.dirname(target), "clone", "-q", "--filter=blob:none", `file://${source}`, target);
    await git(target, "remote", "set-url", "origin", portableUrl);
  }

  /** A complete repository with work of its own, which then lost the file of an earlier version. */
  async function brokenRepository(target: string) {
    await fs.mkdir(target);
    await git(target, "init", "-q");
    for (const text of ["lost\n", "kept\n"]) await commit(target, text);
    const lost = await git(target, "rev-parse", "HEAD~1:work.txt");
    await fs.rm(path.join(target, ".git", "objects", lost.slice(0, 2), lost.slice(2)));
  }

  /** A repository made from a bundle of the newest commit, which borrows the older ones from `store`. */
  async function helperFromBundle(box: { root: string; source: string }, target: string, store: string) {
    await commit(box.source, "version 5\n");
    const bundle = path.join(box.root, "newest.bundle");
    await git(box.source, "bundle", "create", "-q", bundle, "main~1..main");
    await fs.mkdir(target, { recursive: true });
    await git(target, "init", "-q");
    await fs.writeFile(path.join(target, ".git", "objects", "info", "alternates"), `${path.join(store, ".git", "objects")}\n`);
    await git(target, "fetch", "-q", bundle, "+refs/*:refs/x/*");
  }

  /** A repository whose pack is far larger than the others here, and a linked worktree of it. */
  async function largeRepository(workspace: string) {
    const large = path.join(workspace, "a-large");
    await fs.mkdir(large);
    await git(large, "init", "-q", "-b", "main");
    await fs.writeFile(path.join(large, "large.bin"), randomBytes(512 * 1024));
    await commit(large, "large\n");
    await git(large, "repack", "-q", "-a", "-d");
    await git(large, "worktree", "add", "-q", "-b", "linked", path.join(workspace, "b-linked"));
  }

  it("a blocked report hears a missing file once, then goes through", async () => {
    const box = await seed();
    await brokenRepository(path.join(box.workspace, "broken"));
    const first = await box.finish(true), second = await box.finish(true);
    expect({ first: first.startsWith("handed back"), second, outcomes: await box.outcomes() }, first).toEqual({
      first: true, second: "went through", outcomes: ["refused:git_object_missing", "refused:git_object_missing"] });
  }, 60_000);

  it("RED: hears a small broken repository before a large one and its linked worktree use up the time", async () => {
    const box = await seed(["a-large", "b-linked"]);
    await largeRepository(box.workspace);
    await brokenRepository(path.join(box.workspace, "z-broken"));
    const first = await box.finish();
    expect({ first: first.includes("the Git repository at z-broken"), outcomes: await box.outcomes() }, first)
      .toEqual({ first: true, outcomes: ["refused:git_object_missing"] });
  }, 60_000);

  it("RED: still refuses an unfinished Git operation in the last repository when a large one would use up the time", async () => {
    const box = await seed(["a-large", "b-linked"]);
    await largeRepository(box.workspace);
    const last = path.join(box.workspace, "z-last");
    await fs.mkdir(last);
    await git(last, "init", "-q");
    await commit(last, "picked\n");
    await fs.writeFile(path.join(last, ".git", "CHERRY_PICK_HEAD"), `${await git(last, "rev-parse", "HEAD")}\n`);
    const first = await box.finish();
    expect({ first: first.includes("git -C z-last cherry-pick --abort"), outcomes: await box.outcomes() }, first)
      .toEqual({ first: true, outcomes: ["refused:git_operation_in_progress"] });
  }, 60_000);

  it("RED: lets the finish go through when the time runs out in a large repository, and the run's event says so", async () => {
    const box = await seed(["a-large", "b-linked"]);
    await largeRepository(box.workspace);
    expect({ first: await box.finish(), outcomes: await box.outcomes() })
      .toEqual({ first: "went through", outcomes: ["passed:not_every_repository_asked"] });
  }, 60_000);

  it("RED: answers for a partial clone without git fsck, which first lists all that its source promised", async () => {
    const box = await seed(["partial"], ["fsck"]);
    await partialClone(box.source, path.join(box.workspace, "partial"));
    expect({ first: await box.finish(), outcomes: await box.outcomes() }).toEqual({ first: "went through", outcomes: ["passed"] });
  }, 60_000);

  /** An index entry for an empty file that was never stored. */
  const stageMissingFile = (worktree: string) =>
    git(worktree, "update-index", "--add", "--cacheinfo", "100644,e69de29bb2d1d6434b8b29ae775ad8c2e48c5391,staged.txt");

  it("RED: names the linked worktree whose own staged file is missing, not the repository it belongs to", async () => {
    const box = await seed();
    const main = path.join(box.workspace, "a-main"), linked = path.join(box.workspace, "z-linked");
    await git(box.workspace, "clone", "-q", box.source, main);
    await git(main, "remote", "set-url", "origin", portableUrl);
    await git(main, "worktree", "add", "-q", "--detach", linked);
    await stageMissingFile(linked);
    const save = await box.save(), first = await box.finish();
    expect({ save: save.startsWith("refused"), first: first.includes("the Git repository at z-linked"),
      outcomes: await box.outcomes() }, first).toEqual({ save: true, first: true, outcomes: ["refused:git_object_missing"] });
  }, 60_000);

  it("RED: a finish hears a missing file three times at most, then goes through", async () => {
    const box = await seed();
    await brokenRepository(path.join(box.workspace, "broken"));
    const heard: boolean[] = [];
    for (let finish = 1; finish <= 5; finish++) heard.push((await box.finish()).startsWith("handed back"));
    expect({ heard, outcomes: await box.outcomes() }).toEqual({ heard: [true, true, true, false, false], outcomes: Array(5).fill("refused:git_object_missing") });
  }, 60_000);

  it("hears a missing file that a replacement hides from Git, as it fails the save", async () => {
    const box = await seed();
    const repo = path.join(box.workspace, "replaced");
    await fs.mkdir(repo);
    await git(repo, "init", "-q");
    for (const text of ["a\n", "b\n", "c\n"]) await commit(repo, text);
    const missing = await git(repo, "rev-parse", "HEAD~1:work.txt");
    await git(repo, "replace", "HEAD~1", "HEAD~2");
    await fs.rm(path.join(repo, ".git", "objects", missing.slice(0, 2), missing.slice(2)));
    const save = await box.save(), first = await box.finish();
    expect({ save: save.startsWith("refused"), first: first.startsWith("handed back"), outcomes: await box.outcomes() }, first)
      .toEqual({ save: true, first: true, outcomes: ["refused:git_object_missing"] });
  }, 60_000);

  it("RED: starts no further Git process for a repository once the time is up", async () => {
    const box = await seed(["a-first"], ["count-objects"]);
    for (const name of ["a-first", "b", "c", "d"]) {
      await fs.mkdir(path.join(box.workspace, name));
      await git(path.join(box.workspace, name), "init", "-q");
    }
    const first = await box.finish();
    expect({ first, outcomes: await box.outcomes(), asked: await box.asked() })
      .toEqual({ first: "went through", outcomes: ["passed:not_every_repository_asked"], asked: ["a-first"] });
  }, 60_000);

  it("RED: hears a small broken repository before a large one whose objects are not packed", async () => {
    const box = await seed(["a-loose"]);
    const loose = path.join(box.workspace, "a-loose");
    await fs.mkdir(loose);
    await git(loose, "init", "-q");
    await fs.writeFile(path.join(loose, "large.bin"), randomBytes(512 * 1024));
    await commit(loose, "large\n");
    await brokenRepository(path.join(box.workspace, "z-broken"));
    const first = await box.finish();
    expect({ first: first.includes("the Git repository at z-broken"), outcomes: await box.outcomes() }, first)
      .toEqual({ first: true, outcomes: ["refused:git_object_missing"] });
  }, 60_000);

  // Each of these the save accepts, so the finish must not refuse it.
  const accepted: Array<[string, (box: Awaited<ReturnType<typeof seed>>, repo: string) => Promise<void>]> = [
    ["an empty repository", async (_box, repo) => { await fs.mkdir(repo); await git(repo, "init", "-q"); }],
    ["a repository whose HEAD has no commit but whose files are complete", async (box, repo) => {
      await fs.mkdir(repo);
      await git(repo, "init", "-q");
      await git(repo, "fetch", "-q", box.source, "+refs/*:refs/x/*");
    }],
    ["a repository that borrows from a complete one", (box, repo) => helperFromBundle(box, repo, box.source)],
    ["a repository that borrows from a partial clone", async (box, repo) => {
      const lender = path.join(box.root, "lender");
      await partialClone(box.source, lender);
      await helperFromBundle(box, repo, lender);
    }],
    ["a partial clone whose two filter settings were removed", async (box, repo) => {
      await partialClone(box.source, repo);
      await git(repo, "config", "--unset", "remote.origin.promisor");
      await git(repo, "config", "--unset", "remote.origin.partialclonefilter");
    }],
    ["an untouched partial clone", (box, repo) => partialClone(box.source, repo)],
    ["a clone whose origin/HEAD names a branch that is gone", async (box, repo) => {
      await git(box.workspace, "clone", "-q", box.source, repo);
      await git(repo, "remote", "set-url", "origin", portableUrl);
      await git(repo, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/gone");
    }],
    ["a live worktree outside the workspace that misses its own staged file and commit", async (box, repo) => {
      await git(box.workspace, "clone", "-q", box.source, repo);
      await git(repo, "remote", "set-url", "origin", portableUrl);
      const staged = path.join(box.root, "outside-staged"), detached = path.join(box.root, "outside-detached");
      await git(repo, "worktree", "add", "-q", "--detach", staged);
      await stageMissingFile(staged);
      await git(repo, "worktree", "add", "-q", "--detach", detached);
      await commit(detached, "outside\n");
      const head = await git(detached, "rev-parse", "HEAD");
      await fs.rm(path.join(repo, ".git", "objects", head.slice(0, 2), head.slice(2)));
    }],
    ["a linked worktree whose repository misses its own staged file outside the workspace", async (box, repo) => {
      const main = path.join(box.root, "outside-main");
      await git(box.root, "clone", "-q", box.source, main);
      await git(main, "remote", "set-url", "origin", portableUrl);
      await git(main, "worktree", "add", "-q", "--detach", repo);
      await stageMissingFile(main);
    }],
    ["a stale graft that names a commit it does not have", async (box, repo) => {
      await git(box.workspace, "clone", "-q", box.source, repo);
      await git(repo, "remote", "set-url", "origin", portableUrl);
      await fs.mkdir(path.join(repo, ".git", "info"), { recursive: true });
      await fs.writeFile(path.join(repo, ".git", "info", "grafts"), `${await git(repo, "rev-list", "--max-parents=0", "HEAD")} ${"1".repeat(40)}\n`);
    }],
    ["a missing commit that only a reflog still names", async (box, repo) => {
      await git(box.workspace, "clone", "-q", box.source, repo);
      await git(repo, "remote", "set-url", "origin", portableUrl);
      await commit(repo, "dropped\n");
      const dropped = await git(repo, "rev-parse", "HEAD");
      await git(repo, "reset", "-q", "--hard", "HEAD~1");
      await fs.rm(path.join(repo, ".git", "objects", dropped.slice(0, 2), dropped.slice(2)));
    }],
  ];
  it.each(accepted)("passes %s, as the save does", async (_name, make) => {
    const box = await seed();
    await make(box, path.join(box.workspace, "repo"));
    expect({ finish: await box.finish(), outcomes: await box.outcomes(), save: await box.save() })
      .toEqual({ finish: "went through", outcomes: ["passed"], save: "saved" });
  }, 60_000);
});

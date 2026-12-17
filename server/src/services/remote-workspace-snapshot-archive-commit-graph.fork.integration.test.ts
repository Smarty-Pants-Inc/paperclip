import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { readRemoteWorkspaceSaveCheck, remoteWorkspaceCheckScript, remoteWorkspaceSaveCheckTimedOut, remoteWorkspaceSaveCheckUnchecked, workspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { workspaceSaveCheckFeedback } from "./native-runtime/native-workspace-save-check.js";

const execute = promisify(execFile);
const gitEnv = {
  ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull,
  GIT_AUTHOR_NAME: "Snapshot", GIT_COMMITTER_NAME: "Snapshot",
  GIT_AUTHOR_EMAIL: "snapshot@example.test", GIT_COMMITTER_EMAIL: "snapshot@example.test",
};

// A source repository whose COMMIT-GRAPH is damaged (objects, packs and refs are intact) must be saved: `git fsck --connectivity-only` exits 16 on a damaged graph alone, and every
// other graph read of the save walks it too. The save ignores the graph; the finish's check applies the same verification, and a real missing object is still refused.
describe.skipIf(process.platform === "win32")("the workspace save and a damaged commit-graph", () => {
  let root: string;
  beforeEach(async () => { root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-archive-graph-"))); });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); });

  async function repository(options: { packed?: boolean } = {}) {
    const cwd = path.join(root, "source");
    await fs.mkdir(cwd);
    const git = (args: string[]) => execute("git", ["-C", cwd, ...args], { env: gitEnv, maxBuffer: 16 * 1024 * 1024 }).then(result => result.stdout.trim());
    await git(["init", "-q", "-b", "main"]);
    for (let index = 0; index < 5; index++) {
      await fs.writeFile(path.join(cwd, "work.txt"), `change ${index}\n`);
      await git(["add", "."]);
      await git(["commit", "-qm", `change ${index}`]);
    }
    if (options.packed) await git(["gc", "-q"]);
    await git(["commit-graph", "write", "--reachable"]);
    return { cwd, git };
  }
  async function damageGraph(cwd: string) {
    const file = path.join(cwd, ".git", "objects", "info", "commit-graph");
    await fs.chmod(file, 0o644);
    const bytes = await fs.readFile(file);
    // Flip bytes inside the chunk data, past the header, as a torn write would.
    for (let index = Math.min(40, bytes.length - 1); index < Math.min(bytes.length, 80); index++) bytes[index] = bytes[index]! ^ 0xff;
    await fs.writeFile(file, bytes);
  }
  const saveFrom = (cwd: string, kind: "capture" | "check") => workspaceArchive({ kind, cwd, archivePath: path.join(root, `${kind}.pcws`), gitSourceRoots: [root] });
  // The finish's check as the run's sandbox runs it (the check script in its own node process), and the answer the agent then gets.
  async function finishCheck(cwd: string, env: Record<string, string> = {}) {
    const { stdout } = await execute(process.execPath, ["-e", remoteWorkspaceCheckScript(), cwd],
      { cwd, env: { ...gitEnv, NODE_OPTIONS: "", ...env }, maxBuffer: 16 * 1024 * 1024 });
    const check = readRemoteWorkspaceSaveCheck(stdout.trim());
    return { stdout: stdout.trim(), check, feedback: check ? workspaceSaveCheckFeedback(check) : null };
  }

  it("the control: git itself refuses the damaged graph, as the fsck does", async () => {
    const { cwd } = await repository();
    await damageGraph(cwd);
    const failure = await execute("git", ["-C", cwd, "fsck", "--connectivity-only", "--no-dangling"], { env: gitEnv }).then(() => null, (error: { code?: number }) => error);
    expect(failure).not.toBeNull();
    expect((failure as { code?: number }).code).toBe(16);
  });

  it.each([{ shape: "loose objects", packed: false }, { shape: "packed objects", packed: true }])("saves a repository whose commit-graph is damaged ($shape)", async ({ packed }) => {
    const { cwd } = await repository({ packed });
    await damageGraph(cwd);
    const result = await saveFrom(cwd, "capture");
    expect(result).toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    expect(result.entries).toBeGreaterThan(0);
  }, 60_000);

  it("the finish's check passes a repository whose commit-graph is damaged, and the save agrees", async () => {
    const { cwd } = await repository();
    await damageGraph(cwd);
    await expect(saveFrom(cwd, "check")).resolves.toBeDefined();
  }, 60_000);

  it("the finish's check still refuses a repository with a real missing object, as the save does", async () => {
    const { cwd, git } = await repository();
    const head = await git(["rev-parse", "HEAD"]);
    const tree = await git(["rev-parse", "HEAD^{tree}"]);
    await fs.rm(path.join(cwd, ".git", "objects", tree.slice(0, 2), tree.slice(2)), { force: true });
    expect(head).toMatch(/^[0-9a-f]{40}$/u);
    const saved = await saveFrom(cwd, "capture").then(() => "saved", () => "refused");
    const checked = await saveFrom(cwd, "check").then(() => "passed", () => "refused");
    expect(saved).toBe("refused");
    expect(checked).toBe("refused");
  }, 60_000);

  // The same class: the multi-pack-index is an optional cache over the packs, and git's fsck verifies it too (exit bit 32).
  it("saves a repository whose multi-pack-index is damaged, and the finish's check passes it; git itself refuses it (32)", async () => {
    const { cwd, git } = await repository({ packed: true });
    await git(["multi-pack-index", "write"]);
    const file = path.join(cwd, ".git", "objects", "pack", "multi-pack-index");
    await fs.chmod(file, 0o644);
    const bytes = await fs.readFile(file);
    for (let index = Math.min(40, bytes.length - 1); index < Math.min(bytes.length, 80); index++) bytes[index] = bytes[index]! ^ 0xff;
    await fs.writeFile(file, bytes);
    const control = await execute("git", ["-C", cwd, "-c", "core.commitGraph=false", "fsck", "--connectivity-only", "--no-dangling"], { env: gitEnv })
      .then(() => 0, (error: { code?: number }) => error.code);
    expect(control).toBe(32);
    await expect(saveFrom(cwd, "capture")).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    await expect(saveFrom(cwd, "check")).resolves.toBeDefined();
  }, 60_000);

  it("the finish answers a real missing object with its own refusal, and never tells the agent to remove the repository", async () => {
    const { cwd, git } = await repository();
    const tree = await git(["rev-parse", "HEAD^{tree}"]);
    await fs.rm(path.join(cwd, ".git", "objects", tree.slice(0, 2), tree.slice(2)), { force: true });
    const { check, feedback } = await finishCheck(cwd);
    expect(check).toMatchObject({ refusal: "remote_workspace_archive_git_object_missing", repository: "repo=." });
    expect(feedback).toContain("missing");
    expect(feedback).toContain("paperclip_block");
    // Never the stale-entry answer: removing this .git or its directory would lose five real commits. The one "remove" is the warning.
    expect(feedback).toContain("Do not remove the repository's .git or its directory");
    expect(feedback!.replace("Do not remove the repository's .git or its directory", "")).not.toMatch(/remove|prune|delete/iu);
    expect(await git(["rev-list", "--count", "HEAD"])).toBe("5");
  }, 60_000);

  it("git dying inside the finish's fsck (a fatal allocation, exit 128) is not a refusal: the save decides", async () => {
    const { cwd, git } = await repository();
    await fs.writeFile(path.join(root, "message.txt"), `${"m".repeat(300_000)}\n`);
    await git(["commit", "-q", "--allow-empty", "-F", path.join(root, "message.txt")]);
    // Control: under this allocation limit git's fsck dies (exit 128, "fatal: attempting to allocate"); the other Git calls of the check do not.
    const fsck = await execute("git", ["-C", cwd, "-c", "core.commitGraph=false", "fsck", "--connectivity-only", "--no-dangling"], { env: { ...gitEnv, GIT_ALLOC_LIMIT: "100000" } })
      .then(() => ({ code: 0, stderr: "" }), (error: { code?: number; stderr?: string }) => ({ code: error.code, stderr: error.stderr ?? "" }));
    expect(fsck).toMatchObject({ code: 128, stderr: expect.stringContaining("fatal: attempting to allocate") });
    const { stdout, check } = await finishCheck(cwd, { GIT_ALLOC_LIMIT: "100000" });
    expect(check).toBeNull();
    expect(JSON.parse(stdout)).toMatchObject({ ok: false, refusal: null });
  }, 60_000);

  /** A workspace holding two repositories: `a`, whose fsck dies under GIT_ALLOC_LIMIT (one 300 KB commit message), then `b`, optionally mid-rebase. */
  async function twoRepositories(options: { rebaseInB: boolean }) {
    const workspace = path.join(root, "workspace");
    const gitIn = (cwd: string) => (args: string[]) => execute("git", ["-C", cwd, ...args], { env: gitEnv, maxBuffer: 16 * 1024 * 1024 }).then(result => result.stdout.trim());
    const a = gitIn(path.join(workspace, "a")), b = gitIn(path.join(workspace, "b"));
    for (const [name, git] of [["a", a], ["b", b]] as const) {
      await fs.mkdir(path.join(workspace, name), { recursive: true });
      await git(["init", "-q", "-b", "main"]);
      await fs.writeFile(path.join(workspace, name, "work.txt"), "base\n");
      await git(["add", "."]);
      await git(["commit", "-qm", "base"]);
    }
    await fs.writeFile(path.join(root, "message.txt"), `${"m".repeat(300_000)}\n`);
    await a(["commit", "-q", "--allow-empty", "-F", path.join(root, "message.txt")]);
    if (options.rebaseInB) {
      await b(["checkout", "-q", "-b", "topic"]);
      await fs.writeFile(path.join(workspace, "b", "work.txt"), "topic\n");
      await b(["commit", "-qam", "topic"]);
      await b(["checkout", "-q", "main"]);
      await fs.writeFile(path.join(workspace, "b", "work.txt"), "main\n");
      await b(["commit", "-qam", "main"]);
      await b(["checkout", "-q", "topic"]);
      const stopped = await b(["rebase", "main"]).then(() => false, () => true);
      expect(stopped).toBe(true);
      await expect(fs.lstat(path.join(workspace, "b", ".git", "rebase-merge"))).resolves.toBeDefined();
    }
    // Control: under this allocation limit git's fsck of `a` dies (exit 128); `b` is small.
    const fsck = await execute("git", ["-C", path.join(workspace, "a"), "-c", "core.commitGraph=false", "fsck", "--connectivity-only", "--no-dangling"],
      { env: { ...gitEnv, GIT_ALLOC_LIMIT: "100000" } }).then(() => 0, (error: { code?: number }) => error.code);
    expect(fsck).toBe(128);
    return workspace;
  }

  it("RED: git dying in an earlier repository's fsck still leaves a later repository's unfinished rebase to the agent", async () => {
    const workspace = await twoRepositories({ rebaseInB: true });
    const { stdout, check, feedback } = await finishCheck(workspace, { GIT_ALLOC_LIMIT: "100000" });
    process.stdout.write(`TWO_REPOSITORIES ${stdout}\n`);
    expect(check).toMatchObject({ refusal: expect.stringMatching(/^remote_workspace_archive_git_operation_in_progress/u), repository: "repo=b", operation: "rebase" });
    expect(feedback).toContain("rebase --abort");
  }, 60_000);

  it("an earlier repository's dying fsck with a clean later repository stays undecided: the save decides", async () => {
    const workspace = await twoRepositories({ rebaseInB: false });
    const { stdout, check } = await finishCheck(workspace, { GIT_ALLOC_LIMIT: "100000" });
    expect(check).toBeNull();
    expect(JSON.parse(stdout)).toMatchObject({ ok: false, refusal: null });
  }, 60_000);

  /**
   * A workspace of two repositories in which git's fsck of the first, `a`, never answers: a pack index that is a FIFO
   * blocks git's first object lookup, so the check's budget cuts that fsck. The second, `b`, is mid-rebase when asked.
   */
  async function hungFirstRepository(options: { rebaseInB: boolean }) {
    const workspace = await twoRepositories({ rebaseInB: options.rebaseInB });
    const pack = path.join(workspace, "a", ".git", "objects", "pack", `pack-${"1".padStart(40, "0")}`);
    await execute("mkfifo", [`${pack}.idx`]);
    await fs.writeFile(`${pack}.pack`, "");
    // Control: git's own fsck of `a` does not answer within 3 s.
    const control = await execute("git", ["-C", path.join(workspace, "a"), "-c", "core.commitGraph=false", "fsck", "--connectivity-only", "--no-dangling"],
      { env: gitEnv, timeout: 3_000 }).then(() => "answered", (error: { killed?: boolean }) => error.killed ? "killed" : "failed");
    expect(control).toBe("killed");
    return workspace;
  }

  it("RED: an earlier repository's fsck cut by the check's budget still leaves a later repository's unfinished rebase to the agent", async () => {
    const workspace = await hungFirstRepository({ rebaseInB: true });
    const { stdout, check, feedback } = await finishCheck(workspace, { PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS: "3000" });
    process.stdout.write(`BUDGET_CUT_REBASE ${stdout}\n`);
    expect(check).toMatchObject({ refusal: expect.stringMatching(/^remote_workspace_archive_git_operation_in_progress/u), repository: "repo=b", operation: "rebase" });
    expect(feedback).toContain("rebase --abort");
  }, 60_000);

  it("RED: a check whose budget ran out names each repository it left unchecked by its ordinal, never by its path or a hash of it", async () => {
    const workspace = await hungFirstRepository({ rebaseInB: false });
    const { stdout, check } = await finishCheck(workspace, { PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS: "3000" });
    process.stdout.write(`BUDGET_CUT_UNCHECKED ${stdout}\n`);
    expect(check).toBeNull();
    expect(JSON.parse(stdout)).toMatchObject({ ok: false, refusal: null, timedOut: true, unchecked: [2], uncheckedCount: 1, repositories: 2 });
    expect(remoteWorkspaceSaveCheckTimedOut(stdout)).toBe(true);
    // What the run's save-check event records: the count and the ordinal, and nothing derived from the name "b".
    const recorded = remoteWorkspaceSaveCheckUnchecked(stdout);
    expect(recorded).toBe("1 of 2 unchecked: #2");
    const hashOfB = (await import("node:crypto")).createHash("sha256").update("b").digest("hex");
    expect(stdout.includes(hashOfB.slice(0, 12))).toBe(false);
  }, 60_000);

  it("RED: a full clone whose commit-graph and multi-pack-index are damaged is saved without them, and the restored copy works with plain git", async () => {
    const { cwd, git } = await repository({ packed: true });
    await git(["multi-pack-index", "write"]);
    const midx = path.join(cwd, ".git", "objects", "pack", "multi-pack-index");
    await fs.chmod(midx, 0o644);
    const bytes = await fs.readFile(midx);
    for (let index = Math.min(40, bytes.length - 1); index < Math.min(bytes.length, 80); index++) bytes[index] = bytes[index]! ^ 0xff;
    await fs.writeFile(midx, bytes);
    await damageGraph(cwd);
    const saved = await saveFrom(cwd, "capture");
    const restored = path.join(root, "restored");
    await workspaceArchive({ kind: "restore", archivePath: path.join(root, "capture.pcws"), targetDir: restored,
      expectedManifestDigest: saved.manifestDigest });
    const present = async (relative: string) => fs.lstat(path.join(restored, ".git", "objects", relative)).then(() => true, () => false);
    const plainFsck = await execute("git", ["-C", restored, "fsck", "--connectivity-only", "--no-dangling"], { env: gitEnv })
      .then(() => 0, (error: { code?: number }) => error.code);
    const observed = { commitGraph: await present("info/commit-graph"), multiPackIndex: await present("pack/multi-pack-index"), plainFsck,
      commits: await execute("git", ["-C", restored, "rev-list", "--count", "HEAD"], { env: gitEnv }).then(result => result.stdout.trim(), () => "failed") };
    process.stdout.write(`RESTORED_CACHES ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ commitGraph: false, multiPackIndex: false, plainFsck: 0, commits: "5" });
  }, 60_000);

  // The sharper shape: a SHALLOW repository whose graph is intact on disk but was written before a fetch that moved the shallow boundary: no flipped bytes, git itself calls it inconsistent.
  async function staleShallowRepository() {
    const upstream = path.join(root, "upstream");
    await fs.mkdir(upstream);
    const up = (args: string[]) => execute("git", ["-C", upstream, ...args], { env: gitEnv }).then(result => result.stdout.trim());
    await up(["init", "-q", "-b", "main"]);
    for (let index = 0; index < 8; index++) { await fs.writeFile(path.join(upstream, "work.txt"), `change ${index}\n`); await up(["add", "."]); await up(["commit", "-qm", `change ${index}`]); }
    const cwd = path.join(root, "source");
    await execute("git", ["clone", "-q", `file://${upstream}`, cwd], { env: gitEnv });
    const git = (args: string[]) => execute("git", ["-C", cwd, ...args], { env: gitEnv }).then(result => result.stdout.trim());
    await git(["commit-graph", "write", "--reachable"]);
    // The shallow boundary moves in AFTER the graph was written (the graph still lists the parents the boundary now cuts).
    await git(["fetch", "-q", "--depth", "2", "origin"]);
    return { cwd, git };
  }

  it("saves a shallow repository whose commit-graph is stale against the moved shallow boundary, and the check passes it", async () => {
    const { cwd, git } = await staleShallowRepository();
    // The stale state: a graph written over the full history (eight commits), in a repository now cut to two.
    await expect(fs.stat(path.join(cwd, ".git", "objects", "info", "commit-graph"))).resolves.toBeDefined();
    expect((await fs.readFile(path.join(cwd, ".git", "shallow"), "utf8")).trim()).toMatch(/^[0-9a-f]{40}$/u);
    expect(await git(["rev-list", "--count", "HEAD"])).toBe("2");
    // The base's verification (the graph read): git 2.43, as on the real box, refuses this shape with the graph-only bit (16); a git that
    // never reads a graph in a shallow repository passes it either way. Either way the save, which ignores the graph, must save it.
    const graphVerify = await git(["commit-graph", "verify"]).then(() => 0, (error: { code?: number }) => error.code);
    const baseFsck = await git(["fsck", "--connectivity-only", "--no-dangling"]).then(() => 0, (error: { code?: number }) => error.code);
    expect(baseFsck).toBe(graphVerify === 0 ? 0 : 16);
    await expect(saveFrom(cwd, "capture")).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    await expect(saveFrom(cwd, "check")).resolves.toBeDefined();
  }, 60_000);
});

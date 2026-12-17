import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { workspaceArchive } from "./remote-workspace-snapshot-archive.js";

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
    const { cwd } = await staleShallowRepository();
    await expect(saveFrom(cwd, "capture")).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    await expect(saveFrom(cwd, "check")).resolves.toBeDefined();
  }, 60_000);
});

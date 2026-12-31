import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { captureRemoteWorkspaceDirectory, remoteWorkspaceCheckScript, remoteWorkspaceGitSettingRefusal } from "./remote-workspace-snapshot-archive.js";

const execute = promisify(execFile);
const gitEnv = {
  ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_TERMINAL_PROMPT: "0",
  GIT_AUTHOR_NAME: "Snapshot", GIT_COMMITTER_NAME: "Snapshot",
  GIT_AUTHOR_EMAIL: "snapshot@example.test", GIT_COMMITTER_EMAIL: "snapshot@example.test",
};

// A blob:none partial clone whose remote has a non-URL push target, as a sandbox
// that must not push records it. Its history blobs were never downloaded.
describe.skipIf(process.platform === "win32")("saving a partial clone's workspace", () => {
  let root: string;
  const git = async (cwd: string, args: string[]) => (await execute("git", ["-C", cwd, ...args], { env: gitEnv })).stdout.trim();

  beforeEach(async () => {
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-partial-clone-capture-")));
  });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); });

  async function partialClone(options: { depth?: number } = {}) {
    const source = path.join(root, "origin");
    await fs.mkdir(source);
    await git(source, ["init", "-q", "-b", "master"]);
    await git(source, ["config", "uploadpack.allowfilter", "true"]);
    for (const version of [1, 2, 3]) {
      await fs.writeFile(path.join(source, "work.txt"), `version ${version}\n`);
      await git(source, ["add", "."]);
      await git(source, ["commit", "-qm", `version ${version}`]);
    }
    const workspace = path.join(root, "workspace");
    await git(root, ["clone", "-q", "--filter=blob:none", ...(options.depth ? [`--depth=${options.depth}`] : []), `file://${source}`, workspace]);
    await git(workspace, ["config", "remote.origin.url", "https://example.invalid/team/repo.git"]);
    await git(workspace, ["config", "remote.origin.pushurl", "no_push"]);
    const missing = (await execute("git", ["-C", workspace, "rev-list", "--objects", "--all", "--missing=print"],
      { env: { ...gitEnv, GIT_NO_LAZY_FETCH: "1" } })).stdout.trim()
      .split("\n").filter(line => line.startsWith("?"));
    if (options.depth) expect(missing).toEqual([]);
    else expect(missing.length).toBeGreaterThan(0);
    return { source, workspace };
  }

  async function partialShallowWithStaleCommitGraph() {
    const source = path.join(root, "origin");
    await fs.mkdir(source);
    await git(source, ["init", "-q", "-b", "main"]);
    await git(source, ["config", "uploadpack.allowfilter", "true"]);
    for (let version = 1; version <= 8; version++) {
      await fs.writeFile(path.join(source, "work.txt"), `version ${version}\n`);
      await git(source, ["add", "."]);
      await git(source, ["commit", "-qm", `version ${version}`]);
    }
    const workspace = path.join(root, "workspace");
    await git(root, ["clone", "-q", "--filter=blob:none", `file://${source}`, workspace]);
    await git(workspace, ["commit-graph", "write", "--reachable"]);
    await git(workspace, ["fetch", "-q", "--depth", "2", "origin"]);
    await git(workspace, ["config", "remote.origin.url", "https://example.invalid/team/repo.git"]);
    await git(workspace, ["config", "remote.origin.pushurl", "https://push-disabled.invalid/no-push.git"]);
    return { source, workspace };
  }

  const capture = (cwd: string) => captureRemoteWorkspaceDirectory({ cwd, archivePath: path.join(root, "workspace.pcws") });
  const refusal = async (cwd: string) => remoteWorkspaceGitSettingRefusal(await capture(cwd).then(() => null, (error: unknown) => error));

  it("refuses at once, naming the filter, when only the clone's promisor mark was removed", async () => {
    // Git still counts origin as a promisor by its filter, and its history
    // blobs are missing. The copy leaves the remote out, so Git's object check
    // on the copy fails; that failure used to be retried as a transient fault.
    const { workspace } = await partialClone();
    await git(workspace, ["config", "--unset", "remote.origin.promisor"]);
    expect(await refusal(workspace)).toMatch(/key=remote\.origin\.partialclonefilter reason=promisor_remote_url_not_portable$/);
  }, 60_000);

  it("still saves that clone when none of the objects its filter promises is missing", async () => {
    // A shallow filtered clone whose checkout fetched every blob it reaches:
    // the copy is complete without the remote, as before.
    const { workspace } = await partialClone({ depth: 1 });
    await git(workspace, ["config", "--unset", "remote.origin.promisor"]);
    await expect(capture(workspace)).resolves.toBeTruthy();
  }, 60_000);

  it("still names the promisor mark when the remote's push target is not portable", async () => {
    const { workspace } = await partialClone();
    expect(await refusal(workspace)).toMatch(/key=remote\.origin\.promisor reason=promisor_remote_url_not_portable$/);
  }, 60_000);

  it("saves a marked partial clone whose push target is an unpushable https address", async () => {
    // The repair a board can make in the sandbox: keep the mark, make the push target portable.
    const { workspace } = await partialClone();
    await git(workspace, ["config", "remote.origin.pushurl", "https://push-disabled.invalid/no-push.git"]);
    await expect(capture(workspace)).resolves.toBeTruthy();
  }, 60_000);

  it("saves a blob:none partial clone whose commit-graph predates a --depth fetch", async () => {
    const { workspace } = await partialShallowWithStaleCommitGraph();
    expect({
      shallow: await git(workspace, ["rev-parse", "--is-shallow-repository"]),
      promisor: await git(workspace, ["config", "--get", "remote.origin.promisor"]),
      filter: await git(workspace, ["config", "--get", "remote.origin.partialclonefilter"]),
      commitGraph: await fs.stat(path.join(workspace, ".git", "objects", "info", "commit-graph")).then(() => true, () => false),
    }).toEqual({ shallow: "true", promisor: "true", filter: "blob:none", commitGraph: true });
    const saved = await capture(workspace);
    expect(saved.schema).toBe("paperclip.remote-workspace-archive.v1");
    expect(saved.entries).toBeGreaterThan(0);
  }, 60_000);

  it("accepts the same partial/shallow repository in the finish workspace check", async () => {
    const { workspace } = await partialShallowWithStaleCommitGraph();
    const { stdout } = await execute(process.execPath, ["-e", remoteWorkspaceCheckScript(), workspace], {
      cwd: workspace,
      timeout: 30_000,
      maxBuffer: 8 * 1024 * 1024,
      env: {
        ...process.env,
        NODE_OPTIONS: "",
        NODE_PATH: "",
        NODE_NO_WARNINGS: "1",
        PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS: "20000",
      },
    });
    expect(stdout.trim()).toBe(JSON.stringify({ ok: true }));
  }, 60_000);
});

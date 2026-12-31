import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { and, asc, eq } from "drizzle-orm";
import { agents, companies, createDb, executionWorkspaces, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { finishWorkspaceSaveCheck, WORKSPACE_SAVE_CHECK_EVENT_TYPE } from "./native-runtime/native-workspace-save-check.js";
import { workspaceSaveRestCause } from "./native-runtime/native-workspace-failure.js";
import { remoteWorkspaceFailureCause } from "./remote-workspace-transport.js";
import {
  readRemoteWorkspaceSaveCheck,
  remoteWorkspaceCaptureFailureMessage,
  remoteWorkspaceCheckScript,
  workspaceArchive,
} from "./remote-workspace-snapshot-archive.js";

const run = promisify(execFile);
const gitEnv = {
  ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null", GIT_TERMINAL_PROMPT: "0",
  GIT_AUTHOR_NAME: "Snapshot", GIT_COMMITTER_NAME: "Snapshot",
  GIT_AUTHOR_EMAIL: "snapshot@example.test", GIT_COMMITTER_EMAIL: "snapshot@example.test",
};
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

/**
 * A blob:none clone of a small public repository, with made-up data, drives the real workspaceArchive and the real
 * finish save check. An agent that runs `git fetch --refetch origin` while the clone still has its filter, then unsets
 * remote.origin.promisor and remote.origin.partialclonefilter, leaves missing blobs that were never fetched: both pass.
 * When the repository also lost an object of its own, the check must refuse the workspace with a named, agent-actionable
 * reason; capture must name the same refusal instead of an unnamed Git exit.
 */
describe.skipIf(process.platform === "win32")("the finish save check runs the capture's Git connectivity check", () => {
  let root: string;
  const git = async (cwd: string, args: string[], env: NodeJS.ProcessEnv = {}) =>
    (await run("git", ["-C", cwd, ...args], { env: { ...gitEnv, ...env } })).stdout.trim();

  beforeEach(async () => {
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-save-check-connectivity-")));
  });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); });

  async function publicRepository() {
    const source = path.join(root, "origin");
    await fs.mkdir(source);
    await git(source, ["init", "-q", "-b", "main"]);
    await git(source, ["config", "uploadpack.allowFilter", "true"]);
    for (let version = 1; version <= 4; version++) {
      await fs.writeFile(path.join(source, "work.txt"), `version ${version}\n`);
      await git(source, ["add", "."]);
      await git(source, ["commit", "-qm", `version ${version}`]);
    }
    return source;
  }

  async function blobNoneClone(name: string) {
    const source = await publicRepository();
    const workspace = path.join(root, name);
    await git(root, ["clone", "-q", "--filter=blob:none", `file://${source}`, workspace]);
    return { source, workspace };
  }

  async function portableOrigin(workspace: string) {
    await git(workspace, ["remote", "set-url", "origin", "https://example.invalid/public/repo.git"]);
  }

  async function missingObjects(workspace: string) {
    return (await git(workspace, ["rev-list", "--objects", "--all", "--missing=print"], { GIT_NO_LAZY_FETCH: "1" }))
      .split("\n").filter(line => line.startsWith("?"));
  }

  /** Refetch while the filter is still set, then unset both keys, leaving missing blobs with no promisor. */
  async function missingBlobsWithoutPromisor(name: string) {
    const { workspace } = await blobNoneClone(name);
    // Without Git's tidying in the background, which could pack the object before this test loses it.
    await git(workspace, ["-c", "maintenance.auto=false", "fetch", "--refetch", "origin"]);
    await git(workspace, ["config", "--unset", "remote.origin.promisor"]);
    await git(workspace, ["config", "--unset", "remote.origin.partialclonefilter"]);
    await portableOrigin(workspace);
    return workspace;
  }

  const check = (workspace: string) => workspaceArchive({ kind: "check", cwd: workspace, archivePath: "" });
  const capture = (workspace: string, archivePath: string) => workspaceArchive({ kind: "capture", cwd: workspace, archivePath });

  it("passes check and capture when the blobs that no promisor names any more were never fetched", async () => {
    const workspace = await missingBlobsWithoutPromisor("never-fetched");
    expect(await missingObjects(workspace)).toHaveLength(3);
    await expect(check(workspace)).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    await expect(capture(workspace, path.join(root, "never-fetched.pcws"))).resolves.toMatchObject({ entries: expect.any(Number) });
  }, 60_000);

  it("refuses a repository that lost an object of its own in check and capture, and names the agent's repair", async () => {
    const workspace = await missingBlobsWithoutPromisor("missing-blobs");
    await fs.writeFile(path.join(workspace, "own.txt"), "own work\n");
    await git(workspace, ["add", "own.txt"]);
    await git(workspace, ["commit", "-qm", "Own work"]);
    const lost = await git(workspace, ["rev-parse", "HEAD:own.txt"]);
    await fs.rm(path.join(workspace, ".git", "objects", lost.slice(0, 2), lost.slice(2)));
    expect(await missingObjects(workspace)).toHaveLength(4);
    await expect(check(workspace)).rejects.toThrow(/^remote_workspace_archive_git_object_missing$/);
    const refusal = await capture(workspace, path.join(root, "missing.pcws")).then(() => null, (error: Error) => error);
    expect(refusal?.message).toBe("remote_workspace_archive_git_object_missing: repo=.");
    expect(remoteWorkspaceCaptureFailureMessage({ message: "remote_workspace_archive_git_object_missing" }))
      .toBe("remote_workspace_archive_git_object_missing");
    // The save's failure survives transport redaction, names the cause, and rests for the agent instead of a retry.
    expect(remoteWorkspaceFailureCause(refusal)).toBe("remote_workspace_archive_git_object_missing: repo=.");
    expect(workspaceSaveRestCause(refusal)).toBe("git_object_missing");

    // The real check script runs workspaceArchive in a sandbox-like process; the finish reads its refusal back.
    const { stdout } = await run(process.execPath, ["-e", remoteWorkspaceCheckScript(), workspace], {
      cwd: workspace, timeout: 30_000, maxBuffer: 8 * 1024 * 1024,
      env: { ...process.env, NODE_OPTIONS: "", NODE_PATH: "", NODE_NO_WARNINGS: "1", PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS: "20000" },
    });
    expect(JSON.parse(stdout)).toMatchObject({ ok: false, refusal: "remote_workspace_archive_git_object_missing", repository: "repo=." });
    expect(readRemoteWorkspaceSaveCheck(stdout)).toMatchObject({
      refusal: "remote_workspace_archive_git_object_missing", repository: "repo=.", operation: null,
    });
  }, 60_000);

  it("passes check and capture on an untouched blob:none clone whose promisor stays", async () => {
    const { workspace } = await blobNoneClone("untouched");
    await portableOrigin(workspace);
    expect((await missingObjects(workspace)).length).toBeGreaterThan(0);
    await expect(check(workspace)).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    await expect(capture(workspace, path.join(root, "untouched.pcws"))).resolves.toMatchObject({ entries: expect.any(Number) });
  }, 60_000);

  it("passes check and capture when the only missing object is kept by a partial clone's reflog", async () => {
    const { workspace } = await blobNoneClone("reflog-only");
    await portableOrigin(workspace);
    await fs.writeFile(path.join(workspace, "reflog-only.txt"), "only in the reflog\n");
    await git(workspace, ["add", "reflog-only.txt"]);
    await git(workspace, ["commit", "-qm", "Reflog only"]);
    const dropped = await git(workspace, ["rev-parse", "HEAD"]);
    await git(workspace, ["reset", "--hard", "HEAD~1"]);
    await fs.rm(path.join(workspace, ".git", "objects", dropped.slice(0, 2), dropped.slice(2)));
    expect(await fs.readFile(path.join(workspace, ".git", "logs", "HEAD"), "utf8")).toContain(dropped);
    expect(await git(workspace, ["rev-list", "--all"])).not.toContain(dropped);

    await expect(check(workspace)).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    await expect(capture(workspace, path.join(root, "reflog-only.pcws"))).resolves.toMatchObject({ entries: expect.any(Number) });
  }, 60_000);

  it("round-trips an unpushed commit through capture and restore with the promisor kept", async () => {
    const { workspace } = await blobNoneClone("unpushed");
    await portableOrigin(workspace);
    await fs.writeFile(path.join(workspace, "unpushed.txt"), "unpushed work\n");
    await git(workspace, ["add", "unpushed.txt"]);
    await git(workspace, ["commit", "-qm", "Unpushed work"]);
    const head = await git(workspace, ["rev-parse", "HEAD"]);
    const missingBefore = await missingObjects(workspace);

    await expect(check(workspace)).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    const archivePath = path.join(root, "unpushed.pcws");
    const saved = await capture(workspace, archivePath);
    const targetDir = path.join(root, "restored");
    await workspaceArchive({ kind: "restore", archivePath, targetDir, expectedManifestDigest: saved.manifestDigest });

    expect(await git(targetDir, ["rev-parse", "HEAD"])).toBe(head);
    expect(await fs.readFile(path.join(targetDir, "unpushed.txt"), "utf8")).toBe("unpushed work\n");
    expect(await git(targetDir, ["config", "--get", "remote.origin.promisor"])).toBe("true");
    expect(await git(targetDir, ["config", "--get", "remote.origin.partialclonefilter"])).toBe("blob:none");
    expect(await missingObjects(targetDir)).toEqual(missingBefore);
    await expect(git(targetDir, ["fsck", "--connectivity-only", "--no-dangling"])).resolves.toBeDefined();
  }, 60_000);

  it("passes check and capture after a real conversion that downloads every blob", async () => {
    const { workspace } = await blobNoneClone("converted");
    await git(workspace, ["config", "--unset", "remote.origin.partialclonefilter"]);
    await git(workspace, ["-c", "maintenance.auto=false", "fetch", "--refetch", "origin"]);
    await git(workspace, ["config", "--unset", "remote.origin.promisor"]);
    await portableOrigin(workspace);
    expect(await missingObjects(workspace)).toEqual([]);
    await expect(check(workspace)).resolves.toMatchObject({ schema: "paperclip.remote-workspace-archive.v1" });
    await expect(capture(workspace, path.join(root, "converted.pcws"))).resolves.toMatchObject({ entries: expect.any(Number) });
  }, 60_000);
});

/**
 * The blocked finish hears the missing-object refusal through the real check script and the real run-event rows, and
 * hands it back to the agent once while it can repair the workspace.
 */
describeEmbeddedPostgres("the finish hands back a missing-object refusal to a blocked report", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  const made: string[] = [];
  const companyId = randomUUID(), agentId = randomUUID();
  const runner: Pick<CommandManagedRuntimeRunner, "execute"> = {
    async execute(input) {
      const startedAt = new Date().toISOString();
      try {
        const { stdout, stderr } = await run(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs,
          env: { ...gitEnv, ...input.env }, maxBuffer: 8 * 1024 * 1024 });
        return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt };
      } catch (error) {
        const failed = error as { code?: number; signal?: string | null; killed?: boolean; stdout?: string; stderr?: string };
        return { exitCode: typeof failed.code === "number" ? failed.code : 1, signal: failed.signal ?? null, timedOut: failed.killed === true,
          stdout: failed.stdout ?? "", stderr: failed.stderr ?? "", pid: null, startedAt };
      }
    },
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-connectivity-save-check-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
    await db.insert(companies).values({ id: companyId, name: "Connectivity save check", issuePrefix: "CSC" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Connectivity save check agent", adapterType: "paperclip_runner", status: "running" });
  }, 120_000);

  afterAll(async () => {
    for (const dir of made.splice(0)) await fs.rm(dir, { recursive: true, force: true });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  const git = async (cwd: string, args: string[]) =>
    (await run("git", ["-C", cwd, ...args], { env: gitEnv })).stdout.trim();

  async function seed() {
    const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "connectivity-save-check-")));
    made.push(root);
    const origin = path.join(root, "origin");
    await fs.mkdir(origin);
    await git(origin, ["init", "-q", "-b", "main"]);
    await git(origin, ["config", "uploadpack.allowFilter", "true"]);
    for (let version = 1; version <= 4; version++) {
      await fs.writeFile(path.join(origin, "work.txt"), `version ${version}\n`);
      await git(origin, ["add", "."]);
      await git(origin, ["commit", "-qm", `version ${version}`]);
    }
    const workspace = path.join(root, "workspace");
    await git(root, ["clone", "-q", "--filter=blob:none", `file://${origin}`, workspace]);
    await git(workspace, ["-c", "maintenance.auto=false", "fetch", "--refetch", "origin"]);
    await git(workspace, ["config", "--unset", "remote.origin.promisor"]);
    await git(workspace, ["config", "--unset", "remote.origin.partialclonefilter"]);
    await git(workspace, ["remote", "set-url", "origin", "https://example.invalid/public/repo.git"]);
    await fs.writeFile(path.join(workspace, "own.txt"), "own work\n");
    await git(workspace, ["add", "own.txt"]);
    await git(workspace, ["commit", "-qm", "Own work"]);
    const lost = await git(workspace, ["rev-parse", "HEAD:own.txt"]);
    await fs.rm(path.join(workspace, ".git", "objects", lost.slice(0, 2), lost.slice(2)));
    const runId = randomUUID(), workspaceId = randomUUID(), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", startedAt: new Date() });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, mode: "isolated_workspace", strategyType: "remote_sandbox",
      name: "Connectivity save check box", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId: null, source: { kind: "empty" },
        location: { environmentId: randomUUID(), leaseId, providerLeaseId: "connectivity-save-check-lease", remoteCwd: workspace },
        writerRunId: runId, dirty: true } } });
    const finish = (blocked: boolean) => finishWorkspaceSaveCheck({
      db: db as never, binding: { companyId, agentId, executionWorkspaceId: workspaceId }, runId, pluginTask: null,
      remoteTarget: { leaseId }, runner, result: { reportedWorkDisposition: blocked ? "blocked" : null } })
      .then(() => "went through", (error: Error) => `handed back: ${error.message}`);
    const outcomes = async () => (await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE)))
      .orderBy(asc(heartbeatRunEvents.seq))).map(row => {
        const payload = row.payload as { outcome?: string; reason?: string | null };
        return `${payload.outcome}${payload.reason ? `:${payload.reason}` : ""}`;
      });
    return { finish, outcomes };
  }

  it("hands the missing-object refusal back once with the repair, then lets the blocked report go through", async () => {
    const box = await seed();
    const first = await box.finish(true);
    const second = await box.finish(true);
    expect({ first, second, outcomes: await box.outcomes() }, first).toMatchObject({
      first: expect.stringMatching(/^handed back: Paperclip saves this workspace.*remote_workspace_archive_git_object_missing/),
      second: "went through",
      outcomes: ["refused:git_object_missing", "refused:git_object_missing"],
    });
    expect(first).toContain("Do not remove the repository's .git or its directory");
    expect(first).toContain("Restore the missing object");
  }, 60_000);
});

// Fork: a task whose last save needs a base. When the store has lost that, a start stops by name and keeps everything, and so does whatever comes after it: a message,
// the server's own periodic work and the end of the task. A person's Retry takes a new folder in this build, and the old one stays as it is. Real queue, worker, PostgreSQL, store client, executor, Runner and Git.
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { asc, desc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { activityLog, agents, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { DELTA_WORKSPACE_ARCHIVE_FORMAT, WORKSPACE_ARCHIVE_FORMAT } from "../remote-workspace-archive-io.js";

const SETTING = "PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA", WORDS = "Check April too.";

describeEmbeddedPostgres("a task whose last save needs a base that the store has lost", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture, { workspaceSnapshots: true });
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, directory: string;
  beforeAll(async () => { directory = await mkdtemp(join(tmpdir(), "lost-delta-base-")); });
  afterAll(() => rm(directory, { recursive: true, force: true }));
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    vi.stubEnv(SETTING, "on"); vi.stubEnv(`${SETTING}_COMPANIES`, t.companyId); vi.stubEnv(`${SETTING}_REPOSITORIES`, "*");
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_RETENTION", "off");
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    await t.db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - interval '61 minutes'` }).where(eq(activityLog.action, "workspace.snapshot_missing"));
  });
  afterEach(async () => { await t?.close(); });

  const issue = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const workspace = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, (await issue()).executionWorkspaceId!)))[0]!;
  const authority = async () => (await workspace()).metadata!.remoteWorkspace as { snapshotId: string | null; epoch: number; dirty: boolean; writerRunId: string | null };
  const saved = async () => (await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, (await authority()).snapshotId!)))[0]!;
  const folder = async () => {
    const { id, providerRef } = await workspace();
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.executionWorkspaceId, id)).orderBy(desc(environmentLeases.acquiredAt));
    return t.boxes.get(leases.find(lease => t.boxes.has(lease.providerLeaseId!))!.providerLeaseId!)!.outside(providerRef!);
  };
  const objectUrl = (key: string) => `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!}/maintenance-test/${key.split("/").map(encodeURIComponent).join("/")}`;
  const statuses = async () => (await t.runs()).map(run => run.status);
  /** Three finished turns. The last one's save is small, and only the base has the large file. */
  async function smallSaved(lose = true) {
    await t.say("Check March."); await t.drain();
    await writeFile(join(await folder(), "large.bin"), randomBytes(2 * 1024 * 1024));
    await t.say("Check May."); await t.drain(); const base = await saved();
    await writeFile(join(await folder(), "draft.txt"), "never committed\n");
    await t.say("Check June."); await t.drain(); await t.heartbeat.drainActiveRunExecutions(); const small = await saved();
    expect(await statuses()).toEqual(["succeeded", "succeeded", "succeeded"]);
    expect(base).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null }); expect(small).toMatchObject({ format: DELTA_WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: base.id });
    const bytes = Buffer.from(await (await fetch(objectUrl(base.objectKey!))).arrayBuffer());
    const back = async () => expect((await fetch(objectUrl(base.objectKey!), { method: "PUT", body: bytes })).status).toBe(200);
    if (lose) expect((await fetch(objectUrl(base.objectKey!), { method: "DELETE" })).status).toBe(204);
    return { base, small, back, workspaceId: (await workspace()).id,
      saves: (await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, t.companyId))).length };
  }
  const removeBox = () => environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
  async function press() {
    const failed = (await t.runs()).at(-1)!, app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
    await t.drain();
    return response;
  }
  /** The server's own periodic work, once for every hour that passes. */
  async function serverWorks(passes: number) {
    for (let pass = 0; pass < passes; pass++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      const later = new Date(Date.now() + (pass + 1) * 60 * 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
    }
  }

  /** The newest run ended without a turn. The task has its folder and its save as before, and nothing was made anew. */
  async function expectStopped(work: Awaited<ReturnType<typeof smallSaved>>, runs: number) {
    const run = (await t.runs()).at(-1)!;
    expect(await t.runs()).toHaveLength(runs);
    expect(run).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed", error: expect.stringMatching(/remote_workspace_snapshot_base_invalid$/) });
    expect(await authority()).toMatchObject({ snapshotId: work.small.id, dirty: false }); expect((await workspace()).id).toBe(work.workspaceId);
    expect(await saved()).toEqual(work.small);
    expect(await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, t.companyId))).toHaveLength(work.saves);
    expect(await t.turns()).toHaveLength(3);
    // The server says it as of every start that couldn't open its save, once, and keeps the same one case open.
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.body.includes("The saved version was kept."))).toHaveLength(1);
    expect(await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId))).toEqual([expect.objectContaining({ cause: "stranded_assigned_issue", status: "active" })]);
  }

  boxIt("stops by name and stays in its folder, also after a message and the server's own work, and the message waits", async () => {
    const work = await smallSaved(); await removeBox(); expect(t.boxes.size).toBe(0);
    await t.say(WORDS); await t.drain(); await expectStopped(work, 4);
    await serverWorks(3); await expectStopped(work, 4);
    // In this build the folder stays bound to the start that failed, as after every save that can't be opened. So the next message waits for it.
    await t.say("And July."); await t.drain(); await serverWorks(2);
    expect((await t.runs()).at(-1)!).toMatchObject({ status: "scheduled_retry" }); expect((await t.runs()).slice(4, -1).map(run => run.errorCode)).toEqual(Array((await t.runs()).length - 5).fill("workspace_busy"));
    expect((await workspace()).id).toBe(work.workspaceId); expect(await saved()).toEqual(work.small); expect(await t.turns()).toHaveLength(3);
    expect(await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, t.companyId))).toHaveLength(work.saves);
  }, 280_000);

  boxIt("loses nothing when a person presses Retry, which takes a new folder in this build, as after every save that can't be opened", async () => {
    const work = await smallSaved(); await removeBox(); await t.say(WORDS); await t.drain(); await expectStopped(work, 4);
    expect((await press()).status).toBe(202);
    // No agent begins in the empty folder: the conversation belongs to the old one, whose record and save stay as they were.
    expect((await t.runs()).at(-1)!).toMatchObject({ status: "failed", errorCode: "native_checkpoint_resume_refused" }); expect(await t.turns()).toHaveLength(3);
    expect((await workspace()).id).not.toBe(work.workspaceId);
    const [old] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, work.workspaceId));
    expect(old!.metadata!.remoteWorkspace).toMatchObject({ snapshotId: work.small.id, dirty: false });
    expect(await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, work.small.id))).toEqual([work.small]);
  }, 280_000);

  boxIt("keeps the old sandbox after such a stop, which has the only whole copy of the folder, also at the end of the task", async () => {
    const work = await smallSaved(), [old] = t.boxes.keys();
    // The provider can't wake it just now. The start takes a new sandbox, and there it needs the save.
    t.provider.resume = id => id === old ? "refused" : undefined;
    for (const box of t.boxes.values()) box.halt();
    await t.say(WORDS); await t.drain(); await expectStopped(work, 4);
    expect((await t.db.select().from(activityLog).where(eq(activityLog.action, "workspace.snapshot_missing"))).map(({ details }) => details))
      .toContainEqual(expect.objectContaining({ snapshotId: work.base.id, objectKey: work.base.objectKey, setAside: false }));
    await serverWorks(2); expect(t.boxes.has(old!)).toBe(true);
    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, t.issueId));
    await serverWorks(2); expect(t.boxes.has(old!)).toBe(true);
    const root = t.boxes.get(old!)!.outside((await workspace()).providerRef!);
    expect([(await stat(join(root, "large.bin"))).size, await readFile(join(root, "draft.txt"), "utf8")]).toEqual([2 * 1024 * 1024, "never committed\n"]);
  }, 280_000);

  boxIt("keeps it too when the cleanup goes by the lease's own record alone, as after a release that failed", async () => {
    const work = await smallSaved(), [old] = t.boxes.keys();
    t.provider.resume = id => id === old ? "refused" : undefined;
    for (const box of t.boxes.values()) box.halt();
    await t.say(WORDS); await t.drain(); await expectStopped(work, 4);
    await t.db.update(environmentLeases).set({ leasePolicy: "ephemeral" }).where(eq(environmentLeases.providerLeaseId, old!));
    await serverWorks(3); expect(t.boxes.has(old!)).toBe(true);
    const root = t.boxes.get(old!)!.outside((await workspace()).providerRef!);
    expect([(await stat(join(root, "large.bin"))).size, await readFile(join(root, "draft.txt"), "utf8")]).toEqual([2 * 1024 * 1024, "never committed\n"]);
  }, 280_000);

  boxIt("goes back to whole saves when the setting is turned off, from a small save that still opens", async () => {
    const work = await smallSaved(false); await removeBox(); vi.stubEnv(SETTING, "off");
    await t.say(WORDS); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await statuses()).at(-1)).toBe("succeeded");
    const root = await folder();
    expect([(await stat(join(root, "large.bin"))).size, await readFile(join(root, "draft.txt"), "utf8")]).toEqual([2 * 1024 * 1024, "never committed\n"]);
    // Nothing has changed in the folder, and it is saved whole all the same.
    expect(await saved()).toMatchObject({ format: WORKSPACE_ARCHIVE_FORMAT, baseSnapshotId: null, parentSnapshotId: work.small.id });
    expect(await t.heard(WORDS)).toBe(1);
  }, 280_000);
});

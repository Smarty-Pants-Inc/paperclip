// Fork: the dates by which a replaced sandbox is stopped, asked again or handed to its removal, and what the task's history says of
// them. A provider can send a date that the cleanup did not write: it must not stop the cleanup of any sandbox.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, companies, createDb, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { activityRoutes } from "../routes/activity.js";
import { releasableRetainedOrphanCondition } from "../services/environment-retained-orphan-settlement.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { expireAbandonedWorkspaceFileHolds, parkAbandonedWorkspaceFilesLease, releaseAbandonedWorkspaceFiles } from "../services/remote-workspace-abandoned-files-hold.js";
import { REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "../services/remote-workspace-epoch-abandonment.js";
import { cleanUpReplacedSandboxes, nextReplacedSandboxCleanupAt } from "../services/replaced-sandbox-cleanup.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// test-budget:allow-standalone-db: the cleanup scheduler sees every company's leases and needs an isolated clock.
describe("the date on a sandbox that was put away", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), now = new Date("2026-12-25T12:00:00.000Z"), DAY = 86_400_000, days = (count: number) => new Date(+now + count * DAY);
  const BEFORE_THE_TURN_ENDED = new Date(+days(-32) + 1_000), AFTER_THE_TURN = new Date(+days(-32) + 3_600_000);
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("replaced-dates-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: "REP" });
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  it("shows removal is scheduled, not another month of storage, when nobody came back", async () => {
    const agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID(), runId = randomUUID();
    const leaseId = randomUUID(), providerLeaseId = randomUUID(), ended = new Date(+now - 31 * 86_400_000).toISOString();
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "done" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "failed", runtimeMode: "native",
      nativeIssueId: issueId, finishedAt: new Date(ended), errorCode: "native_workspace_sync_out_retry_exhausted" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      name: "March", strategyType: "project_primary", metadata: { remoteWorkspaceAbandonedEpochs: [{ schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA,
        epoch: 1, runId, location: { providerLeaseId, leaseId }, abandonedAt: ended }] } });
    const [source] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, executionWorkspaceId: workspaceId,
      provider: "test", providerLeaseId, heartbeatRunId: runId, status: "released", leasePolicy: "reuse_by_environment",
      metadata: { replaceBeforeReuse: { schema: "paperclip.replace-before-reuse.v1", runId, predecessorRunId: runId, recordedAt: ended, refusedSave: true } } }).returning();
    expect(await parkAbandonedWorkspaceFilesLease(db, source!, ["released"])).toBe(true);
    expect(await expireAbandonedWorkspaceFileHolds(db, now)).toEqual({ expired: 1 });
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]?.status).toBe("pending_cleanup");
    const app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board" }; next(); });
    app.use("/api", activityRoutes(db));
    const history = await request(app).get(`/api/issues/${issueId}/activity`).expect(200);
    expect(history.body).toContainEqual(expect.objectContaining({ action: "workspace.abandoned_files_released",
      details: expect.objectContaining({ leasesHandedToCleanup: 1, summary: expect.stringContaining("scheduled for removal") }) }));
  });

  async function retired(until: string | null) {
    const [row] = await db.insert(environmentLeases).values({ companyId, provider: "test", providerLeaseId: randomUUID(),
      status: "retained", leasePolicy: "reuse_by_environment", metadata: { reusableSandboxKeptAfterReplacement: { disposition: "retire" },
        ...(until ? { sandboxPutAway: { until } } : {}) } }).returning();
    return row!.id;
  }
  const read = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
  const gone = (...ids: string[]) => Promise.all(ids.map(id => db.delete(environmentLeases).where(eq(environmentLeases.id, id))));
  const status = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!.status;
  it("still finds and hands off both due leases when the provider used a different date format", async () => {
    const odd = await retired("31/12/2026"), due = await retired(null);
    try {
      await expect.soft(nextReplacedSandboxCleanupAt(db, 100, +now)).resolves.toBe(+now);
      await cleanUpReplacedSandboxes(db, now);
      expect([await status(odd), await status(due)]).toEqual(["pending_cleanup", "pending_cleanup"]);
    } finally { await db.delete(environmentLeases).where(eq(environmentLeases.id, odd)); await db.delete(environmentLeases).where(eq(environmentLeases.id, due)); }
  });
  it("does not lose the next cleanup to an impossible date", async () => {
    const odd = await retired("2026-13-45T00:00:00.000Z");
    try {
      expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+now);
      await cleanUpReplacedSandboxes(db, now);
      expect(await status(odd)).toBe("pending_cleanup");
    } finally { await db.delete(environmentLeases).where(eq(environmentLeases.id, odd)); }
  });
  it("keeps a valid future date and honors it to the millisecond", async () => {
    const past = await retired(new Date(+now - 1).toISOString()), future = await retired(new Date(+now + 1).toISOString());
    await cleanUpReplacedSandboxes(db, now);
    expect([await status(past), await status(future)]).toEqual(["pending_cleanup", "retained"]);
    expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+now + 1);
    await cleanUpReplacedSandboxes(db, new Date(+now + 1));
    expect(await status(future)).toBe("pending_cleanup");
  });

  it("takes a retired sandbox with a foreign date and one that was only put away in the same pass", async () => {
    const foreign = await retired("2027-01-24 12:00:00+00"), putAway = await retired(now.toISOString()), waits = await retired(days(1).toISOString());
    try {
      expect.soft(await nextReplacedSandboxCleanupAt(db, 100, +now).catch(String)).toBe(+now);
      await cleanUpReplacedSandboxes(db, now);
      expect([await status(foreign), await status(putAway), await status(waits)]).toEqual(["pending_cleanup", "pending_cleanup", "retained"]);
      expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+days(1));
    } finally { await gone(foreign, putAway, waits); }
  });

  /** A task whose turn ended without its files coming out of the sandbox: the hold on them is as old as it may get. */
  async function refused(input: { replaced?: boolean; parked?: boolean; status?: "released" | "retained"; lost?: boolean; savedAt?: Date } = {}) {
    const agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID(), runId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const started = days(-32), turnEnded = new Date(+started + 60_000), ended = days(-31), session = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check April", status: "in_progress" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "failed", runtimeMode: "native", processPid: 1,
      nativeIssueId: issueId, nativeSessionId: session, startedAt: started, finishedAt: ended, errorCode: "native_workspace_sync_out_retry_exhausted" });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.completed", createdAt: turnEnded });
    const receipt = (epoch: number) => ({ schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA, epoch, runId, location: { providerLeaseId, leaseId }, abandonedAt: ended.toISOString() });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace", name: "April",
      strategyType: "project_primary", metadata: { remoteWorkspaceAbandonedEpochs: [receipt(1)] } });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, executionWorkspaceId: workspaceId, provider: "test", providerLeaseId,
      heartbeatRunId: runId, status: input.status ?? "released", cleanupStatus: "success", leasePolicy: "reuse_by_environment", metadata: {
        pluginId: "test", warmSandboxIdleTimeoutMs: 1_800_000,
        replaceBeforeReuse: { schema: "paperclip.replace-before-reuse.v1", runId, predecessorRunId: runId, recordedAt: ended.toISOString(), refusedSave: true },
        ...(input.lost ? { remoteExecutionTermination: { state: "destroyed" } } : {}),
        ...(input.replaced ? { reusableSandboxKeptAfterReplacement: { runId: randomUUID(), replacementLeaseId: randomUUID(), recordedAt: ended.toISOString() } } : {}),
        nativeHarnessBackup: { schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId: session, runnerInstanceId: "runner",
          sessionScopeSha256: "a".repeat(64), sourceProviderLeaseId: providerLeaseId, authorizedProviderLeaseId: providerLeaseId,
          manifestSha256: `sha256:${"b".repeat(64)}`, completedAt: (input.savedAt ?? ended).toISOString() } } });
    if (input.parked) expect(await parkAbandonedWorkspaceFilesLease(db, await read(leaseId), [input.status ?? "released"])).toBe(true);
    const end = (reason: "retention_expired" | "discarded" | "recovered", epoch = 1) => releaseAbandonedWorkspaceFiles(db, { companyId, workspaceId, epoch, reason,
      actorType: reason === "retention_expired" ? "system" : "user", actorId: "test", now });
    const said = async () => (await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "workspace.abandoned_files_released"))))
      .map(row => row.details as { summary: string });
    const holdAlso = async () => { await db.update(executionWorkspaces).set({ metadata: { remoteWorkspaceAbandonedEpochs: [receipt(1), receipt(2)] } })
      .where(eq(executionWorkspaces.id, workspaceId)); };
    return { leaseId, end, said, holdAlso };
  }

  it.each(["retention_expired", "discarded", "recovered"] as const)("keeps the replaced sandbox of a refused save for the time that the history names (hold ended: %s)", async reason => {
    const box = await refused({ replaced: true });
    try {
      await cleanUpReplacedSandboxes(db, days(400));
      expect(await status(box.leaseId), "never while its files are held").toBe("released");
      expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBeNull();
      await box.end(reason);
      expect(await box.said()).toEqual([expect.objectContaining({ summary: expect.stringMatching(/ The old sandbox should still be there until January 24, 2027\.$/) })]);
      expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+days(30));
      await cleanUpReplacedSandboxes(db, new Date(+days(30) - 1));
      expect(await status(box.leaseId)).toBe("released");
      await cleanUpReplacedSandboxes(db, days(30));
      expect(await read(box.leaseId)).toMatchObject({ status: "pending_cleanup", metadata: { reusableSandboxKeptAfterReplacement: { disposition: "retire" } } });
    } finally { await gone(box.leaseId); }
  });

  it("hands over a sandbox that was only put away when the time of its files is over, before its own date", async () => {
    const box = await refused({ replaced: true, status: "retained" });
    try {
      await box.end("retention_expired");
      await db.update(environmentLeases).set({ metadata: { ...(await read(box.leaseId)).metadata, sandboxPutAway: { until: days(40).toISOString() } } })
        .where(eq(environmentLeases.id, box.leaseId));
      expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+days(30));
      await cleanUpReplacedSandboxes(db, days(29));
      expect(await status(box.leaseId)).toBe("retained");
      await cleanUpReplacedSandboxes(db, days(30));
      expect(await read(box.leaseId)).toMatchObject({ status: "pending_cleanup", metadata: { reusableSandboxKeptAfterReplacement: { disposition: "retire" } } });
    } finally { await gone(box.leaseId); }
  });

  it("only stops a sandbox that still runs while its files are held", async () => {
    const box = await refused({ replaced: true, status: "retained", parked: true });
    try {
      expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+now);
      await cleanUpReplacedSandboxes(db, days(400));
      const lease = await read(box.leaseId);
      expect(lease).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: { warmSessionBackupOwed: true } } });
      expect(lease.metadata?.reusableSandboxKeptAfterReplacement).not.toHaveProperty("disposition");
    } finally { await gone(box.leaseId); }
  });

  it("waits for a second hold on the same sandbox also when the date is over", async () => {
    const box = await refused({ replaced: true });
    try {
      await box.holdAlso();
      await box.end("retention_expired");
      await cleanUpReplacedSandboxes(db, days(61));
      expect(await status(box.leaseId)).toBe("released");
    } finally { await gone(box.leaseId); }
  });

  it.each([
    ["the provider no longer has the sandbox", { replaced: true, lost: true }, "retention_expired", /period has ended\.$/],
    ["the files came out and the task goes on in the same sandbox", {}, "recovered", /recovered files\.$/],
    ["nobody came back: a closed task takes its sandbox with it", {}, "retention_expired", / until January 24, 2027, unless the task or its workspace is closed first\.$/],
    // The cleanup goes by the end of the run, which comes after its last try to get the files out.
    ["the last save is older than the end of the run", { replaced: true, savedAt: AFTER_THE_TURN }, "retention_expired", / The old sandbox is kept, stopped\.$/],
    ["the last save is older than the end of the run, and nobody came back", { savedAt: AFTER_THE_TURN }, "discarded", / The old sandbox is kept, stopped, unless the task or its workspace is closed first\.$/],
    ["the last turn is in no save", { savedAt: BEFORE_THE_TURN_ENDED }, "retention_expired", / The old sandbox is kept, stopped\.$/],
  ] as const)("names a date only when one was written and as far as it holds: %s", async (_name, input, reason, words) => {
    const box = await refused(input);
    try {
      await box.end(reason);
      const [line] = await box.said();
      expect(line!.summary).toMatch(words);
      expect(Boolean((((await read(box.leaseId)).metadata?.abandonedWorkspaceFilesRelease ?? {}) as { until?: string }).until)).toBe(line!.summary.includes("until"));
      await cleanUpReplacedSandboxes(db, days(29));
      expect(await status(box.leaseId)).toBe("released");
      if (line!.summary.includes("is kept")) {
        expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBeNull();
        await cleanUpReplacedSandboxes(db, days(400));
        expect(await status(box.leaseId)).toBe("released");
      }
    } finally { await gone(box.leaseId); }
  });

  it("leaves the sandbox of a task that moved to another workspace until the day it named, or for good", async () => {
    const box = await refused({}), lease = await read(box.leaseId);
    const [other] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: lease.issueId, mode: "isolated_workspace", name: "Again", strategyType: "project_primary" }).returning();
    await db.update(issues).set({ executionWorkspaceId: other!.id }).where(eq(issues.id, lease.issueId!));
    const listed = async (release: Record<string, unknown>) => {
      await db.update(environmentLeases).set({ metadata: { ...lease.metadata, remoteExecutionTermination: { state: "stopped", leaseId: lease.id, runId: lease.heartbeatRunId },
        abandonedWorkspaceFilesRelease: { runId: lease.heartbeatRunId, ...release } } }).where(eq(environmentLeases.id, lease.id));
      return (await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.id, lease.id), releasableRetainedOrphanCondition()))).length;
    };
    try {
      await box.end("retention_expired");
      // This list goes by the clock of the database.
      expect(await listed({ until: new Date(Date.now() + DAY).toISOString() })).toBe(0);
      expect(await listed({ stays: true })).toBe(0);
      expect(await listed({ until: new Date(Date.now() - DAY).toISOString() })).toBe(1);
      expect(await listed({ until: "31/12/2099" })).toBe(1);
    } finally { await gone(box.leaseId); }
  });

  it("only stops the sandbox when the last turn is in no save, and says so when the hold ends", async () => {
    const box = await refused({ parked: true, savedAt: BEFORE_THE_TURN_ENDED });
    try {
      await box.end("retention_expired");
      expect.soft((await box.said())[0]!.summary).toMatch(/ The old sandbox is kept, stopped\.$/);
      const lease = { ...await read(box.leaseId) }, claimed = { ...lease.metadata, pendingCleanupInFlight: true, pendingCleanupAttemptId: "claim" };
      await db.update(environmentLeases).set({ metadata: claimed }).where(eq(environmentLeases.id, box.leaseId));
      const runtime = environmentRuntimeService(db), snapshot = { ...lease, metadata: claimed } as never;
      await runtime.destroyRunLease({ environment: { id: randomUUID(), driver: "sandbox", config: {} } as never, lease: snapshot, ownedCleanupAttemptId: "claim" }).catch(() => null);
      expect((await read(box.leaseId)).metadata?.sandboxStopAndRetain).toMatchObject({ warmSessionBackupOwed: true });
    } finally { await gone(box.leaseId); }
  });

  it("asks for the only copy before the teardown that reads nothing but the lease", async () => {
    const box = await refused({ parked: true, savedAt: BEFORE_THE_TURN_ENDED });
    try {
      await box.end("retention_expired");
      const lease = await read(box.leaseId), claimed = { ...lease.metadata, pendingCleanupInFlight: true, pendingCleanupAttemptId: "claim" };
      await db.update(environmentLeases).set({ metadata: claimed }).where(eq(environmentLeases.id, box.leaseId));
      await expect.soft(environmentRuntimeService(db).retryPendingSandboxTeardown({ environment: null, lease: { ...lease, metadata: claimed } as never }))
        .rejects.toThrow("it is stopped, not destroyed");
      expect((await read(box.leaseId)).metadata?.sandboxStopAndRetain).toMatchObject({ warmSessionBackupOwed: true });
    } finally { await gone(box.leaseId); }
  });
});

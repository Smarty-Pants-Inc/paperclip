// Fork: a person writes after a Stop, while the stopped run's files are still being saved. The message is tried, refused, and answered by
// itself once they are saved. Only a message that is refused after that needs the person's Retry, and only then are they told so.
// Real PostgreSQL and the production queue. Run admission is closed, so an admitted run stays queued and is read from its row.
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a message written after a Stop, while the stopped run's files are being saved", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("message-after-stop-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A task whose run a person stopped: its sandbox is down, its files are being saved, and the person's next message waits for that. */
  async function stoppedTask() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const runId = randomUUID(), leaseId = randomUUID(), wordsId = randomUUID(), actionId = randomUUID(), savedId = randomUUID();
    const startedAt = new Date(Date.now() - 10 * 60_000), stoppedAt = new Date(startedAt.getTime() + 60_000), saidAt = new Date(stoppedAt.getTime() + 5_000);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: startedAt, updatedAt: startedAt });
    await db.insert(companies).values({ id: companyId, name: "Stopped", issuePrefix: `S${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", role: "engineer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" }, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "cancelled", errorCode: "cancelled", error: "Cancelled by a board operator",
      runtimeMode: "native", runtimeModeResolvedAt: startedAt, nativeIssueId: issueId, responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId },
      createdAt: startedAt, startedAt, finishedAt: stoppedAt, resultJson: {
        cancellation: { reason: "Cancelled by a board operator", source: "operator", expected: true, initiator: { type: "user", id: userId }, recordedAt: stoppedAt.toISOString() },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run", effects: ["release_run_resources"],
          reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: false, recordedAt: stoppedAt.toISOString(), acknowledgedAt: stoppedAt.toISOString() },
        workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        startupPreparationSettledAt: stoppedAt.toISOString() } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, environmentId: environment!.id,
      provider: "sandbox-test", providerLeaseId: `lease-${runId}`, leasePolicy: "reuse_by_environment", status: "released", cleanupStatus: "success",
      releasedAt: stoppedAt, metadata: {} }).returning();
    await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination:
      remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, leaseId));
    const saving = { runId, originalFailureCode: "cancelled", workspaceRestoreFailure: "restore_failed", continuationDelivery: "invalidated",
      workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
      automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown", recordedAt: stoppedAt.toISOString() },
      systemRecoveryActiveAt: Date.now(),
      systemRecovery: { ...createSystemRecovery(runId), state: "running", attemptId: randomUUID(), attempts: 1, revision: 1, capturePolicyVersion: 3 } };
    const saved = { ...saving, systemRecovery: { ...createSystemRecovery(runId), phase: "reconcile_effects", state: "complete", attemptId: randomUUID(),
      attempts: 1, revision: 4, capturePolicyVersion: 3, preservationOperationIds: [savedId] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } };
    // The fixture is a state the production reader accepts, not one it ignores.
    expect([readSystemRecovery(saving)?.state, readSystemRecovery(saved)?.state]).toEqual(["running", "complete"]);
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked", ownerType: "system",
      resolvedAt: stoppedAt, createdAt: stoppedAt, updatedAt: stoppedAt, attemptCount: 1, nextAction: "Recovering saved work…", evidence: saving });
    await db.insert(issueComments).values({ id: wordsId, companyId, issueId, authorType: "user", authorUserId: userId, body: "Check April too.", createdAt: saidAt });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: saidAt, payload: { issueId, commentId: wordsId,
        _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: wordsId, wakeCommentId: wordsId, wakeCommentIds: [wordsId] },
        executionWait: { reason: "execution_recovery", recoveryActionId: actionId, message: "Waiting." } } });
    /** The files are saved, as the recovery writes it. */
    const save = async () => {
      await db.insert(workspaceOperations).values([
        { id: savedId, companyId, issueId, heartbeatRunId: runId, phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(),
          metadata: { recoveryActionId: actionId, leaseId, storage: "remote_workspace", generation: 1 } },
        { companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize", status: "succeeded", finishedAt: new Date(),
          metadata: { owningService: "workspace_recovery", preservationOperationIds: [savedId] } }]);
      await db.update(issueRecoveryActions).set({ evidence: saved }).where(eq(issueRecoveryActions.id, actionId));
    };
    const write = (evidence: Record<string, unknown>, createdAt = stoppedAt) => db.update(issueRecoveryActions).set({ evidence, createdAt }).where(eq(issueRecoveryActions.id, actionId));
    const pass = () => heartbeat.resumeDeferredExecutionReceipts({ companyId });
    /** The pass that comes a while later: a message is tried again only when its last try is some time ago. */
    const later = async () => {
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await pass();
    };
    const told = async () => (await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), sql`${issueComments.body} like 'Couldn''t answer your message%'`))).length;
    const next = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId))))
      .filter(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(wordsId)).map(run => run.status);
    /** What the person's open page reads of the waiting message. */
    const line = async () => {
      const server = express();
      server.use((req, _res, go) => { req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false, memberships: [{ companyId, membershipRole: "owner", status: "active" }] }; go(); });
      server.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
      server.use(errorHandler);
      const queue = (await request(server).get(`/api/issues/${issueId}/queued-comments`).expect(200)).body as { executionWait?: { message: string }; entries: { comment: { id: string } }[] };
      expect(queue.entries.map(entry => entry.comment.id)).toEqual([wordsId]);
      return queue.executionWait?.message;
    };
    return { companyId, agentId, issueId, runId, actionId, saving, saved, save, write, pass, later, told, next, line };
  }

  it("is not told to press Retry when the files are saved right after it was refused, and is answered at the next try", async () => {
    const task = await stoppedTask();
    await task.save();
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      systemRecovery: { ...task.saved.systemRecovery, state: "running", phase: "preserve_files", preservationOperationIds: [] } })}::jsonb` }).where(eq(issueRecoveryActions.id, task.actionId));
    expect((await getExecutionBlocker(db, task.companyId, task.issueId))?.recoveryActionId).toBe(task.actionId);
    // The moment between the two: the refusal is written down, and in the same instant the recovery completes.
    await db.execute(sql.raw(`create function files_are_saved() returns trigger language plpgsql as $$ begin
      update issue_recovery_actions set evidence = '${JSON.stringify(task.saved).replaceAll("'", "''")}'::jsonb where id = '${task.actionId}'; return null; end $$;
      create trigger files_are_saved after update of payload on agent_wakeup_requests for each row
      when (new.company_id = '${task.companyId}' and new.payload->'executionWait' is distinct from old.payload->'executionWait') execute function files_are_saved();`));
    await task.pass();
    await db.execute(sql.raw("drop trigger files_are_saved on agent_wakeup_requests; drop function files_are_saved();"));
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, task.actionId));
    expect(readSystemRecovery(action!.evidence)?.state, "the moment was met").toBe("complete");
    expect(await task.next()).toEqual([]);
    expect(await task.told()).toBe(0);
    await task.later();
    expect(await task.next()).toEqual(["queued"]);
    expect(await task.told()).toBe(0);
  }, 60_000);

  it.each(["its time is over", "nobody took it up", "it stood still at its first try"])("is told so, once, when nothing saves the files any more: %s", async how => {
    const task = await stoppedTask();
    await task.pass();
    for (let n = 0; n < 3; n++) await task.later();
    expect(await task.next()).toEqual([]);
    expect(await task.told(), "while the files are being saved").toBe(0);
    const { systemRecovery, ...saving } = task.saving, longAgo = new Date(Date.now() - 31 * 60_000);
    if (how === "its time is over") await task.write({ ...saving, systemRecoveryActiveAt: Date.now() - 6 * 60_000,
      systemRecovery: { ...systemRecovery, firstFailureAt: Date.now() - 600_000, deadlineAt: Date.now() - 1 } }, new Date(Date.now() - 12 * 60_000));
    else await task.write({ ...saving, systemRecoveryActiveAt: longAgo.getTime(), ...(how === "nobody took it up" ? {} : { systemRecovery }) }, longAgo);
    for (let n = 0; n < 3; n++) await task.pass();
    for (let n = 0; n < 2; n++) await task.later();
    expect(await task.next()).toEqual([]);
    expect(await task.told()).toBe(1);
  }, 60_000);

  it("is not told so while the stopped run's sandbox is still being put away, and is answered when that is done", async () => {
    const task = await stoppedTask();
    // The files are saved. Another server is stopping the sandbox: here nothing proves yet that its Runner ended.
    await db.insert(heartbeatRunEvents).values({ companyId: task.companyId, runId: task.runId, agentId: task.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, task.runId));
    await db.update(environmentLeases).set({ metadata: {} }).where(eq(environmentLeases.id, lease!.id));
    await task.save();
    for (let n = 0; n < 2; n++) await task.pass();
    for (let n = 0; n < 2; n++) await task.later();
    expect(await task.next()).toEqual([]);
    expect(await task.told()).toBe(0);
    await db.update(environmentLeases).set({ metadata: lease!.metadata }).where(eq(environmentLeases.id, lease!.id));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, task.runId));
    await task.later();
    expect(await task.next()).toEqual(["queued"]);
    expect(await task.told()).toBe(0);
  }, 60_000);

  it("is told so, once, when the files have been saved for a while and it is refused all the same", async () => {
    const task = await stoppedTask();
    // A Runner had been asked for, and nothing proves that it ended.
    await db.insert(heartbeatRunEvents).values({ companyId: task.companyId, runId: task.runId, agentId: task.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    await db.update(environmentLeases).set({ metadata: {} }).where(eq(environmentLeases.heartbeatRunId, task.runId));
    await task.save();
    await task.write({ ...task.saved, systemRecoveryActiveAt: Date.now() - 6 * 60_000 }, new Date(Date.now() - 7 * 60_000));
    await task.pass();
    for (let n = 0; n < 3; n++) await task.later();
    expect(await task.next()).toEqual([]);
    expect(await task.told()).toBe(1);
  }, 60_000);

  it("says on the page at once what it waits for, and tells its person once, when five minutes have gone by", async () => {
    const task = await stoppedTask();
    await task.pass();
    expect([await task.line(), await task.told()]).toEqual(["Paperclip is recovering saved work before continuing. Your message is saved.", 0]);
    // The files are saved. Nothing proves yet that the Runner in the sandbox ended.
    await db.insert(heartbeatRunEvents).values({ companyId: task.companyId, runId: task.runId, agentId: task.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    await db.update(environmentLeases).set({ metadata: {} }).where(eq(environmentLeases.heartbeatRunId, task.runId));
    await task.save();
    const waits = "Waiting for the previous environment to stop. Your message will start automatically.";
    for (const [seconds, told] of [[0, 0], [270, 0], [301, 1], [400, 1], [3600, 1]] as const) {
      await task.write({ ...(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, task.actionId)))[0]!.evidence, systemRecoveryActiveAt: Date.now() - seconds * 1000 });
      await task.later();
      expect([seconds, await task.line(), await task.told()]).toEqual([seconds, waits, told]);
    }
    expect(await task.next()).toEqual([]);
  }, 60_000);
});

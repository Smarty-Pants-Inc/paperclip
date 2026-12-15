import { randomUUID } from "node:crypto";
import { and, asc, eq, like, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issueRecoveryActions, issues,
  subscribeDatabaseWork,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { readBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { PAUSE_SAVED_RECOVERY_WAIT_MESSAGE } from "../services/deferred-execution-wait.js";

// Real PostgreSQL, the production heartbeat queue and the production wake-queue
// adapter. Run admission is closed so an admitted run stays queued and is read
// from its row.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a message a Pause handed back from a live turn, refused once at Resume", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pause-returned-hold-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A chat whose live turn a manual Pause interrupted: Pi handed back a message
   * that had been steered into the turn, and the run finished. */
  async function seedPausedTurn() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const runId = randomUUID(), steeredId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paused turn", issuePrefix: `Q${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "paused",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId });
    const startedAt = new Date(Date.now() - 10 * 60_000);
    await db.insert(issueComments).values({ id: steeredId, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Steered message", createdAt: new Date(startedAt.getTime() + 5_000) });
    const pausedAt = new Date(startedAt.getTime() + 8_000);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "cancelled", errorCode: "agent_paused",
      runtimeMode: "native", runtimeModeResolvedAt: startedAt, nativeIssueId: issueId, responsibleUserId: userId,
      contextSnapshot: { issueId, conversationSessionGeneration: 0 }, createdAt: startedAt, startedAt,
      finishedAt: new Date(pausedAt.getTime() + 2_000),
      resultJson: { pauseTurnStop: { requestedAt: pausedAt.toISOString() } } });
    return { companyId, agentId, issueId, userId, runId, steeredId };
  }
  type Turn = Awaited<ReturnType<typeof seedPausedTurn>>;

  const pauseReturned = async (f: Turn) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), like(agentWakeupRequests.idempotencyKey, `pause-returned:${f.runId}:%`))))[0];
  const runsAfterPause = (f: Turn) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    sql`${heartbeatRuns.id} <> ${f.runId}`)).orderBy(asc(heartbeatRuns.createdAt));
  /** Worker passes 30 s apart: every saved receipt of the task ages by 120 s (their order
   * kept), so run-control's waits pass and the pause-lifted pass are both due. */
  const tick = async (f: Turn, _id: string) => {
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
  };

  /** The Pause path saves the handed-back message; an execution-reconciliation hold on the
   * paused run is in force when the person resumes, and refuses it once. */
  async function refuseAtResume(f: Turn) {
    await settleProviderReturnedStopInput(db, (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!, [f.steeredId]);
    const saved = await pauseReturned(f);
    expect(saved?.payload?.executionWait).toMatchObject({ reason: "agent.not_invokable", trigger: "pause_lifted", status: "paused",
      savedAtPauseStop: true });
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", fingerprint: `native:${f.runId}`,
      status: "active", ownerType: "system", attemptCount: 1, nextAction: "Reconciling the stopped run.",
      evidence: { runId: f.runId } }).returning();
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action!.id);
    const { reason: _reason, message: _message, ...marks } = saved!.payload!.executionWait as Record<string, unknown>;
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const refused = await pauseReturned(f);
    console.info("pause-returned after the refused Resume", JSON.stringify(refused?.payload?.executionWait));
    // Refused as older than the stop, it keeps every Pause mark (as a merge would).
    expect(refused?.payload?.executionWait).toEqual({ ...marks, reason: "message_predates_stop",
      message: PAUSE_SAVED_RECOVERY_WAIT_MESSAGE, recoveryActionId: action!.id });
    expect(await runsAfterPause(f)).toEqual([]);
    return { action: action!, refused: refused! };
  }
  const runsFor = async (f: Turn) => (await runsAfterPause(f))
    .filter(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.steeredId));

  it("sends the handed-back message once a recovery hold that refused it at Resume is resolved", async () => {
    const f = await seedPausedTurn();
    const { action, refused } = await refuseAtResume(f);
    // Reconciliation finds nothing to keep: the hold is resolved and no longer blocks.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "false_positive", resolvedAt: new Date() })
      .where(eq(issueRecoveryActions.id, action.id));
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    await tick(f, refused.id);
    await tick(f, refused.id);
    // What the person's chat shows for the message now.
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: null,
      actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null } });
    console.info("board queue after the hold resolved", JSON.stringify({ state: board.state, executionWait: board.executionWait,
      entries: board.entries.length }));
    const runs = await runsAfterPause(f);
    console.info("runs after the hold resolved", JSON.stringify(runs.map(run => ({ id: run.id, wakeCommentIds: run.contextSnapshot?.wakeCommentIds }))),
      "receipt", JSON.stringify({ status: (await pauseReturned(f))?.status, wait: (await pauseReturned(f))?.payload?.executionWait }));
    expect(await runsFor(f), "the handed-back message must get exactly one run once nothing holds it").toHaveLength(1);
  }, 60_000);

  it("keeps the handed-back message through a later Pause while the hold stands", async () => {
    const f = await seedPausedTurn();
    await refuseAtResume(f);
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    await heartbeat.agentInvocationStopBlocker([f.agentId], "Agent lifecycle stop requested", { preservePauseDeferred: true });
    expect(await pauseReturned(f)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { trigger: "pause_lifted", savedAtPauseStop: true } } });
  }, 60_000);

  it("waits, without a run or a new activity row per pass, while the hold never clears", async () => {
    const f = await seedPausedTurn();
    const { refused } = await refuseAtResume(f);
    const waits = async () => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.execution_waiting")))).map(row => (row.details as { reason?: string }).reason);
    const events: string[] = [];
    const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.deferredExecutionReceipts, event => { events.push(event); });
    await tick(f, refused.id);
    await tick(f, refused.id);
    const settled = await waits(), signalled = events.length;
    // The subscription hears this writer: the refusals so far signalled the worker.
    expect(signalled).toBeGreaterThan(0);
    for (let pass = 0; pass < 3; pass += 1) await tick(f, refused.id);
    stop();
    console.info("pause-returned signals", signalled, events.length);
    expect(events.length).toBe(signalled);
    expect(await runsAfterPause(f)).toEqual([]);
    expect((await pauseReturned(f))?.payload?.executionWait).toMatchObject({
      trigger: "pause_lifted", savedAtPauseStop: true, status: "paused" });
    console.info("pause-returned activity reasons after 5 passes", JSON.stringify(await waits()));
    expect(await waits()).toEqual(settled);
    expect(settled.length).toBeLessThanOrEqual(2);
  }, 60_000);
});

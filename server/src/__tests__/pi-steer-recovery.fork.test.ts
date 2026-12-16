// Ours (fork-only): what Pi did not hear when its turn was lost (a steer it acknowledged but never took in
// before a runner restore) is handed back at the run's end, and a reply does not settle a chat message Pi only
// acknowledged. Real PostgreSQL; one suite so no new embedded-Postgres file stays under the test budget.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatConversations, chatEndpoints, chatMessageLinks, companies, completionContracts, createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunResults, statusDecisionEffects, statusDecisions,
  toolApplications, toolConnections, workAssessments,
} from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { conversationOwedInputs } from "../services/conversation-owed-input.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { recordUnheardSteers } from "../services/native-runtime/unread-steered-messages.js";
import { steerAcknowledgedByEarlierRunCommentIds } from "../services/queued-comment-delivery.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { filterZombieCoalesceTarget } from "../services/heartbeat.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a Pi run's steers Pi did not hear", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pi-steer-recovery-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  const release = () => createWakeQueue(db, {
    resolveResponsibleUserId: async () => "person", getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
    resolveSessionBeforeForWakeup: async () => null,
    wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  }).releaseIssueExecution;
  const heard = (f: { companyId: string; agentId: string; runId: string; steerId: string }) => db.insert(heartbeatRunEvents).values({
    companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1, eventType: "item.started", stream: "system", level: "info",
    sourceEventId: f.runId, createdAt: new Date(Date.now() - 1_000),
    payload: { prpEvent: { eventType: "item.started", turnId: "turn-1", itemId: `turn-1:input:${f.steerId}`, sourceEventId: f.runId,
      payload: { kind: "userMessage", content: [] } } } } as never);

  /** A Pi run whose turn was lost on a runner restore; the server recorded B as unheard when the continuation began. */
  async function lostTurn(status: "succeeded" | "failed", unheard = true) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Lost turn", issuePrefix: `L${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    const [steer] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorUserId: userId, authorType: "user",
      body: "Also update the changelog", createdAt: new Date(Date.now() - 20_000), updatedAt: new Date(Date.now() - 20_000) }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issue!.id, issueId: issue!.id, runtimeMode: "native", scopeKind: "issue",
      status, responsibleUserId: userId, startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(),
      ...(status === "failed" ? { errorCode: "adapter_failed" } : {}),
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, contextSnapshot: { issueId: issue!.id },
      resultJson: { queuedSteeringAcknowledgements: { [steer!.id]: { status: "acknowledged", queueId: randomUUID(), turnId: "turn-1",
        acknowledgedAt: new Date(Date.now() - 15_000).toISOString(), afterEventSeq: 3 } }, ...(unheard ? { unheardSteersAtLoss: [steer!.id] } : {}) } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    return { companyId, agentId, issueId: issue!.id, runId, userId, steerId: steer!.id };
  }
  const wakes = (f: { companyId: string }) => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
  const others = async (f: { companyId: string; runId: string }) =>
    (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).filter(run => run.id !== f.runId);
  const handBack = (f: { companyId: string; runId: string }) => requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });

  it("hands an unheard steer back as an ordinary wake when the continuation succeeded, and the release starts the run that delivers it", async () => {
    const f = await lostTurn("succeeded");
    await handBack(f);
    const [wake] = await wakes(f);
    expect(wake).toMatchObject({ status: "deferred_issue_execution", idempotencyKey: `continuous-unanswered:${f.runId}` });
    expect(wake!.payload).not.toHaveProperty("preDispatchInputOnly");
    await release()({ companyId: f.companyId, runId: f.runId, now: new Date(), suppressImmediateRecovery: true });
    expect((await others(f)).map(run => run.contextSnapshot)).toEqual([expect.objectContaining({ wakeCommentIds: [f.steerId] })]);
  });

  it("hands it back as the passive receipt the retry's first turn claims when the run failed", async () => {
    const f = await lostTurn("failed");
    await handBack(f);
    const [wake] = await wakes(f);
    expect(wake).toMatchObject({ status: "deferred_issue_execution", idempotencyKey: `continuous-unanswered:${f.runId}` });
    expect(wake!.payload).toMatchObject({ preDispatchInputOnly: true });
    await handBack(f);
    expect(await wakes(f)).toHaveLength(1);
  });

  it.each([
    ["Pi heard it", async (f: Awaited<ReturnType<typeof lostTurn>>) => { await heard(f); }],
    ["the person took it back with Stop", async (f: Awaited<ReturnType<typeof lostTurn>>) => {
      await db.update(heartbeatRuns).set({ resultJson: { unheardSteersAtLoss: [f.steerId], personStop: { returned: [f.steerId] } } }).where(eq(heartbeatRuns.id, f.runId)); }],
    ["it is a question answer, not a comment (stock behaviour: not handed back)", async (f: Awaited<ReturnType<typeof lostTurn>>) => {
      await db.update(heartbeatRuns).set({ resultJson: { unheardSteersAtLoss: [randomUUID()] } }).where(eq(heartbeatRuns.id, f.runId)); }],
    ["another person wrote it", async (f: Awaited<ReturnType<typeof lostTurn>>) => {
      await db.update(issueComments).set({ authorUserId: "someone-else" }).where(eq(issueComments.id, f.steerId)); }],
    ["it came through a chat channel, whose inbound path owns its authority", async (f: Awaited<ReturnType<typeof lostTurn>>) => {
      const [application] = await db.insert(toolApplications).values({ companyId: f.companyId, name: "GitHub", type: "mcp_http" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId: f.companyId, applicationId: application!.id,
        uid: randomUUID(), name: "GitHub", transport: "rest_api" }).returning();
      const [endpoint] = await db.insert(chatEndpoints).values({ companyId: f.companyId, connectionId: connection!.id, provider: "github",
        publicId: randomUUID(), assignedAgentId: f.agentId, status: "active" }).returning();
      const [conversation] = await db.insert(chatConversations).values({ companyId: f.companyId, endpointId: endpoint!.id, issueId: f.issueId,
        externalConversationId: "org/repo", externalThreadId: "github:org/repo:1", externalLabel: "PR #1", state: "active" }).returning();
      await db.insert(chatMessageLinks).values({ companyId: f.companyId, endpointId: endpoint!.id, conversationId: conversation!.id,
        commentId: f.steerId, providerMessageId: "m1", direction: "inbound" }); }],
  ])("hands nothing back when %s", async (_why, arrange) => {
    const f = await lostTurn("succeeded");
    await arrange(f);
    await handBack(f);
    expect(await wakes(f)).toEqual([]);
  });

  it("records the unheard ids on the run result once each, keeping its other receipts", async () => {
    const f = await lostTurn("succeeded", false);
    const other = randomUUID();
    await recordUnheardSteers(db, { companyId: f.companyId, runId: f.runId }, [f.steerId]);
    await recordUnheardSteers(db, { companyId: f.companyId, runId: f.runId }, [other, f.steerId]);
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect((run!.result as { unheardSteersAtLoss: string[] }).unheardSteersAtLoss.sort()).toEqual([f.steerId, other].sort());
    expect(run!.result).toHaveProperty(["queuedSteeringAcknowledgements", f.steerId, "status"], "acknowledged");
  });

  it("flags a redelivered steer as possibly applied only when it was recorded unheard, and not for its own run", async () => {
    const f = await lostTurn("succeeded");
    const acknowledgedOnly = await lostTurn("succeeded", false);
    const scope = (g: typeof f, currentRunId: string) => ({ companyId: g.companyId, issueId: g.issueId, agentId: g.agentId, commentIds: [g.steerId], currentRunId });
    expect([...await steerAcknowledgedByEarlierRunCommentIds(db, scope(f, randomUUID()))]).toEqual([f.steerId]);
    expect([...await steerAcknowledgedByEarlierRunCommentIds(db, scope(f, f.runId))]).toEqual([]);
    expect([...await steerAcknowledgedByEarlierRunCommentIds(db, scope(acknowledgedOnly, randomUUID()))]).toEqual([]);
  });

  // A failed run's own failed-turn retry waits behind it (a status decision scheduled it). The drain promotes it at
  // the run's release only when it is the one saved wake; the passive receipt must not count as another.
  it.each([["without a receipt", 0], ["with the passive receipt saved before it", -1], ["with the passive receipt saved after it", 1]] as const)("the failed run's own retry is promoted at its release %s", async (_when, side) => {
    const f = await lostTurn("failed");
    const [contract] = await db.insert(completionContracts).values({ companyId: f.companyId, issueId: f.issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: 1, objective: "Task", criteria: [{ id: "objective", requirement: "Task" }] },
      canonicalSha256: randomUUID(), createdByActorType: "system", createdByActorId: "test" }).returning();
    await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, f.runId));
    const [result] = await db.insert(nativeRunResults).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      completionContractId: contract!.id, schemaStatus: "accepted", serverFingerprint: randomUUID(), canonicalSha256: randomUUID(), resultJson: {} }).returning();
    const [assessment] = await db.insert(workAssessments).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, contractId: contract!.id,
      resultId: result!.id, triggerKind: "native_result", triggerActorCompanyId: f.companyId, priorIssueStatus: "in_progress", priorStatusVersion: 0,
      policyVersion: "test", assessmentJson: {}, inputDigest: randomUUID() }).returning();
    const [decision] = await db.insert(statusDecisions).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, assessmentId: assessment!.id,
      decisionVersion: 1, policyVersion: "test", fromStatus: "in_progress", toStatus: "in_progress", reasonCode: "native_run_failed", decisionJson: {},
      decisionDigest: randomUUID(), applicationState: "applied", appliedAt: new Date() }).returning();
    const intentId = randomUUID();
    await db.insert(statusDecisionEffects).values({ companyId: f.companyId, issueId: f.issueId, decisionId: decision!.id, ordinal: 0,
      effectKind: "schedule_retry", targetType: "agent_wakeup_request", targetId: intentId, idempotencyKey: `effect:${decision!.id}:0`,
      payload: { cause: "native_run_failed" }, deliveryState: "delivered", deliveredAt: new Date() });
    await db.insert(agentWakeupRequests).values({ id: intentId, companyId: f.companyId, agentId: f.agentId, source: "automation",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "claimed", requestedByActorType: "system",
      requestedByActorId: "native-status-committer", idempotencyKey: `native-status:${decision!.id}:retry`,
      payload: { issueId: f.issueId, taskId: f.issueId, nativeDecisionId: decision!.id, retryCause: "native_run_failed" } });
    const retry = () => db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      requestedByActorId: `native-status-wake-dispatch:${intentId}`, idempotencyKey: `native-status:${decision!.id}:retry`,
      payload: { issueId: f.issueId, taskId: f.issueId, nativeDecisionId: decision!.id, retryCause: "native_run_failed",
        _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, source: "native_status_decision", wakeReason: "issue_status_changed" } } }).returning();
    const saved: Array<{ id: string }> = [];
    if (side >= 0) saved.push(...await retry());
    if (side !== 0) await handBack(f);
    if (side < 0) saved.push(...await retry());
    expect((await wakes(f)).filter(wake => wake.status === "deferred_issue_execution")).toHaveLength(side === 0 ? 1 : 2);
    await release()({ companyId: f.companyId, runId: f.runId, now: new Date(), suppressImmediateRecovery: true });
    expect((await others(f)).map(run => run.wakeupRequestId)).toEqual([saved[0]!.id]);
  });

  it("hands nothing back for a run that recorded no unheard steer (stock behaviour)", async () => {
    const f = await lostTurn("succeeded", false);
    await handBack(f);
    expect(await wakes(f)).toEqual([]);
  });

  async function steeredAndAnswered(provider: "pi_rpc" | "codex") {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Owed input", issuePrefix: `P${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat", adapterType: "paperclip_runner", status: "idle" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: "person", conversationState: "active", conversationSessionGeneration: 1 }).returning();
    const [first, steered] = await db.insert(issueComments).values([
      { companyId, issueId: issue!.id, authorUserId: "person", authorType: "user", body: "First message",
        createdAt: new Date("2026-08-22T15:00:00Z") },
      { companyId, issueId: issue!.id, authorUserId: "person", authorType: "user", body: "Also do this",
        createdAt: new Date("2026-08-22T15:02:00Z") },
    ]).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issue!.id, runtimeMode: "native",
      scopeKind: "issue", status: "succeeded", startedAt: new Date("2026-08-22T15:01:00Z"), finishedAt: new Date("2026-08-22T15:05:00Z"),
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: provider } } },
      contextSnapshot: { issueId: issue!.id, conversationSessionGeneration: 1, wakeCommentId: first!.id, wakeCommentIds: [first!.id] },
      resultJson: { queuedSteeringAcknowledgements: { [steered!.id]: { status: "acknowledged", queueId: randomUUID(), turnId: "turn-1",
        acknowledgedAt: "2026-08-22T15:02:30.000Z", afterEventSeq: 3 } } } });
    await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorAgentId: agentId, authorType: "agent",
      createdByRunId: runId, body: "Here is the answer", createdAt: new Date("2026-08-22T15:04:00Z") });
    return { companyId, agentId, runId, issueId: issue!.id, steeredId: steered!.id };
  }
  const owed = async (f: { companyId: string; issueId: string }) =>
    (await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId;

  it("keeps the message owed after a reply when Pi never entered it", async () => {
    const f = await steeredAndAnswered("pi_rpc");
    expect(await owed(f)).toBe(f.steeredId);
  });

  it("settles it once the run has Pi's userMessage entry for it", async () => {
    const f = await steeredAndAnswered("pi_rpc");
    const sourceEventId = randomUUID();
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1,
      eventType: "item.started", stream: "system", level: "info", sourceEventId,
      payload: { prpEvent: { eventType: "item.started", turnId: "turn-1", itemId: `turn-1:input:${f.steeredId}`, sourceEventId,
        payload: { kind: "userMessage", content: [] } } } } as any);
    expect(await owed(f)).toBeUndefined();
  });

  it("is unchanged for another provider: its acknowledged steer is settled by the reply", async () => {
    const f = await steeredAndAnswered("codex");
    expect(await owed(f)).toBeUndefined();
  });

});

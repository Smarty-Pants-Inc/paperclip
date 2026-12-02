import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, completionContracts, nativeRunResults, nativeRunFinalizations, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../__tests__/helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "./heartbeat/queue.js";
import { assignedWorkSweep } from "./recovery/assigned-work-sweep.js";
import { recoveryService } from "./recovery/service.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import { continueHeldExecutions, heldExecutionsAwaitingFreshContinuation, resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { hasUnchangedNativeInputRefusal } from "./native-input-refusal.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { requestTaskRetry } from "./task-retry.js";

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
const size = "native_turn_prompt_exceeds_command_bound";
const binding = "native_continuation_requires_reconciliation";
const at = (n: number) => new Date(Date.now() - 600_000 + n * 1_000);
beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("size-d4-rows-"); db = createDb(database.connectionString); }, 120_000);
afterEach(async () => { resetBacklogContinuationPacingForTests(db); await db.execute(sql`truncate issues, heartbeat_runs, issue_recovery_actions, agent_wakeup_requests cascade`); });
afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });
const row = (name: string, value: unknown) => console.info(JSON.stringify({ row: name, value }));

async function fixture(refused = true) {
  const user = randomUUID();
  await db.insert(authUsers).values({ id: user, name: "Owner", email: `${user}@example.test`, createdAt: at(0), updatedAt: at(0) });
  const [company] = await db.insert(companies).values({ name: "D3 callers", issuePrefix: `D${user.replaceAll("-", "").slice(0, 10)}` }).returning();
  await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
  const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Worker", status: "idle", lifecycleState: "ready", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } }).returning();
  const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Read request", description: "Unchanged", status: "in_progress", assigneeAgentId: agent.id, responsibleUserId: user }).returning();
  const scope = { companyId: company.id, issueId: issue.id };
  const [stop] = await db.insert(heartbeatRuns).values({ ...scope, agentId: agent.id, runtimeMode: "legacy", status: "failed", errorCode: refused ? size : "process_lost", createdAt: at(1), startedAt: at(2), finishedAt: at(3), contextSnapshot: { issueId: issue.id }, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
  const deps = createHeartbeatQueueTestDependencies(db); deps.getAgent.mockResolvedValue(agent); deps.instanceSettings.getExperimental.mockResolvedValue({} as never);
  const queue = createHeartbeatQueue(db, deps);
  const hold = () => hasUnchangedNativeInputRefusal(db, scope);
  async function comment(n: number, author: "user" | "agent" = "user") {
    return (await db.insert(issueComments).values({ ...scope, authorUserId: author === "user" ? user : null, authorAgentId: author === "agent" ? agent.id : null, authorType: author, body: "Try once", createdAt: at(n), updatedAt: at(n) }).returning())[0];
  }
  const wakeComment = (id: string, source: "on_demand" | "automation" = "on_demand") => queue.enqueueWakeup(agent.id, { source, reason: "issue_commented", requestedByActorType: "user", requestedByActorId: user, payload: { issueId: issue.id, commentId: id }, contextSnapshot: { issueId: issue.id, wakeReason: "issue_commented", wakeCommentId: id } });
  async function fail(runId?: string) {
    if (runId) return (await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", errorCode: binding, error: "native_controller_recovery_missing_evidence:retained_sandbox_binding", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId)).returning())[0];
    return (await db.insert(heartbeatRuns).values({ ...scope, nativeIssueId: issue.id, agentId: agent.id, runtimeMode: "native", status: "failed", errorCode: binding, error: "native_controller_recovery_missing_evidence:retained_sandbox_binding", createdAt: at(10), startedAt: at(11), finishedAt: at(12), contextSnapshot: { issueId: issue.id } }).returning())[0];
  }
  async function startup() {
    let passed = false; const marker = new Error("after real startup hold");
    const recovery = recoveryService(db, { enqueueWakeup: async () => { throw new Error("unexpected enqueue"); }, afterStrandedLatestRunRead: async () => { passed = true; throw marker; } });
    try { await recovery.reconcileStrandedAssignedIssues({ ...scope, skipExternalConversationSettlement: true, skipRelatedRecovery: true }); }
    catch (e) { if (e !== marker) throw e; }
    return passed;
  }
  const sweep = assignedWorkSweep(db, { enqueueWakeup: async () => { throw new Error("facts must not enqueue"); } });
  async function action(runId: string, kind: "delivery" | "held") {
    const [a] = await db.insert(issueRecoveryActions).values({ companyId: company.id, sourceIssueId: issue.id, kind: "active_run_watchdog", cause: binding, fingerprint: randomUUID(), status: "resolved", outcome: kind === "delivery" ? "restored" : "blocked", resolvedAt: at(15), ownerType: "system", returnOwnerAgentId: agent.id, nextAction: "Continue", evidence: kind === "delivery" ? { runId, continuationDelivery: "pending", executionReconciliation: { runId, providerStopped: true, actionOutcome: "mixed", outcomeEvidence: "Stopped" } } : { runId, automaticRecovery: { replay: "blocked" } } }).returning();
    return a;
  }
  async function delivery(runId: string) {
    const a = await action(runId, "delivery"); let calls = 0;
    // Wake port is observed, not the unit under test. Delivery's SQL, locks and gates are real.
    await deliverReconciledExecutions(db, async () => { calls++; return null; });
    const current = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, a.id)))[0];
    return { calls, evidence: current.evidence };
  }
  async function held(runId: string) {
    const a = await action(runId, "held");
    // A real pending person's receipt after this interruption makes this exact run eligible.
    // It is NOT permission for a different automatic starter to evade the size stop.
    await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: user, status: "deferred_issue_execution", requestedAt: new Date(Date.now() + 100), payload: { issueId: issue.id } });
    resetBacklogContinuationPacingForTests(db);
    const candidates = await heldExecutionsAwaitingFreshContinuation(db, new Date(), 100);
    expect(candidates.some(c => c.id === a.id)).toBe(true);
    const result = await continueHeldExecutions(db, new Date(), 100);
    const current = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, a.id)))[0];
    return { result, evidence: current.evidence };
  }
  async function accepted(runId: string, mode = "task", when = new Date()) {
    const sessionId = randomUUID(), sourceId = randomUUID();
    await db.update(heartbeatRuns).set({ nativeSessionId: sessionId, runnerInstanceId: sourceId }).where(eq(heartbeatRuns.id, runId));
    const text = JSON.stringify({ schema: "paperclip.native-model-envelope.v3", task: { title: issue.title, prompt: mode === "disposition" ? "Paperclip semantic-result recovery for a prior completed provider turn.\nDo not repeat implementation" : "Read this task" } });
    const base = { schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId: sourceId, runId, normalizedSessionId: sessionId, schemaVersion: 1, priority: 0, emittedAt: when.toISOString() };
    for (const [i, type] of ["turn.submitted", "turn.accepted"].entries()) {
      const event = { ...base, sourceEventId: `${sourceId}:${i + 1}`, sourceSeq: i + 1, eventType: type, ...(type === "turn.accepted" ? { turnId: "task-turn" } : {}), payload: type === "turn.submitted" ? { text } : { turnId: "task-turn" } };
      await appendHeartbeatRunEvent(db, { ...scope, runId, agentId: agent.id, eventType: type, stream: "system", level: "info", payload: { prpEvent: event }, nativeSource: { sourceInstanceId: sourceId, sourceEventId: event.sourceEventId, sourceSeq: i + 1, protocolSchemaVersion: 1, canonicalPayload: event } });
    }
  }
  const release = createReleaseIssueExecution({ issueLock: createPostgresWakeQueueAdapter(db, {
    resolveResponsibleUserId: async () => user, getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), resolveSessionBeforeForWakeup: async () => null,
  }), recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined } });
  async function save(id: string, n = 20) {
    return (await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: user, createdAt: at(n), requestedAt: at(n), payload: { issueId: issue.id, commentId: id, _paperclipWakeContext: { issueId: issue.id, wakeCommentId: id, wakeReason: "issue_commented" } } }).returning())[0];
  }
  async function promote(runId: string) {
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue.id));
    const result = await release({ companyId: company.id, runId, now: new Date(), suppressImmediateRecovery: true });
    row("promotion-receipts", await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, company.id)));
    return result;
  }
  async function retry() {
    return requestTaskRetry({ db, ...scope, actorId: user, idempotencyKey: randomUUID(), observedRunId: stop.id, actorSource: "local_implicit" });
  }
  return { retry, ...scope, user, company, agent, issue, stop, queue, hold, comment, wakeComment, fail, startup, delivery, held, accepted, save, promote, facts: async () => (await sweep.loadFacts(company.id, [issue])).get(issue.id)! };
}

// Historical rows have results but intentionally have NO native-source turn receipts.
async function answer(f: Awaited<ReturnType<typeof fixture>>, mode: "native" | "legacy", n = 30, phase = "committed") {
  const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, issueId: f.issueId,
    nativeIssueId: mode === "native" ? f.issueId : null, agentId: f.agent.id, runtimeMode: mode,
    status: "succeeded", createdAt: at(n), startedAt: at(n + 1), finishedAt: at(n + 2),
    contextSnapshot: { issueId: f.issueId }, resultJson: mode === "legacy" ? { summary: "The person's task was answered" } : null }).returning();
  if (mode === "native") {
    const [contract] = await db.insert(completionContracts).values({ companyId: f.companyId, issueId: f.issueId,
      revision: n + 1, schemaVersion: "paperclip.completion_contract.v1", policyVersion: "1", risk: "low",
      completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {}, canonicalSha256: randomUUID(),
      createdByActorType: "user", createdByActorId: f.user }).returning();
    await db.update(heartbeatRuns).set({ completionContractId: contract.id }).where(eq(heartbeatRuns.id, run.id));
    const [result] = await db.insert(nativeRunResults).values({ companyId: f.companyId, issueId: f.issueId, runId: run.id,
      completionContractId: contract.id, serverFingerprint: randomUUID(), schemaStatus: "accepted",
      resultJson: { schema: "paperclip.run_result.v1", summary: "The person's task was answered" }, canonicalSha256: randomUUID() }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: run.id,
      phase, resultId: result.id, createdAt: at(n + 2), updatedAt: at(n + 2) });
  }
  return run;
}
async function observeCallers(f: Awaited<ReturnType<typeof fixture>>, runId: string, expected: boolean) {
  const held = await f.hold(), facts = await f.facts(), startup = await f.startup(), delivery = await f.delivery(runId);
  row("historical-answer-callers", { held, inputChangeRequired: facts.inputChangeRequired, startup, deliveryCalls: delivery.calls });
  expect(held).toBe(expected); expect(facts.inputChangeRequired).toBe(expected); expect(startup).toBe(!expected);
  expect(delivery.calls > 0).toBe(!expected);
  const continuation = await f.held(runId); row("historical-answer-held-recovery", continuation);
  expect((continuation.evidence.freshContinuationCheck as Record<string, unknown>)?.reason === "retained_chat_session_cannot_resume").toBe(expected);
  const result = await f.queue.enqueueWakeup(f.agent.id, { source: "automation", reason: "issue_continuation_needed",
    requestedByActorType: "system", payload: { issueId: f.issueId } });
  const receipts = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
  const sizeHeld = receipts.some(w => w.payload?.nativeInputRefusalHold === true);
  row("historical-answer-queue-guard", { result: result?.id ?? null, sizeHeld, receipts: receipts.map(w => ({ reason: w.reason, status: w.status, payload: w.payload })) });
  // Admission still has independent recovery/ownership gates; only the SIZE stop is at issue here.
  expect(sizeHeld).toBe(expected); if (expected) expect(result).toBeNull();
}
for (const mode of ["native", "legacy"] as const) {
  it(`F-D1(a) ${mode}: refusal then TWO succeeded answers without D3 witness clears all five real callers`, async () => {
    const f = await fixture(); await answer(f, mode, 20); await answer(f, mode, 30);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, f.companyId))).toHaveLength(0);
    row("two-answered-no-witness", { held: await f.hold() });
    const next = await f.fail();
    await db.update(heartbeatRuns).set({ createdAt: at(40), startedAt: at(41), finishedAt: at(42) }).where(eq(heartbeatRuns.id, next.id));
    await observeCallers(f, next.id, false);
  }, 120_000);
  it(`F-D1(c) ${mode}: a succeeded answer BEFORE refusal never clears it`, async () => {
    const f = await fixture(); await answer(f, mode, -5); const next = await f.fail();
    await observeCallers(f, next.id, true);
  }, 120_000);
  it(`F-D1 ${mode}: a later size refusal restores the stop after a committed answer`, async () => {
    const f = await fixture(); await answer(f, mode, 20);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, issueId: f.issueId, agentId: f.agent.id,
      status: "failed", errorCode: size, createdAt: at(40), finishedAt: at(42), contextSnapshot: { issueId: f.issueId } });
    expect(await f.hold()).toBe(true);
  }, 120_000);
}
it("F-D1(b): ONLY failed/cancelled later runs, even with a result, keep stop", async () => {
  const f = await fixture(); const failed = await f.fail();
  await db.update(heartbeatRuns).set({ resultJson: { summary: "An uncommitted partial answer" } }).where(eq(heartbeatRuns.id, failed.id));
  await db.insert(heartbeatRuns).values({ companyId: f.companyId, issueId: f.issueId, agentId: f.agent.id,
    status: "cancelled", errorCode: "workspace_busy", createdAt: at(5), finishedAt: at(6),
    resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false } }, contextSnapshot: { issueId: f.issueId } });
  await observeCallers(f, failed.id, true);
}, 120_000);
it.each(["accepted", "terminal_failure"])("F-D1 native succeeded result not committed (phase=%s) does NOT clear", async phase => {
  const f = await fixture(); await answer(f, "native", 20, phase); expect(await f.hold()).toBe(true);
}, 120_000);
it("F-D1 legacy succeeded WITHOUT result does NOT clear", async () => {
  const f = await fixture(); const run = await answer(f, "legacy");
  await db.update(heartbeatRuns).set({ resultJson: null }).where(eq(heartbeatRuns.id, run.id)); expect(await f.hold()).toBe(true);
}, 120_000);
it.each(["native", "legacy"] as const)("F-D1 %s committed success cannot clear a different task's stop", async mode => {
  const f = await fixture(), other = await fixture(); await answer(other, mode);
  expect(await f.hold()).toBe(true); expect(await other.hold()).toBe(false);
}, 120_000);

async function cancelWait(f: Awaited<ReturnType<typeof fixture>>, id: string, code = "workspace_busy", providerWorkStarted = false) {
  const kind = code === "workspace_busy" ? "workspace_wait" : code === "agent_directory_busy" ? "agent_directory_wait" : "ai_connection_wait";
  const [run] = await db.update(heartbeatRuns).set({ status: "cancelled", runtimeMode: "legacy", errorCode: code,
    startedAt: null, finishedAt: new Date(), resultJson: { executionRecovery: { kind, providerWorkStarted } } })
    .where(eq(heartbeatRuns.id, id)).returning();
  if (run.wakeupRequestId) await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, run.wakeupRequestId));
  await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
  return run;
}
async function retryWait(f: Awaited<ReturnType<typeof fixture>>, previous: typeof heartbeatRuns.$inferSelect) {
  // Same retryOfRunId + inherited wakeCommentId shape produced by heartbeat/retries.ts:788-795.
  return f.queue.enqueueWakeup(f.agent.id, { source: "automation", triggerDetail: "system", reason: "workspace_busy_retry",
    requestedByActorType: "system", payload: { issueId: f.issueId, retryOfRunId: previous.id },
    contextSnapshot: { ...previous.contextSnapshot, issueId: f.issueId, retryOfRunId: previous.id, wakeReason: "workspace_busy_retry" } });
}
for (const road of ["same-comment", "system-retry", "promotion"] as const) {
  for (const cancellations of [1, 2]) {
    it(`F-D2(a/b) ${road}: ${cancellations} pre-dispatch wait cancellations preserve ONE real work attempt`, async () => {
      const f = await fixture(), c = await f.comment(20); const first = await f.wakeComment(c.id); expect(first).not.toBeNull();
      let current = first!;
      for (let i = 0; i < cancellations; i++) {
        const cancelled = await cancelWait(f, current.id);
        if (road === "same-comment") current = (await f.wakeComment(c.id))!;
        else if (road === "system-retry") current = (await retryWait(f, cancelled))!;
        else {
          // Re-promote the SAME durable wake, not a new act or replacement receipt.
          const [receipt] = await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null })
            .where(eq(agentWakeupRequests.id, cancelled.wakeupRequestId!)).returning();
          const promoted = await f.promote(cancelled.id);
          row("wait-promotion", { receipt: receipt.id, originalReceipt: first!.wakeupRequestId, outcome: promoted.outcome });
          expect(receipt.id).toBe(first!.wakeupRequestId); expect(promoted.outcome.kind).toBe("promoted");
          const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
          current = runs.find(r => r.id !== f.stop.id && r.status === "queued")!;
        }
        row("wait-retry-admission", { road, i, cancelled: cancelled.id, retry: current?.id }); expect(current).toBeTruthy();
      }
      // Starting work consumes the one act even when it fails before acceptance, not a second authorization.
      await db.update(heartbeatRuns).set({ startedAt: new Date() }).where(eq(heartbeatRuns.id, current.id));
      await f.fail(current.id);
      expect(await f.wakeComment(c.id)).toBeNull(); expect(await retryWait(f, current)).toBeNull();
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
      row("one-work-attempt", runs.map(r => ({ id: r.id, status: r.status, errorCode: r.errorCode, started: r.startedAt !== null })));
      expect(runs.filter(r => r.id !== f.stop.id && r.startedAt !== null)).toHaveLength(1);
      expect(runs).toHaveLength(cancellations + 2); expect(await f.hold()).toBe(true);
    }, 120_000);
  }
}
it.each(["agent_directory_busy", "ai_connection_busy", "ai_connection_pool_exhausted", "provider_limit_wait"])("F-D2 other pre-dispatch wait %s also preserves the act", async code => {
  const f = await fixture(), c = await f.comment(20); const first = await f.wakeComment(c.id); expect(first).not.toBeNull();
  const cancelled = await cancelWait(f, first!.id, code); expect(await retryWait(f, cancelled)).not.toBeNull();
}, 120_000);
it("F-D2(c): STARTED work + non-size failure consumes the comment's attempt", async () => {
  const f = await fixture(), c = await f.comment(20); const first = await f.wakeComment(c.id); expect(first).not.toBeNull();
  await db.update(heartbeatRuns).set({ startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id)); await f.fail(first!.id);
  expect(await retryWait(f, first!)).toBeNull(); expect(await f.wakeComment(c.id)).toBeNull(); expect(await f.hold()).toBe(true);
}, 120_000);
it("F-D2 control: cancellation reporting providerWorkStarted=true does not preserve the act", async () => {
  const f = await fixture(), c = await f.comment(20); const first = await f.wakeComment(c.id); expect(first).not.toBeNull();
  const cancelled = await cancelWait(f, first!.id, "workspace_busy", true);
  expect(await retryWait(f, cancelled)).toBeNull(); expect(await f.wakeComment(c.id)).toBeNull();
}, 120_000);
it("F-D2 control: an unrelated system wake cannot borrow a cancelled person's unused act", async () => {
  const f = await fixture(), c = await f.comment(20); const first = await f.wakeComment(c.id); await cancelWait(f, first!.id);
  expect(await f.queue.enqueueWakeup(f.agent.id, { source: "automation", reason: "issue_recovery_action_restored",
    requestedByActorType: "system", payload: { issueId: f.issueId } })).toBeNull();
}, 120_000);
it("F-D2 control: a system retry cannot borrow a different task's cancelled admission", async () => {
  const f = await fixture(), other = await fixture(), c = await other.comment(20); const first = await other.wakeComment(c.id);
  const cancelled = await cancelWait(other, first!.id); expect(await retryWait(f, cancelled)).toBeNull();
}, 120_000);
it("F-D2 control: concurrent retries of a cancelled comment still make ONE admission", async () => {
  const f = await fixture(), c = await f.comment(20); const first = await f.wakeComment(c.id); const cancelled = await cancelWait(f, first!.id);
  const results = await Promise.all([retryWait(f, cancelled), retryWait(f, cancelled)]);
  row("concurrent-wait-retries", results.map(r => r?.id ?? null)); expect(results.filter(Boolean)).toHaveLength(1);
}, 120_000);

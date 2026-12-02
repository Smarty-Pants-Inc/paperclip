import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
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
beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("size-d3-callers-"); db = createDb(database.connectionString); }, 120_000);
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

for (const site of ["queue", "startup", "sweep", "execution-recovery", "held_recovery"] as const) {
  it(`reported sequence through REAL ${site}: person's pre-turn non-size failure keeps automatic stop`, async () => {
    const f = await fixture(); const c = await f.comment(20); const attempt = await f.wakeComment(c.id);
    expect(attempt).not.toBeNull(); const failed = await f.fail(attempt!.id);
    if (site === "queue") {
      const result = await f.queue.enqueueWakeup(f.agent.id, { source: "automation", reason: "issue_recovery_action_restored", requestedByActorType: "system", payload: { issueId: f.issueId } }); row(site, { stop: f.stop.id, failed: failed.id, result }); expect(result).toBeNull();
    } else if (site === "startup") { const passed = await f.startup(); row(site, { passed }); expect(passed).toBe(false); }
    else if (site === "sweep") { const facts = await f.facts(); row(site, { inputChangeRequired: facts.inputChangeRequired }); expect(facts.inputChangeRequired).toBe(true); }
    else if (site === "execution-recovery") { const result = await f.delivery(failed.id); row(site, result); expect(result.calls).toBe(0); }
    else { const result = await f.held(failed.id); row(site, result); expect(result.evidence.freshContinuationCheck).toMatchObject({ kind: "not_applicable", reason: "retained_chat_session_cannot_resume" }); expect(result.evidence.freshContinuation).toBeUndefined(); }
    expect(await f.hold()).toBe(true);
  }, 120_000);
}

it.each(["on_demand", "automation"] as const)("a pre-refusal person's comment promoted via %s is pending input, not authorization", async source => {
  const f = await fixture(); const c = await f.comment(0); const result = await f.wakeComment(c.id, source);
  row(`old-person-${source}`, { result, held: await f.hold() }); expect(result).toBeNull();
  expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")))).toHaveLength(1);
}, 120_000);

it("an agent comment falsely labeled as user is not the person's own wake", async () => {
  const f = await fixture(); const c = await f.comment(20, "agent"); expect(await f.wakeComment(c.id)).toBeNull();
}, 120_000);

for (const mode of ["healthy", "accepted", "control", "disposition", "replay"] as const) {
  it(`real callers after ${mode}: only accepted task work clears the stop`, async () => {
    const f = await fixture(mode !== "healthy"); const next = await f.fail();
    if (mode !== "healthy") {
      if (mode === "control") await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, contextCompactionRequestId: randomUUID() } }).where(eq(heartbeatRuns.id, next.id));
      await f.accepted(mode === "replay" ? f.stop.id : next.id, mode);
    }
    const expected = !["healthy", "accepted"].includes(mode);
    expect(await f.hold()).toBe(expected);
    expect((await f.facts()).inputChangeRequired).toBe(expected);
    expect(await f.startup()).toBe(!expected);
    const result = await f.delivery(next.id); row(`all-callers-${mode}`, { held: await f.hold(), result }); expect(result.calls > 0).toBe(!expected);
    const held = await f.held(next.id); row(`held-${mode}`, held);
    expect((held.evidence.freshContinuationCheck as Record<string, unknown>)?.reason === "retained_chat_session_cannot_resume").toBe(expected);
  }, 120_000);
}

it("a size refusal after an accepted task turn starts a new stop", async () => {
  const f = await fixture(); const next = await f.fail(); await f.accepted(next.id); expect(await f.hold()).toBe(false);
  await db.update(heartbeatRuns).set({ errorCode: size, finishedAt: new Date(Date.now() + 1_000) }).where(eq(heartbeatRuns.id, next.id));
  expect(await f.hold()).toBe(true);
}, 120_000);

for (const road of ["queue", "promotion"] as const) {
  it(`${road}: N messages after first refusal buy ONE attempt; after size refusal N-1 stay held`, async () => {
    const f = await fixture(); const comments = await Promise.all(Array.from({ length: 28 }, (_, i) => f.comment(20 + i)));
    let firstId: string;
    if (road === "queue") { const first = await f.wakeComment(comments[0].id); expect(first).not.toBeNull(); firstId = first!.id; }
    else {
      for (const c of comments) await f.save(c.id);
      const result = await f.promote(f.stop.id); row("first-promotion", result.outcome); expect(result.outcome.kind).toBe("promoted");
      firstId = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).find(r => r.id !== f.stop.id)!.id;
    }
    // The next oversized task is refused in LEGACY preparation, before any provider turn.
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: size, finishedAt: new Date(), resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, firstId));
    if (road === "queue") for (const c of comments.slice(1)) expect(await f.wakeComment(c.id)).toBeNull();
    else { const result = await f.promote(firstId); row("remaining-promotion", result.outcome); expect(result.outcome.kind).not.toBe("promoted"); }
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));
    row(`N-messages-${road}`, { runs: runs.map(r => ({ id: r.id, errorCode: r.errorCode })), held: await f.hold() });
    expect(runs).toHaveLength(2); expect(await f.hold()).toBe(true);
  }, 120_000);
}

it("promotion: old person's comment stays pending after the LEGACY size refusal", async () => {
  const f = await fixture(); const c = await f.comment(0); const wake = await f.save(c.id, 0);
  const result = await f.promote(f.stop.id); row("old-comment-promotion", result.outcome); expect(result.outcome.kind).not.toBe("promoted");
  expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)))[0].status).toBe("deferred_issue_execution");
}, 120_000);

it("the same new comment cannot buy another attempt after a non-size pre-turn failure", async () => {
  const f = await fixture(); const c = await f.comment(20); const next = await f.wakeComment(c.id); expect(next).not.toBeNull(); await f.fail(next!.id);
  expect(await f.wakeComment(c.id)).toBeNull();
}, 120_000);

it.each([false, true])("promotion control healthy/accepted (accepted=%s) admits normal work", async accepted => {
  const f = await fixture(accepted); const next = await f.fail(); if (accepted) await f.accepted(next.id);
  const c = await f.comment(0); await f.save(c.id, 0); const result = await f.promote(f.stop.id);
  row("promotion-control", { accepted, outcome: result.outcome }); expect(result.outcome.kind).toBe("promoted");
}, 120_000);

it("two concurrent new person comments buy one admission under the task lock", async () => {
  const f = await fixture(); const comments = await Promise.all([20, 21].map(n => f.comment(n)));
  const results = await Promise.all(comments.map(c => f.wakeComment(c.id)));
  row("concurrent-own-wakes", results.map(r => r?.id ?? null)); expect(results.filter(Boolean)).toHaveLength(1);
  expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(2);
}, 120_000);

it.each([false, true])("a real explicit Retry receipt created after latest refusal alone may promote (old=%s)", async old => {
  const f = await fixture(); const retry = await f.retry(); expect(retry.requestId).toBeTruthy();
  if (old) await db.update(agentWakeupRequests).set({ createdAt: at(0), requestedAt: at(0) }).where(eq(agentWakeupRequests.id, retry.requestId!));
  const result = await f.promote(f.stop.id); row("real-retry-promotion", { old, result: result.outcome });
  expect(result.outcome.kind === "promoted").toBe(!old);
}, 120_000);

it("a new person's message AFTER latest refusal can try once again", async () => {
  const f = await fixture(); const c = await f.comment(20); const first = await f.wakeComment(c.id); expect(first).not.toBeNull();
  await f.fail(first!.id); await db.update(heartbeatRuns).set({ errorCode: size, finishedAt: new Date(Date.now() - 1) }).where(eq(heartbeatRuns.id, first!.id));
  const [newComment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.user, authorType: "user", body: "A new remedy and attempt" }).returning();
  const next = await f.wakeComment(newComment.id); expect(next).not.toBeNull(); expect(await f.hold()).toBe(true);
}, 120_000);

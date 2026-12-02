import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, authUsers, companyMemberships, companies, createDb, heartbeatRuns, heartbeatRunEvents, issueComments, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../__tests__/helpers/heartbeat-queue.js";
import { createHeartbeatQueue } from "./heartbeat/queue.js";
import { assignedWorkSweep } from "./recovery/assigned-work-sweep.js";
import { recoveryService } from "./recovery/service.js";
import { hasUnchangedNativeInputRefusal, latestTaskRunIsNativeInputSizeRefusal } from "./native-input-refusal.js";
import { nativeInputRefusalEvidence } from "./native-input-refusal.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
const sizeCode = "native_turn_prompt_exceeds_command_bound";
const bindingCode = "native_continuation_requires_reconciliation";
const at = (n: number) => new Date(Date.now() - 600_000 + n * 1_000);
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("size-build-d2-");
  db = createDb(database.connectionString);
  console.info(JSON.stringify({ row: "PG", version: await db.$client`select version()`, fixture: "isolated local Postgres; no shared override" }));
}, 120_000);
afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

async function fixture(refused = true) {
  const user = randomUUID();
  await db.insert(authUsers).values({ id: user, name: "Input owner", email: `${user}@example.test`, createdAt: at(0), updatedAt: at(0) });
  const [company] = await db.insert(companies).values({ name: "D lifecycle", issuePrefix: `D${user.replaceAll("-", "").slice(0, 10).toUpperCase()}` }).returning();
  await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: user, status: "active", membershipRole: "operator" });
  const [agent] = await db.insert(agents).values({ companyId: company.id, name: "D worker", status: "idle", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } }).returning();
  const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Unchanged input", description: "Read this request", status: "in_progress", assigneeAgentId: agent.id, responsibleUserId: user, createdAt: at(0), updatedAt: at(0) }).returning();
  const scope = { companyId: company.id, issueId: issue.id };
  // Saved fingerprint/cause but no final-bound mark, no native input or finalization.
  // runtime_mode LEGACY explicitly models C6's preparation refusal.
  const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id, contextSnapshot: { issueId: issue.id }, status: "failed", runtimeMode: "legacy", errorCode: refused ? sizeCode : "process_lost", createdAt: at(1), startedAt: at(2), finishedAt: at(3) }).returning();
  if (refused) await db.update(heartbeatRuns).set({ resultJson: { nativeTurnPromptRefusalCause: { kind: "unread_messages" }, ...await nativeInputRefusalEvidence(db, run, new Error("legacy preparation refusal"), sizeCode) } }).where(eq(heartbeatRuns.id, run.id));
  const deps = createHeartbeatQueueTestDependencies(db);
  deps.getAgent.mockResolvedValue(agent);
  deps.instanceSettings.getExperimental.mockResolvedValue({} as never);
  const queue = createHeartbeatQueue(db, deps);
  const sweep = assignedWorkSweep(db, { enqueueWakeup: async () => { throw new Error("read-only facts must not enqueue"); } });
  const hold = () => hasUnchangedNativeInputRefusal(db, scope);
  const facts = async () => (await sweep.loadFacts(company.id, [issue])).get(issue.id)!;
  async function follower() {
    const [next] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id, nativeIssueId: issue.id, runtimeMode: "native", contextSnapshot: { issueId: issue.id }, status: "failed", errorCode: bindingCode, error: "native_controller_recovery_missing_evidence:retained_sandbox_binding", createdAt: at(10), startedAt: at(11), finishedAt: at(12) }).returning();
    return next;
  }
  // Real startup query + branch; throw at its existing hook only AFTER hold.
  // This safely shows the refusal guard let through without inventing a scheduler.
  async function startup() {
    let passedHold = false;
    const marker = new Error("probe: reached afterStrandedLatestRunRead");
    const recovery = recoveryService(db, { enqueueWakeup: async () => { throw new Error("unexpected enqueue"); }, afterStrandedLatestRunRead: async () => { passedHold = true; throw marker; } });
    let result: unknown;
    try { result = await recovery.reconcileStrandedAssignedIssues({ ...scope, skipExternalConversationSettlement: true, skipRelatedRecovery: true }); }
    catch (error) { if (error !== marker) throw error; }
    return { passedHold, result };
  }
  return { ...scope, user, company, agent, issue, run, queue, hold, facts, follower, startup };
}
function row(name: string, value: unknown) { console.info(JSON.stringify({ row: name, value })); }

it("C6 LEGACY preparation refusal is HELD by startup reconcile's real query", async () => {
  const f = await fixture();
  const actual = await f.startup(); row("C6-startup", { ...actual, hold: await f.hold(), runId: f.run.id });
  expect(await f.hold()).toBe(true);
  expect(actual.passedHold).toBe(false);
  expect(actual.result).toMatchObject({ skipped: 1, continuationRequeued: 0 });
}, 120_000);

it("C6 LEGACY preparation refusal is HELD by assigned-work sweep's real query", async () => {
  const f = await fixture();
  const actual = await f.facts(); row("C6-sweep", { inputChangeRequired: actual.inputChangeRequired, latestRun: actual.latestRun, hold: await f.hold() });
  expect(actual.inputChangeRequired).toBe(true);
  expect(await f.hold()).toBe(true);
}, 120_000);

it("LOOP: size refusal survives a retained_sandbox_binding follower in the real helper", async () => {
  const f = await fixture(); await f.follower();
  const held = await f.hold(); row("loop-helper", { held });
  expect(held).toBe(true);
}, 120_000);

it("LOOP: existing startup asker must still hold after a non-size follower", async () => {
  const f = await fixture(); await f.follower();
  const actual = await f.startup(); row("loop-startup", actual);
  expect(actual.passedHold).toBe(false);
}, 120_000);

it("LOOP: existing sweep asker must still hold after a non-size follower", async () => {
  const f = await fixture(); await f.follower();
  const actual = await f.facts(); row("loop-sweep", { inputChangeRequired: actual.inputChangeRequired, latestRun: actual.latestRun });
  expect(actual.inputChangeRequired).toBe(true);
}, 120_000);

it("a user's own new comment wake bypasses a TRUE hold, not clearing it for a racing restore", async () => {
  const f = await fixture();
  // Missing old evidence deliberately fails closed even when comment changes revision;
  // this isolates the real queue's own-wake bypass from the fingerprint release bug.
  await db.update(heartbeatRuns).set({ resultJson: {} }).where(eq(heartbeatRuns.id, f.run.id));
  const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.user, authorAgentId: null, authorType: "user", body: "Try once", createdAt: at(20), updatedAt: at(20) }).returning();
  expect(await f.hold()).toBe(true);
  const next = await f.queue.enqueueWakeup(f.agent.id, { source: "on_demand", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: f.user, payload: { issueId: f.issueId, commentId: comment.id }, contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented", wakeCommentId: comment.id } });
  row("user-own-wake", { held: await f.hold(), nextRunId: next?.id });
  expect(next).not.toBeNull();
  const restore = await f.queue.enqueueWakeup(f.agent.id, { source: "automation", reason: "issue_recovery_action_restored", requestedByActorType: "system", payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, wakeReason: "issue_recovery_action_restored" } });
  row("racing-restore", { held: await f.hold(), restore }); expect(restore).toBeNull();
  await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", errorCode: bindingCode, error: "native_controller_recovery_missing_evidence:retained_sandbox_binding", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next!.id));
  const held = await f.hold(); row("user-attempt-failed", { held }); expect(held).toBe(true);
}, 120_000);

it("a new agent comment does not release a saved fingerprint stop", async () => {
  const f = await fixture();
  await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorAgentId: f.agent.id, authorType: "agent", body: "Recovery update", createdAt: at(20), updatedAt: at(20) });
  const held = await f.hold(); row("agent-comment", { held }); expect(held).toBe(true);
}, 120_000);

it("a new user comment does not clear the stop for automatic starters", async () => {
  const f = await fixture();
  await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorUserId: f.user, authorType: "user", body: "Try once", createdAt: at(20), updatedAt: at(20) });
  const held = await f.hold(); row("user-comment-not-cutoff", { held }); expect(held).toBe(true);
}, 120_000);

it("recovery restore, timed wake, bounded retry, and status change do not clear the stop", async () => {
  const f = await fixture();
  for (const reason of ["issue_recovery_action_restored", "issue_monitor_due", "transient_failure_retry", "issue_status_changed"]) {
    const result = await f.queue.enqueueWakeup(f.agent.id, { source: "automation", reason, requestedByActorType: "system", payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, wakeReason: reason } });
    row(reason, { result, held: await f.hold() }); expect(result).toBeNull(); expect(await f.hold()).toBe(true);
  }
}, 120_000);

it("a size-refused authorized attempt starts a new stop", async () => {
  const f = await fixture(); const next = await f.follower();
  await db.update(heartbeatRuns).set({ errorCode: sizeCode, resultJson: {} }).where(eq(heartbeatRuns.id, next.id));
  row("refused-again", { held: await f.hold() }); expect(await f.hold()).toBe(true);
}, 120_000);

it("an accepted later task turn releases the old stop even before run completion", async () => {
  const f = await fixture();
  const [next] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agent.id, issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", contextSnapshot: { issueId: f.issueId }, status: "running", createdAt: at(10), startedAt: at(11) }).returning();
  // D2's invented purpose field is replaced by the actual durable producer pair.
  const sourceId = randomUUID(), sessionId = randomUUID();
  await db.update(heartbeatRuns).set({ runnerInstanceId: sourceId, nativeSessionId: sessionId }).where(eq(heartbeatRuns.id, next.id));
  for (const [i, eventType] of ["turn.submitted", "turn.accepted"].entries()) {
    const event = { schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId: sourceId,
      runId: next.id, normalizedSessionId: sessionId, sourceEventId: `${sourceId}:${i + 1}`, sourceSeq: i + 1,
      schemaVersion: 1, priority: 0, eventType, emittedAt: at(12).toISOString(),
      ...(i ? { turnId: "task-turn" } : {}), payload: i ? { turnId: "task-turn" } : {
        text: JSON.stringify({ schema: "paperclip.native-model-envelope.v3", task: { prompt: "Read this task" } }) } };
    await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agent.id, runId: next.id, eventType,
      payload: { prpEvent: event }, nativeSource: { sourceInstanceId: sourceId, sourceEventId: event.sourceEventId,
        sourceSeq: i + 1, protocolSchemaVersion: 1, canonicalPayload: event } });
  }
  const held = await f.hold(); row("accepted-task-turn", { held }); expect(held).toBe(false);
}, 120_000);

it("a healthy task without size refusal is not held anywhere", async () => {
  const f = await fixture(false);
  row("healthy", { held: await f.hold(), classifier: await latestTaskRunIsNativeInputSizeRefusal(db, f), sweep: (await f.facts()).inputChangeRequired, startup: await f.startup() });
  expect(await f.hold()).toBe(false);
  expect((await f.facts()).inputChangeRequired).toBe(false);
  expect((await f.startup()).passedHold).toBe(true);
}, 120_000);

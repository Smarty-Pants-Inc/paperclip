import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, issueThreadInteractions } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { isPreDispatchReviewWaitVerified } from "../services/pre-dispatch-review-wait.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// Fork. A run that the server plans for later holds its task. When it comes due and is refused instead, nothing of that task
// runs any more, so what waited behind it has to start now, not when somebody happens to look through all saved wakes.
// Real PostgreSQL, heartbeat service, delivery worker and process adapter.
(support.supported ? describe : describe.skip)("a wake saved behind a planned run that is refused when it comes due (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>;
  const errors: unknown[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("saved-wake-refused-retry-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: (error) => errors.push(error) });
    await heartbeat.registerDeferredReceiptWork(coordinator, () => true).ready;
  }, 60_000);
  afterEach(async () => { await heartbeat.drainActiveRunExecutions(); });
  afterAll(async () => { await coordinator?.stop(); await db?.$client.end({ timeout: 1 }); await database?.cleanup(); });

  async function task() {
    const companyId = randomUUID(), person = randomUUID(), issueId = randomUUID(), before = randomUUID(), planned = randomUUID(), plannedWake = randomUUID();
    await db.insert(authUsers).values({ id: person, name: "Ann", email: `${person}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Office", issuePrefix: `S${companyId.slice(0, 6)}`, defaultResponsibleUserId: person, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: "First", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('done')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agent!.id, responsibleUserId: person });
    // The turn before ended well, but left the task without an outcome.
    await db.insert(heartbeatRuns).values({ id: before, companyId, agentId: agent!.id, issueId, responsibleUserId: person, invocationSource: "assignment", status: "succeeded",
      startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 30_000), contextSnapshot: { issueId, taskId: issueId } });
    // The server planned a repair of the task's missing outcome. By the time it comes due the task has moved on, so it is refused.
    await db.insert(agentWakeupRequests).values({ id: plannedWake, companyId, agentId: agent!.id, source: "automation", triggerDetail: "system", reason: "issue_disposition_repair", payload: { issueId }, status: "queued" });
    await db.insert(heartbeatRuns).values({ id: planned, companyId, agentId: agent!.id, issueId, responsibleUserId: person, invocationSource: "automation", triggerDetail: "system", status: "scheduled_retry",
      scheduledRetryAt: new Date(Date.now() + 600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "issue_disposition_repair", wakeupRequestId: plannedWake, retryOfRunId: before,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_disposition_repair", dispositionRepairFingerprint: "of a state that is gone", dispositionRepairAttempt: 1, dispositionRepairMaxAttempts: 5 } });
    await db.update(agentWakeupRequests).set({ runId: planned }).where(eq(agentWakeupRequests.id, plannedWake));
    await db.update(issues).set({ executionRunId: planned, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    return { companyId, person, issueId, planned, agentId: agent!.id };
  }

  it("still holds the task when nobody can say how the run before the refused one ended", async () => {
    const t = await task();
    const neverStarted = async () => isPreDispatchReviewWaitVerified(db, (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.planned)))[0]!);
    await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, t.planned));
    await heartbeat.promoteDueScheduledRetries();
    expect(await neverStarted()).toBe(true);
    await db.update(heartbeatRuns).set({ retryOfRunId: null }).where(eq(heartbeatRuns.id, t.planned));
    expect(await neverStarted()).toBe(false);
  }, 60_000);

  it("starts the run for a person's answer as soon as the planned run is refused", async () => {
    const t = await task(), interactionId = randomUUID();
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", status: "answered", continuationPolicy: "wake_assignee",
      resolvedByUserId: t.person, resolvedAt: new Date(), payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", options: [{ id: "march", label: "March" }] }] },
      result: { version: 1, answers: [{ questionId: "month", optionIds: ["march"] }] } });
    const answer = { issueId: t.issueId, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered", sourceCommentId: null, sourceRunId: null, mutation: "interaction" };
    await heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: answer, idempotencyKey: `interaction:${interactionId}:answered`,
      contextSnapshot: { ...answer, taskId: t.issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" }, requestedByActorType: "user", requestedByActorId: t.person });
    const planned = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, t.planned)))[0]!;
    const saved = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `interaction:${interactionId}:answered`))).map((wake) => wake.status);
    expect([(await planned()).status, await saved()]).toEqual(["scheduled_retry", ["deferred_issue_execution"]]);
    await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, t.planned));
    expect((await heartbeat.promoteDueScheduledRetries()).runIds).toEqual([]);
    expect(await planned()).toMatchObject({ status: "cancelled", errorCode: "issue_disposition_repair_superseded", startedAt: null });
    // The small program leaves no outcome either, so the server may plan further turns: only the answer's own run counts here.
    await expect.poll(async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.agentId, t.agentId))))
      .filter((run) => run.contextSnapshot?.interactionId === interactionId && run.contextSnapshot?.wakeReason === "issue_commented").map((run) => run.status), { timeout: 20_000 }).toEqual(["succeeded"]);
    expect(errors).toEqual([]);
  }, 60_000);
});

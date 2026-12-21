import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("stalled native run Stop retries", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const userId = "local-board";
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("stalled-run-stop-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Person", email: "person@stall.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    // Observe every committed change, including any disappearance between the decision and a retry.
    await db.execute(sql`create table stop_changes (seq serial, run_id uuid, decision jsonb)`);
    await db.execute(sql`create function record_stop_change() returns trigger as $$ begin
      insert into stop_changes(run_id, decision) values(new.id, new.result_json->'stalledRunStop');
      return new; end $$ language plpgsql`);
    await db.execute(sql`create trigger record_stop_change after update on heartbeat_runs for each row
      when (old.result_json->'stalledRunStop' is distinct from new.result_json->'stalledRunStop')
      execute function record_stop_change()`);
  }, 120_000);
  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  // The tool has not returned. The provider acknowledged the steer but never read the message.
  async function stalledTurn() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const opening = randomUUID(), commentId = randomUUID(), wakeId = randomUUID();
    const progress = new Date(Date.now() - 31 * 60_000), ack = new Date(progress.getTime() + 60_000);
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: companyId.slice(0, 8), defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running",
      adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      createdByUserId: userId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" });
    const author = { companyId, issueId, authorType: "user" as const, authorUserId: userId };
    const requestedAt = new Date(ack.getTime() - 1000);
    await db.insert(issueComments).values([
      { ...author, id: opening, body: "Opening", createdAt: new Date(progress.getTime() - 1000) },
      { ...author, id: commentId, body: "Follow-up", createdAt: requestedAt },
    ]);
    await db.insert(agentWakeupRequests).values({ companyId, agentId, id: wakeId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt, finishedAt: ack,
      idempotencyKey: `conversation-comment:${commentId}`, payload: { issueId, commentId, _paperclipWakeContext: {
        issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
      } } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      invocationSource: "on_demand", createdAt: progress, startedAt: progress, responsibleUserId: userId, nextEventSeq: 3,
      contextSnapshot: { issueId, taskId: issueId, wakeCommentId: opening, wakeCommentIds: [opening] },
      resultJson: { queuedSteeringAcknowledgements: { [commentId]: { status: "acknowledged", queueId: wakeId,
        turnId: "turn-1", acknowledgedAt: ack.toISOString(), afterEventSeq: 2 } } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId, agentId, seq: 1, eventType: "item.started", sourceEventId: "tool", createdAt: progress,
        payload: { prpEvent: { turnId: "turn-1", itemId: "call-1", payload: { kind: "builtinToolCall" } } } },
      { companyId, runId, agentId, seq: 2, eventType: "item.completed", sourceEventId: "ack", createdAt: ack,
        payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:steer:${commentId}`, payload: { kind: "steering_acknowledgement" } } } },
    ]);
    const addCoordinator = () => db.insert(nativeRunFinalizations).values({ companyId, runId, issueId, phase: "observed" });
    return { companyId, runId, commentId, wakeId, progress, addCoordinator };
  }

  // Restart the registered worker to rediscover an overdue run without sleeping through its retry interval.
  async function scan() {
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await heartbeatService(db).registerActiveRunSilenceWork(coordinator, () => true).ready;
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); }
  }

  // One fresh run takes the message the stopped run never read, once.
  async function expectOneSuccessor(final: typeof heartbeatRuns.$inferSelect,
    { companyId, runId, commentId, wakeId }: { companyId: string; runId: string; commentId: string; wakeId: string }) {
    // Leave the agent's only slot busy so we can inspect the fresh run's input before execution.
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: final.agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId: final.agentId, status: "running", contextSnapshot: { issueId: other!.id } });
    const heartbeat = heartbeatService(db);
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wakeId });
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const successors = runs.filter(row => row.id !== runId && row.contextSnapshot?.issueId === final.nativeIssueId);
    expect(successors).toMatchObject([{ status: "queued", wakeupRequestId: wakeId,
      contextSnapshot: { previousRunId: runId, forceFreshSession: true, wakeCommentIds: [commentId] } }]);
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wakes).toMatchObject([{ id: wakeId, status: "queued", runId: successors[0]!.id }]);
  }

  // Returns the first decision's stoppedAt, which no committed change may move.
  async function expectDecisionKept(runId: string) {
    const changes = await db.execute<{ at: string; retained: boolean }>(sql`select decision->>'stoppedAt' as at,
      decision @> lag(decision) over (order by seq) as retained from stop_changes where run_id = ${runId} order by seq`);
    const firstAt = changes[0]!.at;
    expect(firstAt).toEqual(expect.any(String));
    expect(changes.map(row => row.at)).toEqual(changes.map(() => firstAt));
    // Every new version contains the entire preceding decision, including its attempt history.
    for (const change of changes.slice(1)) expect(change.retained).toBe(true);
    return firstAt;
  }

  it.each(["handback", "stop"] as const)("keeps the first decision and delivers once after a failed %s", async failure => {
    const { companyId, runId, commentId, wakeId, progress, addCoordinator } = await stalledTurn();
    const run = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
    if (failure === "handback") {
      await addCoordinator();
      await db.execute(sql`alter table agent_wakeup_requests add constraint refuse_handback
        check (not (payload ? 'steeredWakeReleasedFromRun')) not valid`);
      try { await scan(); }
      finally { await db.execute(sql`alter table agent_wakeup_requests drop constraint refuse_handback`); }
    } else {
      await scan();
      await addCoordinator();
    }
    const first = await run();
    expect(first.status).toBe("running");
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(wake!.status).toBe(failure === "handback" ? "cancelled" : "deferred_issue_execution");
    if (failure === "handback") {
      expect(first.resultJson?.startupCancellation).toBeUndefined();
      expect(first.resultJson?.steeredWakeReleases).toBeUndefined();
    } else {
      expect(first.resultJson?.startupCancellation).toMatchObject({ errorCode: "run_stalled" });
      expect(first.resultJson?.steeredWakeReleases).toMatchObject({ [commentId]: { wakeId } });
    }

    await scan();
    const final = await run();
    expect(final).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    await expectOneSuccessor(final, { companyId, runId, commentId, wakeId });
    const firstAt = await expectDecisionKept(runId);
    const evidence = { lastProgressAt: progress.toISOString(), stopThresholdMs: 30 * 60_000 };
    const decision = { ...evidence, stoppedAt: firstAt, quietMs: Date.parse(firstAt) - progress.getTime() };
    const failed = { ...decision, outcome: `${failure}_failed` };
    expect(first.resultJson?.stalledRunStop).toMatchObject({ ...decision, attempts: [failed] });
    expect(final.resultJson?.stalledRunStop).toMatchObject({ ...decision,
      attempts: [failed, { ...evidence, stoppedAt: expect.any(String), quietMs: expect.any(Number), outcome: "stopped" }] });
    expect(final.resultJson?.steeredWakeReleases).toMatchObject({ [commentId]: { wakeId } });
    if (failure === "stop") {
      expect(final.resultJson?.cancellation).toEqual(first.resultJson?.cancellation);
      expect(final.resultJson?.startupCancellation).toEqual(first.resultJson?.startupCancellation);
      expect(final.resultJson?.steeredWakeReleases).toEqual(first.resultJson?.steeredWakeReleases);
    }
  }, 60_000);

  it("records that the stop's attempt stopped the run when its separate outcome write fails", async () => {
    const { companyId, runId, commentId, wakeId, progress, addCoordinator } = await stalledTurn();
    await addCoordinator();
    // Refuse only the write that marks the latest attempt `stopped`; every other write stays allowed.
    await db.execute(sql`alter table heartbeat_runs add constraint refuse_stopped_outcome
      check (coalesce(result_json #>> '{stalledRunStop,attempts,-1,outcome}', '') <> 'stopped') not valid`);
    try { await scan(); }
    finally { await db.execute(sql`alter table heartbeat_runs drop constraint refuse_stopped_outcome`); }

    const [final] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(final).toMatchObject({ status: "cancelled", errorCode: "run_stalled" });
    expect(final!.resultJson?.steeredWakeReleases).toMatchObject({ [commentId]: { wakeId } });
    await expectOneSuccessor(final!, { companyId, runId, commentId, wakeId });
    const firstAt = await expectDecisionKept(runId);
    const decision = { lastProgressAt: progress.toISOString(), stopThresholdMs: 30 * 60_000, stoppedAt: firstAt,
      quietMs: Date.parse(firstAt) - progress.getTime() };
    const stop = final!.resultJson?.stalledRunStop as { attempts: Record<string, unknown>[] };
    expect(stop).toMatchObject({ ...decision, attempts: [decision] });
    // The refused write left the attempt itself without an outcome...
    expect(stop.attempts.at(-1)).not.toHaveProperty("outcome");
    // ...and the Stop's own write still says that this attempt stopped the run.
    expect(final!.resultJson?.stalledRunStopCompleted).toEqual({ attemptStoppedAt: stop.attempts.at(-1)!.stoppedAt, outcome: "stopped" });
  }, 60_000);
});

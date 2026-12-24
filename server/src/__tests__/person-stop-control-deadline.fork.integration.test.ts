// Ours (fork). A person's run-only Stop that was never acknowledged, on a run
// with no provider or Runner evidence, must not block the task when the 60 s
// control deadline ends the run.
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "../services/execution-control-deadline.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey } from "../services/issue-dependency-wakeups.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";

type StopCase = {
  actor: "user" | "agent" | "system";
  events?: Array<{ eventType: string; runnerSourced?: boolean }>;
  /** Changes to the saved Stop record. */
  intent?: Record<string, unknown>;
  result?: Record<string, unknown>;
  audited?: boolean;
};

describeAttentionEmbeddedPostgres("a person's unacknowledged Stop when the control deadline ends the run", () => {
  const h = createAttentionServiceHarness();

  async function seed(options: StopCase) {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany(`S${randomUUID().slice(0, 5).toUpperCase()}`);
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } })
      .where(eq(agents.id, workerId));
    const presser = randomUUID(), manager = randomUUID();
    for (const [id, name] of [[presser, "Presser"], [manager, "Manager"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    const issueId = await h.insertIssue({ companyId, identifier: `STP-${randomUUID().slice(0, 6)}`, title: "Stopped task",
      status: "in_progress", assigneeAgentId: workerId, responsibleUserId: presser });
    const runId = randomUUID(), intentAuditId = randomUUID();
    const startedAt = new Date(Date.now() - 10_000);
    const actor = options.actor;
    const cancelledBy = actor === "user" ? { cancelledByActorType: "user", cancelledByUserId: presser }
      : actor === "agent" ? { cancelledByActorType: "agent", cancelledByAgentId: manager } : {};
    const cancellation = actor === "user" ? requestedRunCancellation(cancelledBy, "Cancelled by a user")
      : actor === "agent" ? requestedRunCancellation(cancelledBy, "Cancelled by a manager")
      : { source: "control_plane" as const, expected: true, initiator: { type: "system" as const }, reason: "Cancelled", recordedAt: startedAt.toISOString() };
    const resultJson = {
      ...cancelledBy,
      cancellation,
      startupCancellation: { requestedAt: startedAt.toISOString(), errorCode: "cancelled", beforeNativeSelection: false },
      executionCancellation: { state: "requested", requestedAt: startedAt.toISOString() },
      nativeCancellation: {
        schema: "paperclip.native-cancellation.v1", intentId: `native-cancellation:${randomUUID()}`, intentAuditId,
        companyId, runId, issueId, scope: "run", reasonCode: "cancellation_run_only", effects: ["release_run_resources"],
        dispatchState: "pending", dispatched: false, decisionId: null, recordedAt: startedAt.toISOString(),
        ...options.intent,
      },
      ...options.result,
    };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", errorCode: null, error: null,
      startedAt, finishedAt: null, responsibleUserId: presser, runnerInstanceId: randomUUID(),
      nextEventSeq: (options.events?.length ?? 0) + 1, contextSnapshot: { issueId }, resultJson,
      executionControlDeadlineAt: new Date(Date.now() - 1_000) });
    if (options.audited !== false) await db.insert(activityLog).values({ id: intentAuditId, companyId, runId, agentId: workerId,
      actorType: "system", actorId: "native-session-cancellation", action: "native.cancellation_intent_recorded",
      entityType: "heartbeat_run", entityId: runId, details: { scope: "run", reasonCode: "cancellation_run_only" } });
    if (options.events?.length) {
      await db.insert(heartbeatRunEvents).values(options.events.map((event, index) => ({
        companyId, runId, agentId: workerId, seq: index + 1, stream: "system", level: "info",
        eventType: event.eventType,
        ...(event.runnerSourced ? { sourceEventId: `source:${runId}:${index}` } : {}),
      })));
    }
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 1, controllerGeneration: 1 });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, workerId, presser, manager, issueId, runId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function snapshot(f: Fixture) {
    const { db } = h;
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const cards = (await attentionService(db).list(f.companyId, { userId: f.presser, view: "mine" })).items
      .filter(item => item.subject.id === f.issueId);
    return {
      runStatus: run?.status,
      errorCode: run?.errorCode,
      status: issue?.status,
      activeHolds: holds.filter(row => ["active", "escalated"].includes(row.status))
        .map(row => ({ status: row.status, ownerType: row.ownerType, cause: row.cause })),
      holds: holds.map(row => ({ status: row.status, outcome: row.outcome, ownerType: row.ownerType, cause: row.cause })),
      cards: cards.map(item => ({ sourceKind: item.sourceKind, audience: item.audience })),
    };
  }

  async function runCase(options: StopCase) {
    const f = await seed(options);
    await reconcileAbandonedExecutionControl(h.db);
    const afterDeadline = await snapshot(f);
    await settleUnrecoverableExecutions(h.db, new Date());
    const settled = await snapshot(f);
    return { fixture: f, afterDeadline, settled };
  }

  it("leaves the task in progress with no active hold and no card when the control deadline ends it", async () => {
    const { afterDeadline, settled } = await runCase({ actor: "user" });
    expect(afterDeadline).toMatchObject({
      runStatus: "failed", errorCode: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED,
      status: "in_progress", cards: [],
    });
    expect(settled).toMatchObject({
      runStatus: "failed", errorCode: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED,
      status: "in_progress", activeHolds: [], cards: [],
    });
  }, 60_000);

  it.each(["issue_blockers_resolved", "issue_commented"] as const)(
    "starts nothing on its own and queues exactly one run on a later %s wake", async reason => {
      // Observe the durable handoff to the next controller, before any provider can consume it.
      closeProcessRunAdmission();
      try {
        const { db } = h;
        const heartbeat = heartbeatService(db);
        const { fixture: { companyId, issueId, workerId, presser, runId }, settled } = await runCase({ actor: "user" });
        const successors = () => db.select({ status: heartbeatRuns.status, wake: heartbeatRuns.wakeupRequestId,
          context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId), ne(heartbeatRuns.id, runId)));
        const wakes = () => db.select({ id: agentWakeupRequests.id, reason: agentWakeupRequests.reason })
          .from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
        const recover = async () => {
          await settleUnrecoverableExecutions(db, new Date());
          await heartbeat.resumeDeferredExecutionReceipts({ companyId, onError: error => { throw error; } });
        };

        expect.soft(settled).toMatchObject({ status: "in_progress", activeHolds: [], cards: [] });
        await recover();
        expect(await successors()).toEqual([]);
        expect(await wakes()).toEqual([]);

        const context = { issueId, taskId: issueId, wakeReason: reason };
        if (reason === "issue_blockers_resolved") {
          const [blocker] = await db.insert(issues).values({ companyId, title: "Dependency", status: "done",
            completedAt: new Date() }).returning();
          await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: issueId, type: "blocks" });
          await heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason,
            requestedByActorType: "system", allowRunCoalescing: false,
            idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blocker.id }),
            payload: { issueId, resolvedBlockerIssueId: blocker.id }, contextSnapshot: { ...context, resolvedBlockerIssueId: blocker.id } });
        } else {
          const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
            authorUserId: presser, body: "Please continue." }).returning();
          await heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason,
            requestedByActorType: "user", requestedByActorId: presser, payload: { issueId, commentId: comment.id, mutation: "comment" },
            contextSnapshot: { ...context, commentId: comment.id, wakeCommentId: comment.id, source: "issue.comment" } });
        }
        await recover();
        const requests = await wakes();
        expect(requests).toMatchObject([{ reason }]);
        expect(await successors()).toMatchObject([{ status: "queued", wake: requests[0].id, context }]);
      } finally {
        resetProcessRunAdmissionForTests();
      }
    }, 60_000,
  );

  // The page shows neither a block nor a card then, so a message that nobody starts would lie there unseen.
  it.each([
    ["the person who pressed Stop", "while the server waits for the Stop", true], ["the person who pressed Stop", "after the deadline", true],
    ["another person", "while the server waits for the Stop", true], ["another person", "after the deadline", true],
    ["the person who pressed Stop", "before the Stop", false], ["another person", "before the Stop", true],
  ] as const)("a message of %s, written %s, starts by itself: %s", async (who, when, starts) => {
    closeProcessRunAdmission();
    try {
      const { db } = h, heartbeat = heartbeatService(db), f = await seed({ actor: "user" });
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({
        personStop: { requestedAt: new Date(Date.now() - 10_000).toISOString(), userId: f.presser } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      const person = who === "another person" ? f.manager : f.presser;
      const write = async () => {
        const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: person,
          body: "Only April, please.", createdAt: new Date(Date.now() - (when === "before the Stop" ? 20_000 : 0)) }).returning();
        await heartbeat.wakeup(f.workerId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
          requestedByActorId: person, payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented", commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment" } });
      };
      if (when !== "after the deadline") await write();
      await reconcileAbandonedExecutionControl(db);
      if (when === "after the deadline") await write();
      const next = () => db.select({ status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, f.companyId), ne(heartbeatRuns.id, f.runId)));
      expect(await next()).toEqual([]);
      for (let pass = 0; pass < 3; pass++) {
        await settleUnrecoverableExecutions(db, new Date());
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, onError: error => { throw error; } });
      }
      expect(await snapshot(f)).toMatchObject({ status: "in_progress", activeHolds: [], cards: [] });
      const wakes = (await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).map(wake => wake.status);
      if (starts) expect(await next()).toMatchObject([{ status: "queued", context: { wakeReason: "issue_commented" } }]);
      else expect({ next: await next(), wakes }).toEqual({ next: [], wakes: ["deferred_issue_execution"] });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  const providerWorkEvents = [
    "harness.ready", "session.started", "session.resumed", "session.updated", "turn.started",
    "provider.event", "provider.rpc_result", "turn.accepted", "turn.submitted", "turn.completed",
    "turn.failed", "turn.cancelled", "turn.interrupted", "tool.execution.started",
    "tool.execution.completed", "item.started", "item.completed", "adapter.invoke",
  ] as const;
  it.each(providerWorkEvents)("keeps the hold and card when %s shows provider work", async eventType => {
    const { fixture, afterDeadline, settled } = await runCase({ actor: "user", events: [{ eventType }] });
    expect(afterDeadline).toMatchObject({
      status: "in_progress", cards: [],
      activeHolds: [{ status: "active", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
    });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: fixture.presser } }],
    });
  }, 60_000);

  it("keeps the hold and card when a runner-sourced event shows runner work", async () => {
    const { fixture, settled } = await runCase({ actor: "user",
      events: [{ eventType: "workspace.ready", runnerSourced: true }] });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: fixture.presser } }],
    });
  }, 60_000);

  it.each<[string, Partial<StopCase>]>([
    ["has no state", { intent: { dispatchState: null } }],
    ["has a state this server does not know", { intent: { dispatchState: "unknown" } }],
    ["names no effect", { intent: { effects: [] } }],
    ["has no audit record", { audited: false }],
    ["interrupted the run for a queued message", { result: { queuedCommentInterruptQueueId: randomUUID() } }],
    ["names another person than its cancellation", { result: { cancellation: { source: "operator", expected: true,
      initiator: { type: "user", id: randomUUID() }, reason: "Cancelled by a user", recordedAt: new Date().toISOString() } } }],
  ])("keeps the hold when the saved Stop %s", async (_what, change) => {
    const { settled } = await runCase({ actor: "user", ...change });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
    });
  }, 60_000);

  it("keeps today's handling for an agent Stop", async () => {
    const { fixture, settled } = await runCase({ actor: "agent" });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: fixture.presser } }],
    });
  }, 60_000);

  it("keeps today's handling for a system Stop", async () => {
    const { settled } = await runCase({ actor: "system" });
    expect(settled).toMatchObject({
      status: "in_progress", activeHolds: [], cards: [],
      holds: [{ status: "resolved", outcome: "restored", ownerType: "system",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
    });
  }, 60_000);
});

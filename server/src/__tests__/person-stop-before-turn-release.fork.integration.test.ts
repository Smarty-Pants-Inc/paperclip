import { randomUUID } from "node:crypto";
import { and, asc, eq, ne } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { attentionService } from "../services/attention.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { extractWakeCommentIds, heartbeatService } from "../services/heartbeat.js";
import { recoveryService } from "../services/recovery/service.js";
import { buildImmediateExecutionPathRecoveryNoticeSeed } from "../services/recovery/stranded-notice.js";

type StopCase = {
  actor: "user" | "agent" | "system";
  dispatched: boolean;
  beforeProviderTurn: boolean;
  acknowledged?: boolean;
  events?: Array<{ eventType: string; runnerSourced?: boolean }>;
};

describeAttentionEmbeddedPostgres("a person's acknowledged run-only Stop before a provider turn", () => {
  const h = createAttentionServiceHarness();

  async function seed(options: StopCase) {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany(`S${randomUUID().slice(0, 5).toUpperCase()}`);
    const presser = randomUUID(), manager = randomUUID();
    for (const [id, name] of [[presser, "Presser"], [manager, "Manager"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    const issueId = await h.insertIssue({ companyId, identifier: `STP-${randomUUID().slice(0, 6)}`, title: "Stopped task",
      status: "in_progress", assigneeAgentId: workerId, responsibleUserId: presser });
    const runId = randomUUID(), intentAuditId = randomUUID(), acknowledgementAuditId = randomUUID();
    const startedAt = new Date(Date.now() - 10_000), finishedAt = new Date();
    const actor = options.actor;
    const cancelledBy = actor === "user" ? { cancelledByActorType: "user", cancelledByUserId: presser }
      : actor === "agent" ? { cancelledByActorType: "agent", cancelledByAgentId: manager } : {};
    const cancellation = actor === "user" ? requestedRunCancellation(cancelledBy, "Cancelled by a user")
      : actor === "agent" ? requestedRunCancellation(cancelledBy, "Cancelled by a manager")
      : { source: "control_plane" as const, expected: true, initiator: { type: "system" as const }, reason: "Cancelled", recordedAt: finishedAt.toISOString() };
    const acknowledged = options.acknowledged !== false;
    const resultJson = {
      ...cancelledBy,
      cancellation,
      startupCancellation: { requestedAt: startedAt.toISOString(), errorCode: "cancelled", beforeNativeSelection: false },
      executionCancellation: { state: "requested", requestedAt: startedAt.toISOString() },
      nativeCancellation: {
        schema: "paperclip.native-cancellation.v1", intentId: `native-cancellation:${randomUUID()}`, intentAuditId,
        companyId, runId, issueId, scope: "run", reasonCode: "cancellation_run_only", effects: ["release_run_resources"],
        dispatchState: acknowledged ? "acknowledged" : "pending",
        dispatched: options.dispatched,
        ...(options.beforeProviderTurn ? { beforeProviderTurn: true } : {}),
        decisionId: null, recordedAt: startedAt.toISOString(),
        ...(acknowledged ? { acknowledgementAuditId, acknowledgedAt: finishedAt.toISOString() } : {}),
      },
    };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", errorCode: "cancelled", error: "Cancelled by operator",
      startedAt, finishedAt, responsibleUserId: presser, runnerInstanceId: randomUUID(),
      nextEventSeq: (options.events?.length ?? 0) + 1,
      contextSnapshot: { issueId }, resultJson });
    if (options.events?.length) {
      await db.insert(heartbeatRunEvents).values(options.events.map((event, index) => ({
        companyId, runId, agentId: workerId, seq: index + 1, stream: "system", level: "info",
        eventType: event.eventType,
        ...(event.runnerSourced ? { sourceEventId: `source:${runId}:${index}` } : {}),
      })));
    }
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure",
      failureCode: "native_retry_cancelled", attempt: 1 });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, workerId, presser, manager, issueId, runId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function release(f: Fixture) {
    const { db } = h;
    const preparation = createHeartbeatRunPreparation(db);
    const runState = createHeartbeatRunState(db);
    const heartbeat = heartbeatService(db);
    const recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup });
    const releaseIssue = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async (input) => preparation.resolveResponsibleUserIdForRunSeed({
          companyId: input.companyId,
          contextSnapshot: input.contextSnapshot,
          issueContext: input.issue,
          routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof preparation.getRoutineEnvForExecutionIssue>>,
          requestedByActorType: input.requestedByActorType,
          requestedByActorId: input.requestedByActorId,
          source: input.source as Parameters<typeof preparation.resolveResponsibleUserIdForRunSeed>[0]["source"],
          triggerDetail: input.triggerDetail as Parameters<typeof preparation.resolveResponsibleUserIdForRunSeed>[0]["triggerDetail"],
          existingRunResponsibleUserId: input.existingRunResponsibleUserId,
        }),
        getRoutineEnv: input => preparation.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
        resolveSessionBeforeForWakeup: async (input) => {
          const agent = await db.select().from(agents)
            .where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)))
            .then(rows => rows[0] ?? null);
          return agent ? runState.resolveSessionBeforeForWakeup(agent, input.taskKey) : null;
        },
      }),
      recovery: {
        escalateStrandedAssignedIssue: async (input) => {
          const [issueRow] = await db.select().from(issues)
            .where(and(eq(issues.id, input.issue.id), eq(issues.companyId, input.issue.companyId)));
          const [runRow] = await db.select().from(heartbeatRuns)
            .where(and(eq(heartbeatRuns.id, input.latestRun.id), eq(heartbeatRuns.companyId, input.latestRun.companyId)));
          if (!issueRow || !runRow) return;
          await recovery.escalateStrandedAssignedIssue({
            issue: issueRow,
            previousStatus: input.previousStatus,
            latestRun: runRow,
            notice: buildImmediateExecutionPathRecoveryNoticeSeed({
              status: issueRow.status === "todo" ? "todo" : "in_progress",
            }),
          });
        },
        escalateStrandedRecoveryIssueInPlace: async (input) => {
          const [issueRow] = await db.select().from(issues)
            .where(and(eq(issues.id, input.issue.id), eq(issues.companyId, input.issue.companyId)));
          const [runRow] = await db.select().from(heartbeatRuns)
            .where(and(eq(heartbeatRuns.id, input.latestRun.id), eq(heartbeatRuns.companyId, input.latestRun.companyId)));
          if (!issueRow || !runRow) return;
          await recovery.escalateStrandedRecoveryIssueInPlace({
            issue: issueRow,
            previousStatus: input.previousStatus,
            latestRun: runRow,
          });
        },
      },
    });
    return releaseIssue({ companyId: f.companyId, runId: f.runId, now: new Date(), suppressImmediateRecovery: true });
  }

  async function saveMessageDuringStop(f: Fixture) {
    const { db } = h;
    const [comment] = await db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.presser,
      body: "One message saved during the Stop",
    }).returning();
    await db.insert(agentWakeupRequests).values({
      companyId: f.companyId, agentId: f.workerId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.presser,
      payload: {
        issueId: f.issueId, commentId: comment!.id, mutation: "comment",
        _paperclipWakeContext: {
          issueId: f.issueId, taskId: f.issueId, commentId: comment!.id,
          wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented",
          wakeCommentIds: [comment!.id],
        },
      },
    });
    return comment!;
  }

  async function deliveredMessages(f: Fixture) {
    const { db } = h;
    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.workerId),
      ne(heartbeatRuns.id, f.runId),
    )).orderBy(asc(heartbeatRuns.createdAt));
    const receipts = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.workerId),
    ));
    return {
      runs: runs.map(run => ({ id: run.id, status: run.status, wakeCommentIds: extractWakeCommentIds(run.contextSnapshot) })),
      receipts: receipts.map(row => ({ id: row.id, status: row.status, runId: row.runId })),
    };
  }

  async function snapshot(f: Fixture) {
    const { db } = h;
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const cards = (await attentionService(db).list(f.companyId, { userId: f.presser, view: "mine" })).items
      .filter(item => item.subject.id === f.issueId);
    const managerCards = (await attentionService(db).list(f.companyId, { userId: f.manager, view: "mine" })).items
      .filter(item => item.subject.id === f.issueId);
    return {
      runStatus: run?.status,
      status: issue?.status,
      holds: holds.map(row => ({ status: row.status, outcome: row.outcome, ownerType: row.ownerType, cause: row.cause,
        stoppedOnRequestByUserId: (row.evidence as Record<string, unknown> | null)?.stoppedOnRequestByUserId ?? null })),
      cards: cards.map(item => ({ sourceKind: item.sourceKind, audience: item.audience })),
      managerCards: managerCards.map(item => ({ sourceKind: item.sourceKind, audience: item.audience })),
    };
  }

  async function runCase(options: StopCase) {
    const f = await seed(options);
    const comment = options.actor === "user" && !options.dispatched && options.beforeProviderTurn && options.acknowledged !== false
      ? await saveMessageDuringStop(f)
      : null;
    await release(f);
    const released = await snapshot(f);
    await settleUnrecoverableExecutions(h.db, new Date());
    await release(f);
    await heartbeatService(h.db).resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const settled = await snapshot(f);
    return { fixture: f, comment, released, settled };
  }

  const unblocked = { runStatus: "cancelled", status: "in_progress", holds: [], cards: [], managerCards: [] };

  it("leaves the task alone, as a dispatched Stop does, when a person's acknowledged run-only Stop dispatched nothing and ran no provider turn, and delivers a message saved during the Stop once after cleanup", async () => {
    const beforeTurn = await runCase({ actor: "user", dispatched: false, beforeProviderTurn: true });
    const dispatched = await runCase({ actor: "user", dispatched: true, beforeProviderTurn: false });
    expect(dispatched.released).toEqual(unblocked);
    expect(dispatched.settled).toEqual(unblocked);
    expect(beforeTurn.released).toEqual(dispatched.released);
    expect(beforeTurn.settled).toEqual(dispatched.settled);
    const delivered = await deliveredMessages(beforeTurn.fixture);
    expect(beforeTurn.comment).not.toBeNull();
    expect(delivered.runs).toHaveLength(1);
    expect(delivered.runs[0]).toMatchObject({ status: "queued", wakeCommentIds: [beforeTurn.comment!.id] });
    expect(delivered.receipts).toHaveLength(1);
    expect(delivered.receipts[0]).toMatchObject({ status: "queued", runId: delivered.runs[0]!.id });
    // A second real follow-up pass after cleanup does not deliver the saved message again.
    await release(beforeTurn.fixture);
    await heartbeatService(h.db).resumeDeferredExecutionReceipts({ companyId: beforeTurn.fixture.companyId });
    const again = await deliveredMessages(beforeTurn.fixture);
    expect(again.runs).toHaveLength(1);
    expect(again.receipts.filter(row => row.runId === again.runs[0]!.id)).toHaveLength(1);
  }, 60_000);

  it("releases a person's acknowledged run-only Stop with dispatched false and no beforeProviderTurn stamp when the run recorded no provider work", async () => {
    const noStamp = await runCase({ actor: "user", dispatched: false, beforeProviderTurn: false });
    expect(noStamp.released).toEqual(unblocked);
    expect(noStamp.settled).toEqual(unblocked);
  }, 60_000);

  const providerAndRunnerEvidence = [
    "harness.ready", "session.started", "session.resumed", "session.updated", "turn.started",
    "provider.event", "provider.rpc_result", "turn.accepted", "turn.submitted", "turn.completed",
    "turn.failed", "turn.cancelled", "turn.interrupted", "tool.execution.started",
    "tool.execution.completed", "item.started", "item.completed", "adapter.invoke",
  ] as const;
  it.each([
    ...providerAndRunnerEvidence.map(eventType => ({ label: eventType, events: [{ eventType }] })),
    { label: "runner-sourced workspace.ready", events: [{ eventType: "workspace.ready", runnerSourced: true }] },
  ])("keeps today's hold when a dispatched-false Stop without the stamp followed $label evidence", async ({ events }) => {
    const withEvidence = await runCase({ actor: "user", dispatched: false, beforeProviderTurn: false, events });
    expect(withEvidence.released).toMatchObject({
      runStatus: "cancelled", status: "blocked",
      holds: [{ status: "active", outcome: null, ownerType: "system", cause: "native_continuation_requires_reconciliation" }],
      cards: [],
    });
    expect(withEvidence.settled.status).toBe("blocked");
    expect(withEvidence.settled.holds).toMatchObject([
      { status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_continuation_requires_reconciliation" },
    ]);
    expect(withEvidence.settled.cards).toHaveLength(1);
    expect(withEvidence.settled.cards[0]!.audience).toMatchObject({ kind: "user", userId: withEvidence.fixture.presser });
  }, 60_000);

  it("keeps the release and recovery handling of a person's unacknowledged Stop, carding the presser", async () => {
    const unacknowledged = await runCase({ actor: "user", dispatched: false, beforeProviderTurn: true, acknowledged: false });
    expect(unacknowledged.released).toMatchObject({
      runStatus: "cancelled", status: "blocked",
      holds: [{ status: "active", outcome: null, ownerType: "system", cause: "native_continuation_requires_reconciliation" }],
      cards: [],
    });
    expect(unacknowledged.settled.status).toBe("blocked");
    expect(unacknowledged.settled.holds).toMatchObject([
      { status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_continuation_requires_reconciliation" },
    ]);
    expect(unacknowledged.settled.cards).toHaveLength(1);
    expect(unacknowledged.settled.cards[0]!.audience).toMatchObject({ kind: "user", userId: unacknowledged.fixture.presser });
  }, 60_000);

  it.each(["agent", "system"] as const)("leaves a %s Stop's release and recovery handling unchanged", async actor => {
    const stopped = await runCase({ actor, dispatched: false, beforeProviderTurn: true });
    expect(stopped.released).toMatchObject({
      runStatus: "cancelled", status: "blocked",
      holds: [{ status: "active", outcome: null, ownerType: "system", cause: "native_continuation_requires_reconciliation" }],
      cards: [],
    });
    expect(stopped.settled.status).toBe("blocked");
    expect(stopped.settled.holds).toMatchObject([
      { status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_continuation_requires_reconciliation" },
    ]);
    expect(stopped.settled.cards).toHaveLength(1);
    expect(stopped.settled.cards[0]!.audience).toMatchObject({ kind: "user", userId: stopped.fixture.presser });
  }, 60_000);
});

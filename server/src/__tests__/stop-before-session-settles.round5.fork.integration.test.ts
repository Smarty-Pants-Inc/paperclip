import { randomUUID } from "node:crypto";
import { and, asc, eq, ne } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { heartbeatService, extractWakeCommentIds } from "../services/heartbeat.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";

describeAttentionEmbeddedPostgres("a Stop before any provider session settles and delivers", () => {
  const h = createAttentionServiceHarness();

  async function seed(options: { stopAcknowledged?: boolean } = {}) {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany(`R5${randomUUID().slice(0, 5).toUpperCase()}`);
    const presser = randomUUID(), other = randomUUID();
    for (const [id, name] of [[presser, "Presser"], [other, "Other"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } })
      .where(eq(agents.id, workerId));
    const issueId = await h.insertIssue({ companyId, identifier: `R5-${randomUUID().slice(0, 6)}`, title: "Restart after Stop",
      status: "in_progress", assigneeAgentId: workerId, responsibleUserId: presser });
    const runId = randomUUID(), intentAuditId = randomUUID(), acknowledgementAuditId = randomUUID();
    const stopAt = new Date(Date.now() - 5_000);
    const earlyCommentId = randomUUID(), lateCommentId = randomUUID();
    await db.insert(issueComments).values([
      { id: earlyCommentId, companyId, issueId, authorType: "user", authorUserId: presser, body: "Earlier deferred message",
        createdAt: new Date(stopAt.getTime() - 2_000), updatedAt: new Date(stopAt.getTime() - 2_000) },
      { id: lateCommentId, companyId, issueId, authorType: "user", authorUserId: presser, body: "Later saved message",
        createdAt: new Date(stopAt.getTime() + 1_000), updatedAt: new Date(stopAt.getTime() + 1_000) },
    ]);
    const wakeContext = (commentId: string) => ({
      issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
      wakeReason: "issue_commented", source: "issue.comment",
    });
    const [earlyWake] = await db.insert(agentWakeupRequests).values({
      companyId, agentId: workerId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: presser,
      requestedAt: new Date(stopAt.getTime() - 2_000),
      payload: { issueId, commentId: earlyCommentId, mutation: "comment", _paperclipWakeContext: wakeContext(earlyCommentId) },
    }).returning();
    const [lateWake] = await db.insert(agentWakeupRequests).values({
      companyId, agentId: workerId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: presser,
      requestedAt: new Date(stopAt.getTime() + 1_000),
      payload: { issueId, commentId: lateCommentId, mutation: "comment", _paperclipWakeContext: wakeContext(lateCommentId) },
    }).returning();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId: workerId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: options.stopAcknowledged ? "cancelled" : "running", scopeKind: "issue", contextSnapshot: { issueId },
      startedAt: new Date(stopAt.getTime() - 1_000), finishedAt: options.stopAcknowledged ? stopAt : null,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      resultJson: {
        personStop: { requestedAt: stopAt.toISOString(), userId: presser },
        cancelledByActorType: "user", cancelledByUserId: presser,
        cancellation: requestedRunCancellation({ cancelledByActorType: "user", cancelledByUserId: presser }, "Operator Stop"),
        executionCancellation: { state: "requested", requestedAt: stopAt.toISOString() },
        nativeCancellation: {
          schema: "paperclip.native-cancellation.v1", intentId: `native-cancellation:${randomUUID()}`,
          intentAuditId, companyId, runId, issueId, scope: "run", reasonCode: "cancellation_run_only",
          effects: ["release_run_resources"], dispatchState: options.stopAcknowledged ? "acknowledged" : "pending",
          dispatched: false, ...(options.stopAcknowledged ? { beforeProviderTurn: true, decisionId: null,
            acknowledgementAuditId, acknowledgedAt: stopAt.toISOString() } : { decisionId: null }),
          recordedAt: stopAt.toISOString(),
        },
      },
    });
    await db.insert(activityLog).values({
      id: intentAuditId, companyId, actorType: "system", actorId: "native-session-cancellation",
      action: "native.cancellation_intent_recorded", entityType: "heartbeat_run", entityId: runId,
      runId, agentId: workerId,
    });
    await db.insert(nativeRunFinalizations).values({
      runId, companyId, issueId, phase: options.stopAcknowledged ? "terminal_failure" : "observed", attempt: 1,
      controllerGeneration: 1, ...(options.stopAcknowledged ? { failureCode: "native_retry_cancelled" } : {}),
    });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, workerId, presser, other, issueId, runId, stopAt, earlyWake, lateWake, earlyCommentId, lateCommentId };
  }

  async function delivered(f: Awaited<ReturnType<typeof seed>>) {
    const { db } = h;
    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), ne(heartbeatRuns.id, f.runId),
    )).orderBy(asc(heartbeatRuns.createdAt));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))
      .orderBy(asc(agentWakeupRequests.requestedAt));
    return {
      runs: runs.map(run => ({ id: run.id, status: run.status, wakeCommentIds: extractWakeCommentIds(run.contextSnapshot) })),
      wakes: wakes.map(wake => ({ id: wake.id, status: wake.status, runId: wake.runId })),
    };
  }

  it("does not promote an earlier deferred manual wake when a pre-turn person Stop releases, but promotes a message saved later", async () => {
    const f = await seed({ stopAcknowledged: true });
    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(h.db, {
        resolveResponsibleUserId: async () => f.presser,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: {
        escalateStrandedAssignedIssue: async () => { throw new Error("unexpected recovery"); },
        escalateStrandedRecoveryIssueInPlace: async () => { throw new Error("unexpected recovery"); },
      },
    });
    const result = await release({ companyId: f.companyId, runId: f.runId, now: new Date(), suppressImmediateRecovery: true });
    expect(result.outcome.kind).toBe("promoted");
    const { runs, wakes } = await delivered(f);
    expect(runs).toHaveLength(1);
    expect(runs[0]).toMatchObject({ status: "queued", wakeCommentIds: [f.lateCommentId] });
    expect(wakes.find(wake => wake.id === f.earlyWake.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(wakes.find(wake => wake.id === f.lateWake.id)).toMatchObject({ status: "queued", runId: runs[0]!.id });
  }, 60_000);

  it("restarts, settles a pending Stop, and delivers the later saved message exactly once through the stranded queue with no hand-called release", async () => {
    const f = await seed();
    const dispositions = await claimNativeRestartRecoveries({
      db: h.db, restartKind: "hard", runIds: [f.runId], now: new Date(),
    });
    expect(dispositions).toEqual([expect.objectContaining({ kind: "blocked", reason: "native_retry_cancelled" })]);
    const [settled] = await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(settled).toMatchObject({ status: "cancelled", resultJson: {
      nativeCancellation: { dispatchState: "acknowledged", dispatched: false, beforeProviderTurn: true },
    } });
    const heartbeat = heartbeatService(h.db);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const first = await delivered(f);
    expect(first.runs).toHaveLength(1);
    expect(first.runs[0]).toMatchObject({ wakeCommentIds: [f.lateCommentId] });
    expect(first.wakes.find(wake => wake.id === f.earlyWake.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(first.wakes.find(wake => wake.id === f.lateWake.id)).toMatchObject({ runId: first.runs[0]!.id });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const again = await delivered(f);
    expect(again.runs).toHaveLength(1);
    expect(again.wakes.find(wake => wake.id === f.lateWake.id)).toMatchObject({ runId: first.runs[0]!.id });
  }, 60_000);
});

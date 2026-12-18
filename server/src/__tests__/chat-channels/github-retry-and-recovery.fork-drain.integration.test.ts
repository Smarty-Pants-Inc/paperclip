import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, agentWakeupRequests, chatActions, completionContracts, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { createPostgresWakeQueueAdapter } from "../../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../../modules/wake-queue/application/use-cases.js";
import { settleUnrecoverableExecutions } from "../../services/execution-recovery-resolution.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { issueService } from "../../services/issues.js";
import { finalizeNativeRun } from "../../services/native-runtime/native-run-finalizer.js";
import { cancellationResultJson, requestedRunCancellation } from "../../services/run-cancellation.js";
import { createGitHubHarness } from "./github-harness.js";
import { createChatChannelHarness } from "./harness.js";
import { describeEmbeddedPostgres, makeMessage } from "./providers.js";
import { createRetryFixtures } from "./retry-fixtures.js";

describeEmbeddedPostgres("GitHub input after a restart", () => {
  const h = createChatChannelHarness();
  const fixtures = createRetryFixtures(h, createGitHubHarness(h));
  type Cancellation = "no receipt" | "unrequested" | "person" | "pause" | "operator";

  async function drainReview(mode: Cancellation) {
    const db = h.db;
    const f = await fixtures.currentGitHubTaskRetryFixture();
    const { runId, issue: { id: issueId }, fixture: { companyId, assignedAgentId: agentId } } = f;
    const heartbeat = heartbeatService(db);
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    const stop = mode === "pause" ? { pauseTurnStop: { requestedAt: new Date().toISOString() } }
      : mode === "person" ? { personStop: { requestedAt: new Date().toISOString() } }
      : mode === "operator" ? { cancellation: requestedRunCancellation({ cancelledByUserId: "owner-user" }, "Stopped by operator") } : {};
    // The GitHub fixture already recorded the local process stop at sequence one.
    await db.update(heartbeatRuns).set({ issueId, status: "running", errorCode: null, startedAt: new Date(), finishedAt: null,
      resultJson: stop, nativePhase: "observed", nextEventSeq: 2, completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId, status: "in_progress" }).where(eq(issues.id, issueId));
    await db.update(agentWakeupRequests).set({ status: "running" }).where(eq(agentWakeupRequests.id, f.receipt.id));
    const [saved] = await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId,
      completionContractId: contractId, serverFingerprint: resultId, canonicalSha256: resultId, schemaStatus: "accepted",
      resultJson: { result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "needs_review",
        summary: "The review stopped before it completed.", completionClaim: { contractRevision: "test", objectiveSatisfied: false,
          criteria: [], remainingWork: [{ description: "Finish review", blocksCompletion: true }] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
        terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "cancelled", turnTerminalState: "cancelled",
          reportedWorkDisposition: "needs_review" } } }).returning();
    await db.update(nativeRunFinalizations).set({ phase: "observed", attempt: 1, resultId }).where(eq(nativeRunFinalizations.runId, runId));
    const drain = await heartbeat.drainRunningRunsForShutdown("SIGTERM", new Date(), [runId]);
    expect(drain.restartSuspendedRunIds).toEqual([runId]);
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    // The executor sometimes records the cancellation too. The finalizer alone does not.
    if (mode === "unrequested") {
      const [ended] = await h.readHeartbeatRunsById(runId);
      await db.update(heartbeatRuns).set({ resultJson: cancellationResultJson(ended, "cancelled",
        { ...ended.resultJson, prpRunTerminalState: "cancelled" }, "cancelled", "Native session cancelled") })
        .where(eq(heartbeatRuns.id, runId));
    }
    const [run] = await h.readHeartbeatRunsById(runId);
    const [coord] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(run.status).toBe("cancelled");
    if (mode === "unrequested") expect(run.resultJson?.cancellation).toMatchObject({
      source: "unknown", expected: false, initiator: { type: "system" },
    });
    if (mode === "no receipt") expect(run.resultJson?.cancellation).toBeUndefined();
    expect(coord).toMatchObject({ phase: "committed", resultId, leaseOwner: null });
    await createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, {
        resolveResponsibleUserId: async () => "owner-user",
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    })({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    const holds = () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const successors = async () => (await h.readHeartbeatRunsByCompanyId(companyId))
      .filter(row => row.contextSnapshot?.issueId === issueId && row.id !== runId);
    async function sweep() {
      await settleUnrecoverableExecutions(db);
      await heartbeat.resumeExecutionWaitComments({ companyId });
      await heartbeat.resumeRemoteStopComments(run);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    }
    async function sendComment() {
      await h.deliverMessage({ callbacks: f.runtime.configurations.get(f.endpoint.id)!.callbacks,
        endpointId: f.endpoint.id, provider: "github", thread: f.thread.thread,
        message: makeMessage({ id: "990092", text: "@maya review the new changes", userId: "42", mentioned: true }),
        trigger: "mention" });
      expect(await h.readChatDeliveriesByEndpointId(f.endpoint.id)).toContainEqual(expect.objectContaining({
        providerEventId: `${f.thread.thread.id}:990092`,
      }));
      return (await db.select().from(chatActions).where(and(eq(chatActions.conversationId, f.conversation.id),
        eq(chatActions.kind, "inbound_wakeup")))).find(action => action.id !== f.action.id)!;
    }
    async function expectHistory() {
      expect((await h.readHeartbeatRunsById(runId))[0]).toMatchObject({ status: "cancelled", resultJson: stop });
      expect((await db.select().from(nativeRunResults).where(eq(nativeRunResults.id, resultId)))[0]).toEqual(saved);
    }
    async function expectStopped() {
      expect(await successors()).toEqual([]);
      await expectHistory();
    }
    async function freeSlot() {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")));
    }
    expect(await holds()).toEqual([]);
    await expectStopped();
    return { companyId, agentId, issueId, runId, heartbeat, holds, successors, sweep, sendComment,
      expectStopped, expectHistory, freeSlot };
  }

  const cases = ["no receipt", "unrequested"] as const;
  it.each(cases)("starts only the new review after a committed cancellation: %s", async mode => {
    const f = await drainReview(mode);
    await expectOneRun(f, await f.sendComment());
  });

  it.each(cases)("settles an older board hold and starts its waiting review once: %s", async mode => {
    const f = await drainReview(mode);
    // Earlier releases blocked this task even though its finalizer already committed.
    const blocked = await issueService(h.db).update(f.issueId, { status: "blocked" });
    await h.db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, status: "active",
      kind: "active_run_watchdog", ownerType: "board", returnOwnerAgentId: f.agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${f.runId}`,
      evidence: { runId: f.runId, nativeFailureBlock: { runId: f.runId, statusVersion: Number(blocked!.statusVersion) } },
      nextAction: "The run stopped before it finished.", maxAttempts: 3 });
    const inbound = await f.sendComment();
    expect((await h.readAgentWakeupRequestsById(inbound.id))[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await f.expectStopped();
    await settleUnrecoverableExecutions(h.db);
    expect(await f.holds()).toMatchObject([{ status: "resolved", outcome: "false_positive" }]);
    expect((await h.readIssuesById(f.issueId))[0].status).toBe("todo");
    await expectOneRun(f, inbound);
  });

  it.each(["person", "pause", "operator"] as const)("does not replay a requested stop: %s", async mode => {
    const f = await drainReview(mode);
    await f.sweep();
    await f.expectStopped();
    await expectOneRun(f, await f.sendComment());
  });

  it("does not dispatch a new review during an active Pause", async () => {
    const f = await drainReview("pause");
    await h.db.update(agents).set({ status: "paused", pausedAt: new Date() }).where(eq(agents.id, f.agentId));
    await f.freeSlot();
    await f.sendComment();
    await f.sweep();
    await f.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await f.expectStopped();
  });

  async function expectOneRun(f: Awaited<ReturnType<typeof drainReview>>, inbound: typeof chatActions.$inferSelect) {
    await f.sweep();
    await f.sweep();
    expect((await h.readIssuesById(f.issueId))[0].status).not.toBe("blocked");
    const runs = await f.successors();
    expect(runs).toHaveLength(1);
    expect((await h.readAgentWakeupRequestsById(inbound.id))[0].runId).toBe(runs[0].id);
    expect(runs[0]).toMatchObject({ status: "queued", retryOfRunId: null,
      contextSnapshot: { source: "chat:github", wakeCommentIds: [inbound.payload.commentId] } });
    // Free the fixture's occupied slot. Observe the worker claim, then stop the
    // test run before any external provider work.
    const started: string[] = [];
    const worker = heartbeatService(h.db, { beforeRunAttempt: async id => {
      const [claimed] = await h.readHeartbeatRunsById(id);
      if (claimed.status === "running" && claimed.startedAt) started.push(id);
      await f.heartbeat.cancelRun(id, "Stop test after observing the worker claim", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" },
      });
    } });
    await f.freeSlot();
    await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await worker.drainActiveRunExecutions();
    expect(started).toEqual([runs[0].id]);
    await f.expectHistory();
  }
});

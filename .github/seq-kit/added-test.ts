import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentWakeupRequests, chatActions, completionContracts, environmentLeases, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunResults, workspaceOperations } from "@paperclipai/db";
import { heartbeatService } from "../../services/heartbeat.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { cancellationResultJson, requestedRunCancellation } from "../../services/run-cancellation.js";
import { remoteTerminationReceipt } from "../../services/remote-execution-termination.js";
import { describeEmbeddedPostgres, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";
import { createRetryFixtures } from "./retry-fixtures.js";

describeEmbeddedPostgres("GitHub input after a restart", () => {
  const h = createChatChannelHarness();
  const fixtures = createRetryFixtures(h, createGitHubHarness(h));

  // The outgoing controller can leave either an unrequested cancellation receipt
  // or just the accepted terminal. Neither permits replaying the old review.
  it.each(["drain", "recorded", "cleanup", "person", "pause", "operator", "malformed", "no handoff"] as const)(
    "delivers only new input after a cancelled review: %s", async mode => {
    const db = h.db;
    const f = await fixtures.currentGitHubTaskRetryFixture();
    const { runId, issue: { id: issueId }, fixture: { companyId } } = f;
    const heartbeat = heartbeatService(db);
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: contractId,
      createdByActorType: "system", createdByActorId: "test" });
    const stop = mode === "malformed" ? { cancellation: { source: "unknown" } }
      : mode === "pause" ? { pauseTurnStop: { requestedAt: new Date().toISOString() } }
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
    await db.update(nativeRunFinalizations).set({ phase: "observed", attempt: 1, resultId })
      .where(eq(nativeRunFinalizations.runId, runId));
    if (mode !== "no handoff") {
      const drain = await heartbeat.drainRunningRunsForShutdown("SIGTERM", new Date(), [runId]);
      expect(drain.restartSuspendedRunIds).toEqual([runId]);
    }
    if (mode === "recorded") {
      const [source] = await h.readHeartbeatRunsById(runId);
      await db.update(heartbeatRuns).set({ resultJson: cancellationResultJson(source, "cancelled",
        { ...source.resultJson, prpRunTerminalState: "cancelled" }, "cancelled", "Native session cancelled") })
        .where(eq(heartbeatRuns.id, runId));
    }
    // The next server's result worker owns both finalization and release of the task.
    await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId,
      phase: "workspace_finalize", status: "succeeded" });
    const errors: unknown[] = [];
    const delivery = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await heartbeatService(db).registerNativeResultCommitWork(delivery, () => true).ready;
    } finally {
      await delivery.stop();
    }
    expect(errors).toEqual([]);
    const [run] = await h.readHeartbeatRunsById(runId);
    const [coord] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(run.status).toBe("cancelled");
    if (mode === "recorded") expect(run.resultJson?.cancellation).toMatchObject({
      source: "unknown", expected: false, initiator: { type: "system" },
    });
    if (mode === "drain" || mode === "cleanup") expect(run.resultJson?.cancellation).toBeUndefined();
    expect(coord).toMatchObject({ phase: "committed", resultId, leaseOwner: null });
    const readHold = async () => (await db.select().from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, issueId)))[0];
    const hold = await readHold();
    expect(hold).toMatchObject({ status: "active", ownerType: "board", evidence: { runId },
      cause: "native_continuation_requires_reconciliation" });
    expect((await h.readIssuesById(issueId))[0].status).toBe("blocked");
    const lease = { id: randomUUID(), companyId, heartbeatRunId: runId, provider: "boat", providerLeaseId: randomUUID() };
    if (mode === "cleanup") await db.insert(environmentLeases).values({ ...lease, status: "active", leasePolicy: "ephemeral" });
    await h.deliverMessage({ callbacks: f.runtime.configurations.get(f.endpoint.id)!.callbacks,
      endpointId: f.endpoint.id, provider: "github", thread: f.thread.thread,
      message: makeMessage({ id: "990092", text: "@maya review the new changes", userId: "42", mentioned: true }),
      trigger: "mention" });
    const inbound = (await db.select().from(chatActions).where(and(eq(chatActions.conversationId, f.conversation.id),
      eq(chatActions.kind, "inbound_wakeup")))).find(action => action.id !== f.action.id)!;
    const readWake = async () => (await h.readAgentWakeupRequestsById(inbound.id))[0];
    const wake = await readWake();
    const shouldContinue = mode === "drain" || mode === "recorded" || mode === "cleanup";
    if (!shouldContinue || mode === "cleanup") expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    if (mode === "cleanup") {
      expect(wake.payload?.executionWait).toMatchObject({ reason: "remote_cleanup" });
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
        metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) },
      }).where(eq(environmentLeases.id, lease.id));
    }
    // A second sweep of the same work must not create another turn.
    for (let pass = 0; pass < 2; pass++) {
      await heartbeat.resumeExecutionWaitComments({ companyId });
      await heartbeat.resumeRemoteStopComments(run);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    }
    const runs = (await h.readHeartbeatRunsByCompanyId(companyId)).filter(r => r.contextSnapshot?.issueId === issueId && r.id !== runId);
    if (!shouldContinue) {
      expect((await readHold()).status).toBe("active");
      expect(runs).toEqual([]);
      return;
    }
    expect((await readHold()).status).toBe("resolved");
    expect(runs).toHaveLength(1);
    expect((await readWake()).runId).toBe(runs[0].id);
    expect(runs[0]).toMatchObject({ status: "queued", retryOfRunId: null,
      contextSnapshot: { source: "chat:github", wakeCommentIds: [inbound.payload.commentId] } });
    expect((await db.select().from(nativeRunResults).where(eq(nativeRunResults.id, resultId)))[0]).toEqual(saved);

    // Free the fixture's occupied slot and observe the real executor entry. Stop
    // the test run there, before any external provider work.
    const started: string[] = [];
    const worker = heartbeatService(db, { beforeRunAttempt: async id => {
      const [claimed] = await h.readHeartbeatRunsById(id);
      if (claimed.status === "running" && claimed.startedAt) started.push(id);
      await heartbeat.cancelRun(id, "Stop test after observing the worker claim", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: "owner-user" },
      });
    } });
    { const [x] = await h.readHeartbeatRunsById(runs[0].id); console.log("ZZG", mode, "before the other server", x.status, x.startedAt?.toISOString()); }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "running")));
    await worker.resumeQueuedRunsForAgent(companyId, f.fixture.assignedAgentId);
    await worker.drainActiveRunExecutions();
    for (let i = 0; i < 40; i++) { const [x] = await h.readHeartbeatRunsById(runs[0].id);
      console.log("ZZG", mode, "after", i * 250, "ms", x.status, x.errorCode, x.startedAt?.toISOString(), "attempt", x.nativePhase, "error", String(x.error).slice(0, 160)); if (x.status !== "queued" && i > 3) break; await new Promise(r => setTimeout(r, 250)); }
    expect(started).toEqual([runs[0].id]);
  });
});

import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  assets, environmentLeases, heartbeatRuns, issueAttachments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, remotePreparedWorkspace } from "../../__tests__/helpers/native-restart.js";
import { markExecutionReconciliation, validateExecutionReconciliation } from "../execution-recovery-resolution.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { settleStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { adoptSystemRecovery, loadSystemRecovery, updateSystemRecovery } from "../system-recovery.js";
import { failSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "../system-recovery-state.js";
import { adoptHistoricalWorkspaceRecoveries } from "../workspace-recovery-backfill.js";
import { preserveNativeFailedWorkspace } from "./native-failed-workspace-recovery.js";
import { reconstructNativeWorkspace, validateReconstructedWorkspaceDispatch } from "./native-workspace-reconstruction.js";

describeEmbeddedPostgres("reconstruction after an intervening Stop's file hold changes hands", () => {
  const fixture = nativeRestartFixture();

  const orders = ["none", "one", "pass", "complete", "exhausted"] as const;
  async function repair(adoption: typeof orders[number]) {
    const { db, runId, issueId } = await fixture.seedRun(randomUUID());
    const { companyId, agentId } = fixture.current;
    const actorId = randomUUID(), actionId = randomUUID(), resultId = randomUUID(), assetId = randomUUID();
    const original = remotePreparedWorkspace(), cause = "native_workspace_sync_out_unrecoverable";
    const [issue] = await db.update(issues).set({ status: "blocked", executionRunId: null }).where(eq(issues.id, issueId)).returning();
    const [source] = await db.update(heartbeatRuns).set({ status: "failed", nativePhase: "terminal_failure", finishedAt: new Date(),
      runnerProfileJson: { nativeWorkspaceSync: original } }).where(eq(heartbeatRuns.id, runId)).returning();
    await db.insert(nativeRunResults).values({ companyId, issueId, runId, id: resultId, completionContractId: source.completionContractId!,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", resultId, failureCode: cause }).where(eq(nativeRunFinalizations.runId, runId));
    const lost = { id: original.leaseId, companyId, heartbeatRunId: runId, provider: "daytona", providerLeaseId: original.providerLeaseId };
    await db.insert(environmentLeases).values({ ...lost, issueId, status: "expired", releasedAt: new Date(), cleanupStatus: "success",
      metadata: { remoteExecutionTermination: remoteTerminationReceipt(lost, { providerLeaseId: lost.providerLeaseId, state: "destroyed" }) } });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      ownerType: "board", returnOwnerAgentId: agentId, cause, fingerprint: runId, evidence: { runId }, nextAction: "Recover files",
      status: "resolved", outcome: "restored", resolutionNote: "new_source_execution_path" });
    await db.insert(assets).values({ id: assetId, companyId, provider: "local", objectKey: assetId, contentType: "text/plain",
      byteSize: 100, sha256: "c".repeat(64), originalFilename: "baseline.txt" });
    const [attachment] = await db.insert(issueAttachments).values({ companyId, issueId, assetId }).returning();

    const stopped = remotePreparedWorkspace(), laterId = randomUUID();
    const [later] = await db.insert(heartbeatRuns).values({ id: laterId, companyId, agentId, issueId, nativeIssueId: issueId,
      scopeKind: "issue", runtimeMode: "native", status: "cancelled", nativePhase: "observed", finishedAt: new Date(),
      contextSnapshot: { issueId }, runnerProfileJson: { nativeWorkspaceSync: stopped },
      resultJson: { cancelledByActorType: "user", cancelledByUserId: actorId, nativeCancellation: {
        schema: "paperclip.native-cancellation.v1", runId: laterId, companyId, issueId, scope: "run", reasonCode: "cancellation_run_only",
        dispatchState: "acknowledged", dispatched: true, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID(),
      } } }).returning();
    await db.insert(nativeRunFinalizations).values({ runId: laterId, companyId, issueId, phase: "terminal_failure", failureCode: "native_retry_cancelled" });
    await db.insert(environmentLeases).values({ id: stopped.leaseId, companyId, issueId, heartbeatRunId: laterId, provider: "daytona",
      providerLeaseId: stopped.providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: stopped.remoteCwd } });
    await preserveNativeFailedWorkspace(db, later, { allowPreterminal: true });
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, stopped.leaseId));
    await settleStopOnlyCleanup(db, lease, { attemptId: String(lease.metadata?.pendingCleanupAttemptId),
      receipt: { providerLeaseId: stopped.providerLeaseId, state: "stopped" } });
    const readHold = async () => (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.fingerprint, `native-workspace:${laterId}`))))[0];
    const written = await readHold();
    const binding = { companyId, issueId, actionId: written.id, runId: laterId };
    if (adoption === "pass") await adoptHistoricalWorkspaceRecoveries(db);
    else if (adoption !== "none") await adoptSystemRecovery(db, binding);
    if (adoption === "complete" || adoption === "exhausted") {
      const scheduled = (await loadSystemRecovery(db, binding))!;
      const running = reserveSystemRecoveryAttempt(scheduled)!;
      expect(await updateSystemRecovery(db, binding, scheduled, running)).toBe(true);
      const next = adoption === "complete"
        ? { ...running, revision: running.revision + 1, phase: "reconcile_effects" as const, state: adoption, preservationOperationIds: [randomUUID()] }
        : failSystemRecovery(running, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
      expect(await updateSystemRecovery(db, binding, running, next)).toBe(true);
      expect((await loadSystemRecovery(db, binding))?.state).toBe(adoption);
    }
    const hold = await readHold();
    expect(hold).toMatchObject({ ownerType: adoption === "none" || adoption === "exhausted" ? "board" : "system", outcome: "blocked" });
    const decision = { runId: laterId, providerStopped: true as const, actionOutcome: "not_performed" as const,
      outcomeEvidence: "The operator stopped this run before any external effects.",
      workspaceRepairEvidence: "The stopped allocation was inspected and the original baseline is unchanged." };
    await validateExecutionReconciliation({ db, companyId, issueId, agentId, sourceRunId: laterId, decision, workspaceRepairOnly: true });
    await markExecutionReconciliation(db, hold, decision, actorId, undefined, { workspaceRepairOnly: true });
    const [repaired] = await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored" })
      .where(eq(issueRecoveryActions.id, hold.id)).returning();
    const request = { actionId, runId, expectedStatusVersion: issue.statusVersion, attachmentIds: [attachment.id],
      missingWork: "Unexported edits were lost; rebuild only from the verified baseline.", actionOutcome: "not_performed" as const,
      outcomeEvidence: "The execution receipt confirms no external changes were published.", acknowledgeLostWork: true as const };
    return { db, companyId, agentId, issueId, actorId, request, laterId, repaired, stopped };
  }

  it.each(orders)("pins the board repair and rechecks its digest at dispatch: adoption=%s", async adoption => {
    const f = await repair(adoption);
    const { db, companyId, issueId, agentId, request: { actionId, runId } } = f;
    await reconstructNativeWorkspace(f);
    const [successor] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, retryOfRunId: runId, status: "running",
      contextSnapshot: { issueId, previousRunId: runId, workspaceReconstructionActionId: actionId, recoveryActionId: actionId,
        source: "execution.reconciled", forceFreshSession: true } }).returning();
    const [recorded] = await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} ||
      jsonb_build_object('continuationRunId', ${successor.id}::text, 'continuationDelivery', 'delivered')` })
      .where(eq(issueRecoveryActions.id, actionId)).returning();
    expect(recorded.evidence.executionReconciliation).toMatchObject({ workspaceReconstruction: { interveningExecutions: [
      { runId: f.laterId, recoveryActionId: f.repaired.id, evidenceSha256: expect.stringMatching(/^[a-f0-9]{64}$/) },
    ] } });
    await validateReconstructedWorkspaceDispatch(db, successor);
    await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
      '{executionReconciliation,workspaceRepairEvidence}', '"A different repair cannot replace the recorded repair."'::jsonb)` })
      .where(eq(issueRecoveryActions.id, f.repaired.id));
    await expect(validateReconstructedWorkspaceDispatch(db, successor)).rejects.toThrow("lost workspace recovery changed");
  });

  it.each(["fingerprint", "cause", "adoption", "decision", "actor", "time", "repair", "stop"] as const)(
    "refuses an adopted hold with mismatched or missing %s", async field => {
      const f = await repair("one");
      const evidence = structuredClone(f.repaired.evidence);
      const decision = evidence.executionReconciliation as Record<string, unknown>;
      if (field === "adoption") (evidence.systemRecovery as Record<string, unknown>).sourceRunId = randomUUID();
      if (field === "decision") decision.runId = randomUUID();
      if (field === "actor") delete decision.actorId;
      if (field === "time") delete decision.recordedAt;
      if (field === "repair") delete decision.workspaceRepairEvidence;
      if (field === "stop") await f.db.update(environmentLeases).set({ metadata: {} }).where(eq(environmentLeases.id, f.stopped.leaseId));
      await f.db.update(issueRecoveryActions).set({ evidence,
        ...(field === "fingerprint" ? { fingerprint: `native-workspace:${randomUUID()}` } : {}),
        ...(field === "cause" ? { cause: "native_workspace_sync_out_unrecoverable" } : {}),
      }).where(eq(issueRecoveryActions.id, f.repaired.id));
      await expect(reconstructNativeWorkspace(f)).rejects.toThrow("lost workspace recovery changed");
    });
});

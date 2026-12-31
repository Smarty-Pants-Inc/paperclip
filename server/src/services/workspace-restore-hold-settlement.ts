import { and, desc, eq, gt, ne, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, workspaceOperations, type Db } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { retiredReusableLeasePredecessors } from "./environment-lease-handoff.js";
import { nativeWorkspaceExportPendingForLease } from "./native-runtime/native-workspace-finalization-state.js";
import { readNativeWorkspaceSyncReference } from "./native-runtime/native-workspace-sync.js";
import { hasConfirmedSandboxStopAndRetain } from "./sandbox-stop-and-retain.js";
import { completedWorkspaceRecoveryCondition } from "./workspace-recovery-receipt.js";
import { LEFT_FOR_TAKEN_PORT_KEY, LEGACY_WORKSPACE_RECOVERY_KEY, LEGACY_WORKSPACE_RECOVERY_SCHEMA, SETTLED_WORKSPACE_RESTORE_HOLD_KEY } from "./workspace-restore-recovery-state.js";

type Source = { companyId: string; issueId: string; runId: string; actionId: string };

/**
 * A restore hold stops a warm sandbox and changes its lease to
 * `retain_on_failure` only while its files are at risk. Once recovery has
 * saved them, return the sandbox to warm reuse so the next run resumes it
 * instead of paying a new allocation and a full workspace realize.
 *
 * Call inside the transaction that completes the recovery. Every guard is
 * checked again against the current row, and the policy write is a
 * compare-and-swap on the exact metadata that was checked. A hold that has not
 * settled, holds unsaved writer state, or has an ambiguous owner keeps its
 * protection. Returns the lease IDs returned to reuse.
 */
export async function settleRecoveredWorkspaceRestoreHolds(db: Db, input: Source,
  unchanged?: { leaseId: string; providerLeaseId: string; snapshotId: string }, lateStop = false): Promise<string[]> {
  const [run] = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  if (!run) return [];
  // A recovered workspace whose recorded disposition is `destroy` owes cleanup
  // (scheduleRecoveredWorkspaceCleanup), not reuse.
  const legacy = readNativeWorkspaceSyncReference(run.runnerProfileJson?.nativeWorkspaceSync);
  const remote = remoteWorkspaceRunReferenceSchema.safeParse(run.runnerProfileJson?.remoteWorkspace);
  const disposition = legacy?.resourceDisposition ?? (remote.success ? run.runnerProfileJson?.nativeResourceDisposition : undefined);
  if (disposition === "destroy") return [];
  // The hold settled only when this recovery is complete with saved files and
  // its own workspace_finalize receipt.
  const [action] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.id, input.actionId), lateStop ? savedBeforeItsStop(run.id) : completedWorkspaceRecoveryCondition(run.id))).limit(1);
  const operationIds = (action?.evidence.systemRecovery as { preservationOperationIds?: unknown } | undefined)?.preservationOperationIds;
  // Fork: a proved unchanged release in this transaction kept the committed
  // snapshot, so there is no export operation. Only the stopped sign-in
  // attempt's own lease can return, never an older hold or another task.
  if (unchanged) {
    if (!remote.success || remote.data.state !== "saved" || remote.data.snapshotId !== unchanged.snapshotId
      || remote.data.leaseId !== unchanged.leaseId || run.nativeIssueId !== input.issueId) return [];
    const { preTurnFailure } = await import("./native-runtime/pre-turn-session.js");
    const proof = await preTurnFailure(db, input);
    if (proof?.detail?.piSignInWait !== "await_remote_stop" || !("retiredLeases" in proof)) return [];
  } else if (!action || !Array.isArray(operationIds)) return [];
  // A failed attachment already rotated its predecessor's Runner out of the live
  // directory. Saving the workspace did not put it back. Leave the stopped lease
  // retired so the next box can take the verified publication instead.
  if (!unchanged && run.driverKind === "pi_rpc" && (run.errorCode === "native_continuation_requires_reconciliation" ||
    run.errorCode === "runner_ingress_startup_failed")) {
    const { missedRunnerSignIns, preTurnFailure, preTurnRetrySession, repeatedSignInMiss } = await import("./native-runtime/pre-turn-session.js");
    // A new conversation makes both starts in one run. That box stayed silent twice as well.
    const [own] = await db.select({ history: nativeRunFinalizations.recoveryHistory }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, run.id)));
    if (missedRunnerSignIns(own?.history) > 1) return [];
    const source = { ...input, agentId: run.agentId };
    const proof = await preTurnFailure(db, source);
    if (proof && "retiredLeases" in proof && proof.journal) {
      if (run.errorCode === "native_continuation_requires_reconciliation") return [];
      // A full save must honor the same second-miss limit as unchanged recovery.
      const writer = proof.detail?.piSignInWait === "await_remote_stop" && await preTurnRetrySession(db, source);
      if (writer && await repeatedSignInMiss(db, source, writer)) return [];
    }
  }
  const leases = await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, run.id),
    eq(environmentLeases.leasePolicy, "retain_on_failure"), eq(environmentLeases.status, "released"),
    sql`${environmentLeases.metadata}->${LEGACY_WORKSPACE_RECOVERY_KEY}->>'schema' = ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}`,
    sql`${environmentLeases.metadata}->${LEGACY_WORKSPACE_RECOVERY_KEY}->>'runId' = ${run.id}`));
  const restored: string[] = [];
  for (const lease of leases) {
    const marker = lease.metadata![LEGACY_WORKSPACE_RECOVERY_KEY] as Record<string, unknown>;
    // Only a hold over a reusable sandbox returns to reuse. Rows saved before
    // the marker recorded the original policy prove it by their reuse scope,
    // which only a `reuse_by_environment` acquisition writes.
    const original = marker.originalLeasePolicy
      ?? (isRecord(lease.metadata?.reusableSandboxLease) ? "reuse_by_environment" : undefined);
    if (original !== "reuse_by_environment" || !lease.provider || !lease.providerLeaseId) continue;
    // Fork: the task met a taken port there twice, and the sandbox is proven to hold nothing that is not saved.
    if (lease.metadata?.[LEFT_FOR_TAKEN_PORT_KEY] != null) continue;
    // The stop that the hold required is confirmed and nothing is reopening it.
    if (!hasConfirmedSandboxStopAndRetain(lease)) continue;
    // These files were saved by this recovery, from this exact allocation.
    if (unchanged && (marker.originalLeasePolicy !== "reuse_by_environment" || lease.issueId !== input.issueId
      || lease.id !== unchanged.leaseId || lease.providerLeaseId !== unchanged.providerLeaseId)) continue;
    const [saved] = unchanged ? [] : await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
      eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.heartbeatRunId, run.id),
      eq(workspaceOperations.status, "succeeded"),
      sql`${workspaceOperations.id}::text in (select jsonb_array_elements_text(${JSON.stringify(operationIds)}::jsonb))`,
      sql`${workspaceOperations.metadata}->>'leaseId' = ${lease.id}`,
      sql`${workspaceOperations.metadata}->>'providerLeaseId' = ${lease.providerLeaseId}`)).limit(1);
    if (!unchanged && !saved) continue;
    // No unsaved writer or pending native export may remain on the allocation.
    // Fork: a folder of this task that was given up there earlier only keeps the sandbox from being destroyed. Nothing is destroyed here:
    // the sandbox goes back to the use it had before this hold, and whoever would destroy it asks again.
    if (await nativeWorkspaceExportPendingForLease(db, lease, { destructive: false })) continue;
    // A single verified owner chain: any other live owner keeps the hold.
    const history = await db.select().from(environmentLeases).where(and(ne(environmentLeases.id, lease.id),
      eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId)));
    if (!retiredReusableLeasePredecessors(lease, history)) continue;
    const { [LEGACY_WORKSPACE_RECOVERY_KEY]: _held, ...metadata } = lease.metadata!;
    const [updated] = await db.update(environmentLeases).set({ leasePolicy: "reuse_by_environment", updatedAt: new Date(),
      metadata: { ...metadata, [SETTLED_WORKSPACE_RESTORE_HOLD_KEY]: { ...marker, actionId: input.actionId,
        ...(unchanged ? { snapshotId: unchanged.snapshotId } : { snapshotOperationId: saved!.id }),
        restoredLeasePolicy: "reuse_by_environment", settledAt: new Date().toISOString() } },
    }).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, lease.id),
      eq(environmentLeases.heartbeatRunId, run.id), eq(environmentLeases.leasePolicy, "retain_on_failure"),
      eq(environmentLeases.status, "released"), sql`${environmentLeases.metadata} = ${JSON.stringify(lease.metadata)}::jsonb`,
    )).returning({ id: environmentLeases.id });
    if (updated) restored.push(updated.id);
  }
  return restored;
}

/** Fork: the files are saved, and nothing completes this recovery with its last stop any more: it is complete without it (stop-owed-after-save.fork.ts),
 * or the task went on in the meantime, and then it can never say so. Its operations are checked one by one, as for a completed one. */
function savedBeforeItsStop(runId: string) {
  return or(completedWorkspaceRecoveryCondition(runId), and(eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,sourceRunId}' = ${runId}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuationSettlement,sourceRunId}' = ${runId}`));
}

/**
 * Fork: the stop of a held sandbox can be confirmed after its files counted as saved (every wait is bounded, the provider's answer is not). So
 * whoever comes last lifts the hold: the receipt of the stop, or the decision to go on. Both hold this lease row while they look. The next start,
 * which waits for that stop a little, then gets this sandbox back. When one has already taken another sandbox, the task stays there, and this one
 * stays held.
 */
export async function settleRestoreHoldsAfterLateStop(db: Db, input: { companyId: string; runId: string }): Promise<string[]> {
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.heartbeatRunId, input.runId), eq(environmentLeases.leasePolicy, "retain_on_failure"))).for("update");
  if (!leases.some(lease => lease.status === "released" && isRecord(lease.metadata?.[LEGACY_WORKSPACE_RECOVERY_KEY]))) return [];
  for (const lease of leases) {
    if (!lease.providerLeaseId) return [];
    const [other] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId),
      lease.executionWorkspaceId ? eq(environmentLeases.executionWorkspaceId, lease.executionWorkspaceId) : eq(environmentLeases.issueId, lease.issueId!),
      gt(environmentLeases.createdAt, lease.createdAt), ne(environmentLeases.providerLeaseId, lease.providerLeaseId))).limit(1);
    if (other) return [];
  }
  const [action] = await db.select({ id: issueRecoveryActions.id, issueId: issueRecoveryActions.sourceIssueId }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.fingerprint, `native-workspace:${input.runId}`),
    savedBeforeItsStop(input.runId))).orderBy(desc(issueRecoveryActions.createdAt)).limit(1);
  return action ? settleRecoveredWorkspaceRestoreHolds(db, { ...input, issueId: action.issueId, actionId: action.id }, undefined, true) : [];
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

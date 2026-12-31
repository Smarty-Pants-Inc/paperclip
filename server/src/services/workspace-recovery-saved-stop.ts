import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues, workspaceOperations, type Db } from "@paperclipai/db";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import type { saveRemoteWorkspace } from "./remote-workspaces.js";
import { hasConfirmedSandboxStopAndRetain, readStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { updateSystemRecovery } from "./system-recovery.js";
import { failSystemRecovery, SystemRecoveryFailure, type SystemRecoveryState } from "./system-recovery-state.js";
import type { inspectWorkspaceRecoverySource, WorkspaceRecoverySourceIdentity } from "./workspace-recovery-source.js";

type SavedStop = NonNullable<SystemRecoveryState["savedStop"]>;
type Source = Awaited<ReturnType<typeof inspectWorkspaceRecoverySource>>["sources"][number];

// The cleanup receipt wakes this queue. The request id, not the ordering of two
// servers' clocks, distinguishes this stop from the one before the repair open.
export function savedStopReceipt() {
  const recovery = sql`(${issueRecoveryActions.evidence}->'systemRecovery')`;
  return sql`(${recovery}->>'state' = 'awaiting_evidence' and ${recovery} ? 'savedStop'
    and exists (select 1 from environment_leases l where l.company_id = ${heartbeatRuns.companyId}
      and l.heartbeat_run_id = ${heartbeatRuns.id} and l.issue_id = ${issueRecoveryActions.sourceIssueId}
      and l.id::text = ${recovery}#>>'{savedStop,leaseId}' and l.status = 'released'
      and l.metadata#>>'{sandboxStopAndRetainReceipt,requestId}' = ${recovery}#>>'{savedStop,requestId}'))`;
}

type Capture = Awaited<ReturnType<typeof saveRemoteWorkspace>>;

export async function recordRemoteRecovery(db: Db, input: WorkspaceRecoverySourceIdentity, source: Source, saved: Capture) {
  const { lease, remoteReference: ref } = source;
  const [existing] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.heartbeatRunId, input.runId),
    eq(workspaceOperations.phase, "workspace_recovery"), eq(workspaceOperations.status, "succeeded"),
    sql`${workspaceOperations.metadata}->>'leaseId' = ${lease.id}`,
    sql`${workspaceOperations.metadata}->>'snapshotId' = ${saved.snapshotId}`,
    sql`${workspaceOperations.metadata}->>'recoveryActionId' = ${input.actionId}`,
  )).limit(1);
  if (existing) return existing.id;
  // Fork: the insert alone locks the folder, then the run, then the task. Everybody else takes them the other way round, so it could fall in a deadlock.
  const [operation] = await db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("key share");
    await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).for("key share");
    return tx.insert(workspaceOperations).values({ companyId: input.companyId,
      issueId: input.issueId, heartbeatRunId: input.runId, executionWorkspaceId: ref!.workspaceId,
      phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(), metadata: {
        recoveryActionId: input.actionId, leaseId: lease.id, providerLeaseId: lease.providerLeaseId,
        snapshotId: saved.snapshotId, generation: saved.generation, sha256: saved.sha256,
        storage: "remote_workspace", epoch: ref!.epoch,
      } }).returning({ id: workspaceOperations.id });
  });
  return operation!.id;
}

/** Commit the handoff before dispatch. An older worker sees a normal evidence
 * wait due only at expiry, not another export or an agent-stop rearm. */
export async function bookSavedStop(db: Db, input: WorkspaceRecoverySourceIdentity, current: SystemRecoveryState,
  source: Source, lease: Source["lease"], token: string, capture: Capture, proof: SavedStop["proof"]) {
  const intent = readStopOnlyCleanup(lease);
  if (!intent) throw new SystemRecoveryFailure("snapshot_verification_failed", "service_required");
  const now = Date.now();
  const wait = failSystemRecovery(current, new SystemRecoveryFailure("effect_unresolved", "recheck_evidence"), {
    now, cause: { label: "saved_stop_pending", code: null, status: null },
  });
  const until = Math.min(wait.deadlineAt!, now + 5 * 60_000);
  return writeEnvironmentCleanup(db, async tx => {
    const operationId = await recordRemoteRecovery(tx, input, source, capture);
    const next: SystemRecoveryState = { ...wait, phase: "reconcile_effects", state: "awaiting_evidence",
      nextAttemptAt: until, deadlineAt: until, savedStop: { leaseId: lease.id, requestId: intent.requestId, operationId, proof },
      preservationOperationIds: [...new Set([...current.preservationOperationIds, operationId])] };
    // The long export claim is no longer needed. Leave time for the one stop RPC
    // (at most a minute), then let cleanup take over even if this server died.
    const [pending] = await tx.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{sandboxStopAndRetain,savedWorkspace}', 'true'::jsonb) || ${JSON.stringify({ pendingCleanupLeaseExpiresAtMs: now + 65_000 })}::jsonb` })
      .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.runId),
        eq(environmentLeases.id, lease.id), eq(environmentLeases.status, "pending_cleanup"),
        sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${token}`,
        sql`${environmentLeases.metadata}->'sandboxStopAndRetain' = ${JSON.stringify(lease.metadata!.sandboxStopAndRetain)}::jsonb`)).returning();
    if (!pending || !await updateSystemRecovery(tx, input, current, next)) throw new Error("workspace_recovery_generation_changed");
    return { pending, next };
  }, { companyId: input.companyId, runId: input.runId });
}

/** A wake is not proof. Recheck the actual source, stop, and committed bytes
 * before skipping a physical open, including when another server saved them. */
export async function checkSavedStop(db: Db, input: WorkspaceRecoverySourceIdentity, current: SystemRecoveryState, source: Source) {
  const saved = current.savedStop!, { lease, remoteReference: ref } = source;
  if (lease.status !== "released" || lease.id !== saved.leaseId ||
      (lease.metadata?.sandboxStopAndRetainReceipt as { requestId?: unknown })?.requestId !== saved.requestId) return false;
  if (!hasConfirmedSandboxStopAndRetain(lease)) throw new SystemRecoveryFailure("snapshot_verification_failed", "service_required");
  const provisional = saved.proof === "needs_recapture";
  if (!ref?.snapshotId || ref.state !== (provisional ? "prepared" : "saved") || !current.preservationOperationIds.includes(saved.operationId))
    throw new SystemRecoveryFailure("snapshot_verification_failed", "service_required");
  const [operation] = await db.select({ metadata: workspaceOperations.metadata, sha256: executionWorkspaceSnapshots.sha256,
    generation: executionWorkspaceSnapshots.generation }).from(workspaceOperations).innerJoin(executionWorkspaceSnapshots, and(
      eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, ref.workspaceId),
      eq(executionWorkspaceSnapshots.id, ref.snapshotId), eq(executionWorkspaceSnapshots.status, "committed")))
    .where(and(eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.issueId, input.issueId),
      eq(workspaceOperations.heartbeatRunId, input.runId), eq(workspaceOperations.executionWorkspaceId, ref.workspaceId),
      eq(workspaceOperations.id, saved.operationId), eq(workspaceOperations.phase, "workspace_recovery"), eq(workspaceOperations.status, "succeeded")));
  const receipt = operation?.metadata;
  if (!operation?.sha256 || receipt?.storage !== "remote_workspace" || receipt.recoveryActionId !== input.actionId ||
      receipt.leaseId !== lease.id || receipt.providerLeaseId !== lease.providerLeaseId || receipt.epoch !== ref.epoch ||
      receipt.snapshotId !== ref.snapshotId || receipt.sha256 !== operation.sha256 || receipt.generation !== operation.generation)
    throw new SystemRecoveryFailure("snapshot_verification_failed", "service_required");
  return true;
}

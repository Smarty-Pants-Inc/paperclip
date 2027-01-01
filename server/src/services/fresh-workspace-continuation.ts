import { NATIVE_TURN_START_REFUSED } from "./native-runtime/native-turn-start-refusal.js";
import { startCouldNotReadSave } from "./native-runtime/unread-saved-conversation.fork.js";
import { retryGoesOnWithout } from "./remote-workspace-missing-save-reason.fork.js";
import { throwIfRepositoryUnavailable } from "@paperclipai/adapter-utils/server-git";
import { lstat, realpath } from "node:fs/promises";
import path from "node:path";
import { and, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, environmentLeases, environments, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issues, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, workspaceOperations, type Db } from "@paperclipai/db";
import { verifiedWorkspaceRepairReceipt } from "./workspace-recovery-receipt.js";
import { persistActivity } from "./activity-log.js";
import { logger } from "../middleware/logger.js";
import { readSystemRecovery, SYSTEM_RECOVERY_WINDOW_MS } from "./system-recovery-state.js";
import { readTaskRetryIntent } from "./task-retry.js";
import { carriesPersonsRetry } from "./saved-conversation-refused.fork.js";
import { SAVE_NEVER_OPENS, SAVE_REFUSED_AGAIN } from "./last-save-notice.fork.js";
import { z } from "zod";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { hasPendingRunCleanup } from "./execution-blocker.js";
import { REMOTE_WORKSPACE_RESTORE_FAILED_CODE } from "./remote-workspace-transport.js";
import { toExecutionWorkspace } from "./execution-workspaces.js";
import { workspaceGitOperationScheduler } from "./workspace-git-operation-scheduler.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";
import { isBoundIsolatedTaskDirectory } from "./isolated-task-directory.js";
import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { readFailedPreparationSettlement } from "./failed-preparation-settlement.js";
import { taskRetryRunAncestry } from "./recovery-run-ancestry.js";
import { parseNativeExecutionInput } from "../vendor/paperclip-runner/index.js";
import { nativeExecutionUsesTaskWorkspace } from "./heartbeat/external-provider.js";
import { preparePluginWorkspace, type WorkspaceWorkers } from "./plugin-workspaces.js";
import { findWorkspaceProviderFailure } from "./workspace-provider-failure.js";
import { conflict } from "../errors.js";
import { pendingFailedWriterCapture } from "./native-runtime/native-failed-workspace-recovery.js";
import { readFreshContinuationReadiness, runRefusedBackup } from "./fresh-continuation-fallback.js";
import { hasRecoveredCleanupStopReceipt, hasRemoteTerminationReceipt, resolveRemoteTerminationLease } from "./remote-execution-termination.js";
import { isAbandonedPreparedRemoteWorkspace } from "./remote-workspace-abandoned-preparation.js";
import { failedRunWorkspaceHoldRefusesStart } from "./remote-workspace-writer-hold.js";

export type ContinuationReadiness =
  | { mode: "resume_preserved_workspace"; preservationReceiptId: string }
  | { mode: "reuse_current_workspace"; retryIntentId: string; sourceRunId: string; workspaceId: string; cwd: string }
  | { mode: "resume_stopped_native_workspace"; retryIntentId: string; sourceRunId: string; workspaceId: string; cwd: string }
  | { mode: "reuse_issue_workspace"; retryIntentId: string; sourceRunId: string; workspaceId: string; cwd: string | null;
      /** `savedRemoteWorkspaceForRetry` answered "stay": the reservation asks it again under its locks. */
      savedRemoteWorkspace?: { seen: SeenSave | null } }
  | { mode: "fresh_isolated_workspace"; retryIntentId: string; sourceRunId: string; retainedSourceIds: string[];
      /** What the store said about the task's own save when `savedRemoteWorkspaceForRetry` answered "leave". */
      seenSave?: SeenSave | null };
/** Workspace selections a Retry receipt records and its continuation can carry. */
export const freshReadinessSchema = z.discriminatedUnion("mode", [z.object({
  mode: z.literal("fresh_isolated_workspace"), retryIntentId: z.string().uuid(),
  sourceRunId: z.string().uuid(), retainedSourceIds: z.array(z.string().uuid()),
}), z.object({
  mode: z.literal("reuse_issue_workspace"), retryIntentId: z.string().uuid(),
  sourceRunId: z.string().uuid(), workspaceId: z.string().uuid(), cwd: z.string().min(1).nullable(),
})]);

const workspaceExportCauses = ["native_workspace_sync_out_unrecoverable", "native_workspace_sync_out_retry_exhausted"];
const terminalRunStatuses = ["failed", "cancelled", "timed_out", "succeeded", "interrupted"];
const reusableWorkspaceStatuses = ["active", "idle", "in_review"];
// Admission can hold the issue lock. All holds share one probe per workspace,
// and that probe has one short wall-clock budget, including scheduler queueing.
const RETAINED_WORKSPACE_GIT_BUDGET_MS = 5_000;
const processStartedAt = new Date(Date.now() - process.uptime() * 1_000);

/** Why another writer may still hold the workspace, or null. The successor's
 * own claims do not count. A restart orphan is ignored only when all of these
 * hold: the stopped source owns it, it started before that source settled, and
 * it started before this server process, so this process cannot be running it.
 * Operations with no run, of another run, or from this process still block. */
export async function workspaceHasOtherWriter(db: Db, input: {
  companyId: string; workspaceId: string; successorRunId: string;
  stoppedSource?: { id: string; finishedAt: Date | null } | null;
}) {
  const [lease] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.executionWorkspaceId, input.workspaceId),
    or(isNull(environmentLeases.heartbeatRunId), ne(environmentLeases.heartbeatRunId, input.successorRunId)),
    or(isNull(environmentLeases.releasedAt), inArray(environmentLeases.status, ["active", "pending_cleanup"]),
      eq(environmentLeases.cleanupStatus, "failed")),
  )).limit(1);
  const source = input.stoppedSource?.finishedAt ? input.stoppedSource : null;
  const [operation] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.executionWorkspaceId, input.workspaceId),
    eq(workspaceOperations.status, "running"),
    or(isNull(workspaceOperations.heartbeatRunId), ne(workspaceOperations.heartbeatRunId, input.successorRunId)),
    // coalesce keeps an operation with no run: NULL = id must not hide it.
    source ? sql`not coalesce(${workspaceOperations.heartbeatRunId} = ${source.id}
      and ${workspaceOperations.startedAt} <= ${source.finishedAt!.toISOString()}::timestamptz
      and ${workspaceOperations.startedAt} < ${processStartedAt.toISOString()}::timestamptz, false)` : undefined,
  )).limit(1);
  return lease ? "lease_held" as const : operation ? "operation_running" as const : null;
}

/** A task-owned Git workspace must read cleanly from its own root. A broken
 * worktree link must not resolve to an enclosing repository. */
export async function readableOwnGitRoot(workspace: typeof executionWorkspaces.$inferSelect, real: string) {
  const marker = await lstat(path.join(real, ".git")).catch(() => null);
  if (!marker && workspace.providerType !== "git_worktree") return true;
  const signal = AbortSignal.timeout(RETAINED_WORKSPACE_GIT_BUDGET_MS);
  const scan = (args: string[], operation: string) => workspaceGitOperationScheduler.run({
    workspacePath: real, args, operation, cacheTtlMs: 0, bypassSingleFlight: true, signal,
    timeoutMs: RETAINED_WORKSPACE_GIT_BUDGET_MS, fairnessKeys: [`company:${workspace.companyId}`, `workspace:${workspace.id}`],
  });
  try {
    const root = (await scan(["rev-parse", "--show-toplevel"], "retry.retained_workspace_root")).stdout.trim();
    if (!root || await realpath(root).catch(() => null) !== real) return false;
    await scan(["--no-optional-locks", "status", "--porcelain=v1", "--untracked-files=no"], "retry.retained_workspace_status");
    return true;
  } catch (error) {
    throwIfRepositoryUnavailable(error);
    return false;
  }
}

/** Whether a workspace row is the task's own local directory, outside remote
 * storage authority and not closed. Shared by reuse and the prior-files hint. */
export function isTaskOwnedLocalWorkspace(workspace: typeof executionWorkspaces.$inferSelect, issueId: string) {
  return Boolean(workspace.cwd) && workspace.sourceIssueId === issueId && workspace.mode !== "shared_workspace" &&
    reusableWorkspaceStatuses.includes(workspace.status) && ["local_fs", "git_worktree"].includes(workspace.providerType) &&
    (workspace.metadata?.remoteWorkspace ?? null) === null;
}

/** A recovery generation that is scheduled or running may still export or
 * repair the source tree. A settled projection is only status text. */
/** Workspace-export failures and restore repairs keep their own repair path;
 * their directory is neither reused nor offered as a recovery source. */
export function sourceNeedsWorkspaceRepair(cause: string | null, resultJson: Record<string, unknown> | null) {
  return Boolean((cause && workspaceExportCauses.includes(cause)) || resultJson?.workspaceRestoreFailure ||
    hasRequiredWorkspaceRecovery(resultJson));
}

export function recoveryGenerationSettled(evidence: Record<string, unknown> | null, sourceRunId: string) {
  if (evidence?.systemRecovery === undefined) return true;
  const recovery = readSystemRecovery(evidence);
  return Boolean(recovery && recovery.sourceRunId === sourceRunId && ["complete", "exhausted"].includes(recovery.state));
}

// Fork: moved out of the query below, unchanged, because two queries ask it. The last save of the task's folder is this task's.
const publishedByTask = sql<boolean>`exists (select 1 from execution_workspace_snapshots s join ${workspaceOperations} o
  on o.id = s.source_operation_id and o.company_id = s.company_id and o.execution_workspace_id = s.execution_workspace_id
  where s.company_id = ${issues.companyId} and s.execution_workspace_id = ${executionWorkspaces.id}
  and s.id::text = ${executionWorkspaces.metadata}#>>'{remoteWorkspace,snapshotId}' and s.status = 'committed'
  and o.status = 'succeeded' and o.issue_id = ${issues.id})`;

/** R2: a Retry that would otherwise start a fresh attempt keeps the task's own
 * local workspace when that is provably safe, so uncommitted files and Git
 * history stay with the task. Admission has already proven that the source
 * executor stopped. This adds the workspace facts: it is the one local
 * directory the source used, still bound to and owned by this task, with no
 * other lease, running operation, unsettled recovery generation, export
 * obligation or remote owner, and its Git state can still be read. Otherwise
 * the caller keeps the fresh isolated attempt and the directory stays untouched.
 * Pass one `gitProbes` map when checking several holds for the same run. */
export async function retainedIssueWorkspaceForRetry(db: Db, input: {
  companyId: string; issueId: string; agentId: string; successorRunId: string; cause: string | null;
  source: Pick<typeof heartbeatRuns.$inferSelect, "id" | "resultJson" | "status" | "finishedAt" | "controllerLeaseExpiresAt">;
  evidence: Record<string, unknown> | null; gitProbes?: Map<string, Promise<boolean>>;
  verifyProviderWorkspace?: (workspace: typeof executionWorkspaces.$inferSelect) => Promise<boolean>;
  sourceRetryIntentId?: unknown;
}): Promise<{ id: string; cwd: string | null } | null> {
  const keepFresh = (reason: string) => {
    logger.info({ companyId: input.companyId, issueId: input.issueId, sourceRunId: input.source.id,
      successorRunId: input.successorRunId, reason }, "Retry keeps a fresh attempt; the task workspace is not reusable");
    return null;
  };
  if (!recoveryGenerationSettled(input.evidence, input.source.id)) return keepFresh("recovery_generation_unsettled");
  if (!terminalRunStatuses.includes(input.source.status) || !input.source.finishedAt ||
      adapterExecutionControls.has(input.source.id) ||
      (input.source.controllerLeaseExpiresAt && input.source.controllerLeaseExpiresAt > new Date())) return keepFresh("source_not_settled");
  if (sourceNeedsWorkspaceRepair(input.cause, input.source.resultJson)) return keepFresh("workspace_repair_required");
  // Remote storage: Retry continues the task's own workspace at its next epoch, as a
  // person's message does. Preparation keeps the saved root when the sandbox that holds it
  // resumes; otherwise it restores the last committed save into a root on the new sandbox.
  // Only a clean save that this task published, on a workspace no other task is bound to,
  // qualifies; anything else keeps today's fresh attempt.
  const [remote] = await db.select({ workspace: executionWorkspaces,
    reference: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'`,
    nativeSync: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync'`,
    pendingSelection: issues.workspacePendingSelection,
    headOwned: publishedByTask,
    otherBinding: sql<boolean>`exists (select 1 from ${issues} other where other.company_id = ${issues.companyId}
      and other.execution_workspace_id = ${executionWorkspaces.id} and other.id <> ${issues.id})` }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId),
      eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issues.companyId), eq(heartbeatRuns.id, input.source.id),
      eq(heartbeatRuns.agentId, input.agentId)))
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId), eq(issues.assigneeAgentId, input.agentId))).limit(1);
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(remote?.reference);
  // Fork: a failed lease acquisition reserved the clean folder but never
  // reached preparation. A person's Retry takes the same committed folder
  // as the scheduled retry, not a fresh empty workspace.
  const reservation = remote && !reference.success && remote.reference == null ? readRemoteWorkspaceAuthority(remote.workspace.metadata) : null;
  let missedLease = false;
  if (reservation?.location && !reservation.dirty && reservation.writerRunId === input.source.id && remote.headOwned) {
    const { preTurnFailure } = await import("./native-runtime/pre-turn-session.js");
    const failed = await preTurnFailure(db, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId, runId: input.source.id });
    const pin = failed?.contextSnapshot?.preTurnRetrySession as Record<string, unknown> | undefined;
    if (failed?.mode === "legacy" && pin?.receivingRunId === input.source.id && pin.driverKind === "pi_rpc") {
      const [held] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
        eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.issueId, input.issueId),
        eq(environmentLeases.executionWorkspaceId, remote.workspace.id), eq(environmentLeases.providerLeaseId, reservation.location.providerLeaseId),
        eq(environmentLeases.status, "released"), sql`${environmentLeases.metadata}#>>'{replaceBeforeReuse,predecessorRunId}' = ${pin.lastRunId}`)).limit(1);
      missedLease = !!held;
    }
  }
  if (remote && (reference.success || missedLease)) {
    const { workspace } = remote;
    // A workspace choice queued for the next admission applies after this decision; keep stock's fresh attempt.
    if (remote.pendingSelection) return keepFresh("remote_workspace_selection_pending");
    if (remote.nativeSync !== null && remote.nativeSync !== undefined) return keepFresh("remote_workspace_mixed_profile");
    const authority = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!authority?.snapshotId) return keepFresh("remote_workspace_has_no_save");
    if (authority.dirty || (authority.writerRunId && !missedLease)) return keepFresh("remote_workspace_unsaved");
    if ((reference.success && reference.data.workspaceId !== workspace.id) || workspace.sourceIssueId !== input.issueId
      || (workspace.mode === "shared_workspace" && workspace.projectWorkspaceId)
      || !reusableWorkspaceStatuses.includes(workspace.status)
      || !remote.headOwned || remote.otherBinding) return keepFresh("remote_workspace_not_task_owned");
    return { id: workspace.id, cwd: workspace.cwd };
  }
  const leases = await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, input.source.id),
  ));
  if (leases.some(lease => !lease.releasedAt || lease.cleanupStatus === "failed" || !lease.executionWorkspaceId))
    return keepFresh("source_lease_not_released");
  const sourceWorkspaceIds = new Set(leases.map(lease => lease.executionWorkspaceId));
  const [bound] = await db.select({ workspace: executionWorkspaces }).from(issues).innerJoin(executionWorkspaces, and(
    eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId),
  )).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId),
    eq(issues.assigneeAgentId, input.agentId))).limit(1);
  const workspace = bound?.workspace;
  if (!workspace || workspace.sourceIssueId !== input.issueId || workspace.mode === "shared_workspace" ||
      !reusableWorkspaceStatuses.includes(workspace.status)) return keepFresh("workspace_not_task_owned");
  const verifyProvider = workspace.providerType === "plugin" ? input.verifyProviderWorkspace : undefined;
  const fresh = workspace.metadata?.workspaceProviderFresh as { attemptId?: unknown } | undefined;
  const reservedBySource = verifyProvider && !leases.length &&
    (workspace.metadata?.workspaceProviderReservationRunId === input.source.id ||
      (typeof input.sourceRetryIntentId === "string" && fresh?.attemptId === input.sourceRetryIntentId));
  if (!reservedBySource && (sourceWorkspaceIds.size !== 1 || !sourceWorkspaceIds.has(workspace.id)))
    return keepFresh("binding_not_source_workspace");
  if (!verifyProvider && (leases.some(lease => lease.provider !== "local") ||
      !isTaskOwnedLocalWorkspace(workspace, input.issueId) || !workspace.cwd))
    return keepFresh("workspace_not_task_owned_local");
  const writer = await workspaceHasOtherWriter(db, { companyId: input.companyId, workspaceId: workspace.id,
    successorRunId: input.successorRunId, stoppedSource: input.source });
  if (writer) return keepFresh(writer);
  if (verifyProvider) {
    if (!await verifyProvider(workspace)) return keepFresh("provider_workspace_unverified");
    return { id: workspace.id, cwd: workspace.cwd };
  }
  // The directory must still be the recorded one, not a replacement link.
  const cwd = workspace.cwd;
  if (!cwd) return keepFresh("directory_missing");
  const stat = await lstat(cwd).catch(() => null);
  const real = stat?.isDirectory() && !stat.isSymbolicLink() ? await realpath(cwd).catch(() => null) : null;
  if (!real) return keepFresh("directory_missing");
  let probe = input.gitProbes?.get(real);
  if (!probe) {
    probe = readableOwnGitRoot(workspace, real);
    input.gitProbes?.set(real, probe);
  }
  if (!await probe) return keepFresh("git_unreadable");
  return { id: workspace.id, cwd: workspace.cwd };
}

type SavedRemoteWorkspace = { id: string; cwd: string | null; snapshotId: string };
export type SavedRemoteWorkspaceAnswer =
  | { answer: "stay" | "wait"; workspace: SavedRemoteWorkspace }
  /** `workspace` is set when the bound workspace holds a committed save that this Retry would leave behind. */
  | { answer: "leave"; reason: string; workspace: SavedRemoteWorkspace | null };

/** The rule for a Retry of a task whose files live in a sandbox, when nothing before it chose the task's own folder
 * (`ownSavedRemoteWorkspace`, `retainedOpening`). `stay`: the workspace the task is bound to holds
 * the task's own clean save, so the Retry goes on in it. `wait`: a failed writer's files are still being saved there, or
 * the stopped run or a recovery that used this workspace is not done with it.
 * `leave`: the earlier decision stands. It looks at the bound workspace, never at the attempt, so a stopped run that
 * was refused before it recorded any workspace does not hide the save. Old restore or export marks do not count: they
 * say that a run once owed files, and a clean workspace owes none. The caller asks before it prepares, and
 * `reserveRemoteWorkspace` asks again under its locks. It only reads the database. Null: the task has no remote workspace. */
export async function savedRemoteWorkspaceForRetry(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; runId: string; sourceRunId: string;
  /** What `lookAtOwnSave` said before the task was locked. A save made since then counts as there. */
  seen: SeenSave | null;
}): Promise<SavedRemoteWorkspaceAnswer | null> {
  const [bound] = await db.select({ workspace: executionWorkspaces, pendingSelection: issues.workspacePendingSelection,
    headOwned: publishedByTask,
    otherBinding: sql<boolean>`exists (select 1 from ${issues} other where other.company_id = ${issues.companyId}
      and other.execution_workspace_id = ${executionWorkspaces.id} and other.id <> ${issues.id})` }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId),
      eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId),
      eq(issues.assigneeAgentId, input.agentId))).limit(1);
  const authority = readRemoteWorkspaceAuthority(bound?.workspace.metadata);
  if (!bound || !authority) return null;
  const { workspace } = bound;
  const saved = authority.snapshotId ? { id: workspace.id, cwd: workspace.cwd, snapshotId: authority.snapshotId } : null;
  const leave = (reason: string): SavedRemoteWorkspaceAnswer => ({ answer: "leave", reason, workspace: saved });
  if (!saved) return leave("no_save");
  if (input.seen?.snapshotId === saved.snapshotId && !input.seen.stored) return leave(input.seen.refusedAgain ? SAVE_REFUSED_AGAIN : SAVE_NEVER_OPENS);
  if (bound.pendingSelection) return leave("workspace_selection_pending");
  if (workspace.sourceIssueId !== input.issueId || !reusableWorkspaceStatuses.includes(workspace.status)
    || (workspace.mode === "shared_workspace" && workspace.projectWorkspaceId) || bound.otherBinding) return leave("workspace_not_task_owned");
  if (!bound.headOwned) return leave("save_not_task_owned");
  // Only a sandbox release records the stop that a Retry in the same workspace waits for. SSH does not.
  const [environment] = await db.select({ driver: environments.driver }).from(environments).where(authority.location
    ? eq(environments.id, authority.location.environmentId)
    : sql`${environments.id} = (select l.environment_id from ${environmentLeases} l where l.company_id = ${input.companyId}
        and l.execution_workspace_id = ${workspace.id} order by l.acquired_at desc limit 1)`).limit(1);
  if (environment?.driver !== "sandbox") return leave("not_a_sandbox");
  const [source] = await db.select({
    unsafeArchive: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->>'workspaceRestoreFailure' = 'restore_unsafe_archive', false)
      or exists (select 1 from ${issueRecoveryActions} a where a.company_id = ${input.companyId} and a.source_issue_id = ${input.issueId}
        and a.evidence->>'runId' = ${input.sourceRunId} and a.evidence->>'workspaceRestoreFailure' = 'restore_unsafe_archive')`,
    reference: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'`,
    nativeSync: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync'`,
    contextWorkspaceId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'executionWorkspaceId'`,
    finishedAt: heartbeatRuns.finishedAt, controllerLeaseExpiresAt: heartbeatRuns.controllerLeaseExpiresAt,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.sourceRunId),
    eq(heartbeatRuns.agentId, input.agentId))).limit(1);
  if (!source) return leave("stopped_run_changed");
  if (source.unsafeArchive) return leave("unsafe_archive");
  // Every workspace the stopped run did record is this one. Having recorded none is fine: a run writes the link
  // together with the "not clean" mark, before its agent's first turn.
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(source.reference);
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.heartbeatRunId, input.sourceRunId)));
  if ((source.nativeSync ?? null) !== null || ((source.reference ?? null) !== null
      && (!reference.success || reference.data.workspaceId !== workspace.id))
    || (source.contextWorkspaceId !== null && source.contextWorkspaceId !== workspace.id)
    || leases.some(lease => lease.provider === "local" || (lease.executionWorkspaceId !== null && lease.executionWorkspaceId !== workspace.id)))
    return leave("stopped_run_used_another_workspace");
  const writerRunId = authority.writerRunId;
  if (writerRunId === input.runId) {
    // This run already took the workspace. What it prepared there is its own copy of the save.
    return { answer: "stay", workspace: saved };
  }
  if (authority.dirty) {
    return writerRunId && await pendingFailedWriterCapture(db, { id: writerRunId, companyId: input.companyId })
      ? { answer: "wait", workspace: saved } : leave("unsaved_files");
  }
  if (writerRunId) {
    const [writer] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, writerRunId))).limit(1);
    if (!writer || !terminalRunStatuses.includes(writer.status)) return leave("writer_not_ended");
  }
  if (!source.finishedAt) return leave("stopped_run_not_ended");
  // A sandbox of the workspace's writer whose clean-up failed holds the workspace until it is proven stopped. Where nothing
  // cleans it up any more, that wait would never end.
  const writerLeases = !writerRunId ? [] : writerRunId === input.sourceRunId ? leases : await db.select().from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, writerRunId)));
  for (const lease of writerLeases) if (lease.cleanupStatus === "failed" && !["active", "pending_cleanup"].includes(lease.status)
    && !hasRemoteTerminationReceipt(await resolveRemoteTerminationLease(db as Db, lease)) && !hasRecoveredCleanupStopReceipt(lease))
    return leave("cleanup_failed");
  // A clean save does not say that the stopped run's server, or a recovery of this workspace, is done with it.
  const recovery = await openWorkspaceRecovery(db, { companyId: input.companyId, issueId: input.issueId, workspaceId: workspace.id,
    epoch: authority.epoch });
  if (recovery === "unreadable") return leave("recovery_unreadable");
  if (recovery === "open" || (source.controllerLeaseExpiresAt && source.controllerLeaseExpiresAt > new Date())) return { answer: "wait", workspace: saved };
  return { answer: "stay", workspace: saved };
}

/** Fork: the record of the task's own saved folder in remote storage, if nobody holds it but the ended run that is retried,
 * or the Retry itself when it is prepared a second time, and if the store still has its save.
 * What a person's message does there (go on, wait for a save, or take the last saved files) is right for Retry too. */
export async function ownSavedRemoteWorkspace(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string;
  source: Pick<typeof heartbeatRuns.$inferSelect, "id" | "status" | "finishedAt" | "controllerLeaseExpiresAt">;
  /** For a person's Retry, and not for a message. */
  retry: boolean;
  /** What `lookAtOwnSave` said before the task was locked. A save made since then counts as there. Left out: the store is asked here. */
  seen?: SeenSave | null }) {
  const { source } = input;
  if (!terminalRunStatuses.includes(source.status) || !source.finishedAt || adapterExecutionControls.has(source.id) ||
      (source.controllerLeaseExpiresAt && source.controllerLeaseExpiresAt > new Date())) return null;
  const [bound] = await db.select({ workspace: executionWorkspaces, pendingSelection: issues.workspacePendingSelection, headOwned: publishedByTask,
    otherBinding: sql<boolean>`exists (select 1 from ${issues} other where other.company_id = ${issues.companyId}
      and other.execution_workspace_id = ${executionWorkspaces.id} and other.id <> ${issues.id})` }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId), eq(issues.assigneeAgentId, input.agentId))).limit(1);
  if (!bound || bound.pendingSelection || bound.otherBinding || !bound.headOwned) return null;
  const { workspace } = bound, authority = readRemoteWorkspaceAuthority(workspace.metadata);
  if (!authority?.snapshotId || workspace.sourceIssueId !== input.issueId || !reusableWorkspaceStatuses.includes(workspace.status)
    || workspace.mode === "shared_workspace" && workspace.projectWorkspaceId || ![null, source.id, input.runId].includes(authority.writerRunId)) return null;
  // The conversation's folder can only be had again from its save. If that cannot be opened, the task goes on in a new one, as it always did.
  if (input.seen === undefined) {
    const { savedWorkspaceStored } = await import("./remote-workspace-snapshot-storage.js");
    if (!await savedWorkspaceStored(db, { companyId: input.companyId, issueId: input.issueId, workspaceId: workspace.id, snapshotId: authority.snapshotId, retry: input.retry })) return null;
  } else if (input.seen?.snapshotId === authority.snapshotId && !input.seen.stored) return null;
  return { ...authority, workspaceId: workspace.id };
}

/** Fork: what the failed start itself says about the task's own folder. Asked on every way into it: when a Retry or a message is let go, and
 * again by the start that prepares the folder. A repair that its files needed is over once they are in the folder's save, or are given up, in
 * the same step (`givesUp`) or before. Nothing else is waived: files saved the older way, work in another folder, a sandbox of a start
 * without a record that is still in use or could not be cleaned up. */
export async function sourceAllowsOwnFolder(db: Db, source: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "runnerProfileJson" | "resultJson">,
  own: { workspaceId: string; snapshotId: string | null }, givesUp = false) {
  if (source.runnerProfileJson?.nativeWorkspaceSync != null) return false;
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(source.runnerProfileJson?.remoteWorkspace);
  const saved = reference.success && reference.data.state === "saved" && reference.data.snapshotId === own.snapshotId;
  if (!givesUp && !saved && sourceNeedsWorkspaceRepair(null, source.resultJson) && !await isAbandonedPreparedRemoteWorkspace(db, source)) return false;
  if (source.runnerProfileJson?.remoteWorkspace != null) return reference.success && reference.data.workspaceId === own.workspaceId;
  const [open] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, source.companyId),
    eq(environmentLeases.heartbeatRunId, source.id), or(isNull(environmentLeases.releasedAt), eq(environmentLeases.cleanupStatus, "failed")))).limit(1);
  return !open;
}

/** Fork: the two reasons why the checks above found no folder to go on in although the task has its own: the failed start left no record of
 * one, or it still holds this very folder, with files that are not saved. A message waits for them there, or goes on from the last save, and
 * so does Retry. Any other reason stands, also files of that start under recovery or in need of a repair. */
function ownFolderIsOnlyMissed(source: typeof heartbeatRuns.$inferSelect, holds: { cause: string | null; evidence: Record<string, unknown> | null }[],
  own: { writerRunId: string | null }) {
  return !sourceNeedsWorkspaceRepair(null, source.resultJson)
    && !holds.some(hold => !recoveryGenerationSettled(hold.evidence, source.id) || sourceNeedsWorkspaceRepair(hold.cause, null))
    && (source.runnerProfileJson?.remoteWorkspace == null || own.writerRunId === source.id);
}

/** Fork: whether this Retry was let go to go on in this very folder (explicit-native-continuation.ts). That settled the holds of the failed start. */
async function admittedToOwnFolder(db: Db, input: { companyId: string; issueId: string; retryRequestId: string; workspaceId: string }) {
  const [admitted] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), sql`${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,taskRetryRequestId}' = ${input.retryRequestId}
      and ${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,savedFolderId}' = ${input.workspaceId}`)).limit(1);
  return !!admitted;
}

export type SeenSave = { workspaceId: string; snapshotId: string; stored: boolean;
  /** It is there, but the person's second Retry could not open it either, so this one goes on without it. */
  refusedAgain?: true };
/** Fork: the save of the task's own folder and whether it can still be had. It asks the store, so never while the task is locked. */
export async function lookAtOwnSave(db: Db, input: { companyId: string; issueId: string; retry: boolean }): Promise<SeenSave | null> {
  const [bound] = await db.select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).limit(1);
  const snapshotId = bound && readRemoteWorkspaceAuthority(bound.metadata)?.snapshotId;
  if (!snapshotId) return null;
  const { savedWorkspaceStanding } = await import("./remote-workspace-snapshot-storage.js");
  const standing = await savedWorkspaceStanding(db, { ...input, workspaceId: bound.id, snapshotId });
  return { workspaceId: bound.id, snapshotId, stored: standing === "stored", ...(standing === "refused" ? { refusedAgain: true } : {}) };
}

/** Fork: this start was the person's second Retry, or the server's next try of it, and it could not open the save of the task's own folder
 * either. The server's next start of the same Retry then goes on without that save. It reads the database only. */
export async function retryLeavesOwnSave(db: Db, input: { companyId: string; issueId: string; agentId: string; requestId: unknown }): Promise<boolean> {
  if (!await carriesPersonsRetry(db, input)) return false;
  const [bound] = await db.select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).limit(1);
  const snapshotId = bound && readRemoteWorkspaceAuthority(bound.metadata)?.snapshotId;
  if (!snapshotId) return false;
  const { savedWorkspaceRefusedAgain } = await import("./remote-workspace-snapshot-storage.js");
  return savedWorkspaceRefusedAgain(db, { companyId: input.companyId, issueId: input.issueId, workspaceId: bound.id, snapshotId });
}

/** Fork: the same for a run that has just failed because it could not open that save. */
export async function failedRetryLeavesOwnSave(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "agentId" | "issueId" | "nativeIssueId" | "errorCode" | "contextSnapshot">) {
  const issueId = run.nativeIssueId ?? run.issueId, requestId = run.contextSnapshot?.taskRetryRequestId;
  return run.errorCode === REMOTE_WORKSPACE_RESTORE_FAILED_CODE && issueId !== null && typeof requestId === "string"
    && retryLeavesOwnSave(db, { companyId: run.companyId, issueId, agentId: run.agentId, requestId });
}

/** Fork: the task's own folder has a save, and nobody can open it any more. A conversation goes on only in its folder, so a start that
 * gets another one for that reason must not insist on it. */
export async function ownSaveNeverOpens(db: Db, input: { companyId: string; issueId: string; retry: boolean }): Promise<boolean> {
  const save = await lookAtOwnSave(db, input);
  return save !== null && !save.stored;
}

/** This chooses a strategy, never establishes termination or effect safety.
 * Admission verifies those independently before it can persist this receipt. */
export async function canSelectFreshWorkspace(input: {
  db: Db; companyId: string; issueId: string; agentId: string; actorId: string;
  sourceRunId: string; evidence: Record<string, unknown>; taskRetryRequestId?: string;
  queuedRequestId?: string;
}): Promise<string | null> {
  const system = readSystemRecovery(input.evidence);
  const requestId = input.taskRetryRequestId ?? input.queuedRequestId;
  if (!requestId || !system || system.sourceRunId !== input.sourceRunId || system.freshAttemptRunId) return null;
  if (system.providerCooldownAt !== null && system.providerCooldownAt > Date.now()) return null;
  const [wake] = await input.db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, requestId),
    eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
  ));
  if (!wake) return null;
  if (input.taskRetryRequestId) {
    const retry = readTaskRetryIntent(wake.payload);
    if (retry?.generationId !== wake.id ||
        retry.actorId !== input.actorId || wake.requestedByActorId !== input.actorId) return null;
    if (retry.sourceRunId !== input.sourceRunId && (system.intentId !== wake.id ||
      !(await taskRetryRunAncestry({ db: input.db, companyId: input.companyId, issueId: input.issueId,
        agentId: input.agentId, sourceRunId: retry.sourceRunId }))?.includes(input.sourceRunId))) return null;
    return wake.id;
  }
  const [source] = await input.db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.sourceRunId),
  ));
  const recoveryPolicy = source?.context?.automaticRecovery as Record<string, unknown> | undefined;
  if (recoveryPolicy?.allowFreshWorkspace === false) return null;
  // Saved input can use the automatic fallback only after maintenance settled.
  // A pending export keeps its current attempt; it cannot spawn another agent.
  return ["complete", "exhausted"].includes(system.state) ? wake.id : null;
}

/** Fork: a start that ended before the task's saved folder was its own: the store or the sandbox provider refused, say. A start records
 * the folder and marks it dirty in one step, before anything can change it. Without that record nothing of it is in the folder, and
 * there is nothing to keep apart from it.
 * Not a start that was refused because another run holds the folder, as long as that is so: its Retry would be refused there as well, at
 * every press. Once the hold is over, the saved files are the right ones again. */
async function endedBeforeItsFolder(db: Db, source: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const recovery = source.resultJson?.executionRecovery as Record<string, unknown> | undefined, profile = source.runnerProfileJson;
  if (source.runtimeMode !== "legacy" || recovery?.kind !== "bootstrap" || recovery.providerWorkStarted !== false
    || profile?.adapterDispatch == null || profile.remoteWorkspace != null || profile.nativeWorkspaceSync != null
    || await failedRunWorkspaceHoldRefusesStart(db, source)) return false;
  const [bound] = await db.select({ metadata: executionWorkspaces.metadata }).from(issues).innerJoin(executionWorkspaces, and(
    eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, source.companyId), eq(issues.id, issueId)));
  return Boolean(readRemoteWorkspaceAuthority(bound?.metadata)?.snapshotId);
}

async function reusableDirectoryAfterPreparationFailure(db: Db, source: typeof heartbeatRuns.$inferSelect, issueId: string) {
  const validation = source.resultJson?.workspaceValidation as Record<string, unknown> | undefined;
  const recovery = source.resultJson?.executionRecovery as Record<string, unknown> | undefined;
  if (source.status !== "failed" || !source.finishedAt || source.runtimeMode !== "legacy" ||
      source.errorCode !== "workspace_validation_failed" || source.executionStage !== "preparing" ||
      validation?.reason !== "git_worktree_base_not_git_checkout" || validation.issueId !== issueId ||
      validation.resolvedWorkspaceSource !== "task_session" || validation.requestedExecutionWorkspaceMode !== "isolated_workspace" ||
      validation.issueExecutionWorkspacePreference !== "reuse_existing" || recovery?.kind !== "bootstrap" ||
      recovery.providerWorkStarted !== false || Object.keys(recovery).some(key => !["kind", "providerWorkStarted"].includes(key)) ||
      source.resultJson?.stopReason !== "adapter_failed" ||
      adapterExecutionControls.has(source.id) || (source.controllerLeaseExpiresAt && source.controllerLeaseExpiresAt > new Date()) ||
      [source.runtimeModeResolvedAt, source.runtimeModeResolverVersion, source.runtimeModeReason, source.runnerInstanceId,
        source.nativeIssueId, source.nativePhase, source.nativeSessionId, source.driverKind, source.driverVersion,
        source.completionContractId, source.completionContractSha256, source.sessionIdAfter, source.externalRunId,
        source.processPid, source.processGroupId, source.processStartedAt, source.logStore, source.logRef,
        source.logBytes, source.logSha256, source.stdoutExcerpt, source.stderrExcerpt, source.lastOutputAt,
        source.lastOutputStream, source.lastOutputBytes, source.exitCode, source.signal].some(value => value !== null) ||
      source.lastOutputSeq !== 0 || source.logCompressed ||
      Object.keys(source.usageJson ?? {}).some(key => key !== "ledgerScope") ||
      Object.keys(source.runnerProfileJson ?? {}).some(key => !["adapterDispatch", "chatControlRecoveryAdmission", "aiConnectionNonAssigneeCommentWake"].includes(key)) ||
      Object.keys(source.resultJson ?? {}).some(key => !["effectiveTimeoutSec", "executionRecovery", "stopReason", "timeoutConfigured", "timeoutFired", "timeoutSource", "workspaceValidation", "failureCause"].includes(key))) return null;
  const settlement = await readFailedPreparationSettlement(db, source);
  const warning = settlement?.unsupportedHarnessWarning;
  if (!settlement || warning && (warning.message !== "Company observability was not applied: this harness is not supported."
    || !z.string().uuid().safeParse(warning.revision).success)) return null;
  const [executionEvidence] = await db.execute<{ present: boolean }>(sql`select
    exists(select 1 from ${environmentLeases} where ${environmentLeases.companyId} = ${source.companyId} and ${environmentLeases.heartbeatRunId} = ${source.id})
    or exists(select 1 from ${nativeRunResults} where ${nativeRunResults.companyId} = ${source.companyId} and ${nativeRunResults.runId} = ${source.id})
    or exists(select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.companyId} = ${source.companyId} and ${nativeRunFinalizations.runId} = ${source.id}) as present`);
  if (executionEvidence?.present !== false) return null;
  const [task] = await db.select().from(issues).where(and(eq(issues.companyId, source.companyId), eq(issues.id, issueId)));
  if (!task || task.assigneeAgentId !== source.agentId || task.executionWorkspacePreference !== "reuse_existing" ||
      task.executionWorkspaceId !== validation.issueExecutionWorkspaceId || task.projectId !== validation.issueProjectId ||
      task.projectWorkspaceId !== validation.issueProjectWorkspaceId) return null;
  const [workspace] = await db.select().from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, source.companyId), eq(executionWorkspaces.id, task.executionWorkspaceId!),
  ));
  if (!workspace || workspace.cwd !== validation.resolvedWorkspaceCwd || !await isBoundIsolatedTaskDirectory({
    companyId: source.companyId, issueId, workspaceId: task.executionWorkspaceId, workspace: toExecutionWorkspace(workspace) })) return null;
  const prior = await db.select({ runId: environmentLeases.heartbeatRunId }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, source.companyId), eq(environmentLeases.executionWorkspaceId, workspace.id),
  ));
  for (const { runId } of prior) if (runId && await hasPendingRunCleanup(db, source.companyId, runId)) return null;
  const [operation] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, source.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
    eq(workspaceOperations.status, "running"),
  )).limit(1);
  return operation ? null : workspace;
}

async function stoppedNativeContinuationWorkspace(db: Db, source: typeof heartbeatRuns.$inferSelect,
  input: { runId: string; issueId: string; retryIntentId: string }) {
  if (source.runtimeMode !== "native" || source.status !== "failed" ||
      source.errorCode !== "native_session_cleanup_quarantined" || !source.nativeSessionId || !source.runnerInstanceId) return null;
  const [proof] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, source.companyId), eq(heartbeatRunEvents.runId, source.id),
    eq(heartbeatRunEvents.agentId, source.agentId), eq(heartbeatRunEvents.eventType, "native.stopped_conversation_verified"),
    isNull(heartbeatRunEvents.sourceEventId),
    sql`${heartbeatRunEvents.payload}->>'successorRunId' = ${input.runId}`,
    sql`${heartbeatRunEvents.payload}->>'taskRetryRequestId' = ${input.retryIntentId}`,
  )).limit(1);
  if (!proof) return null;
  const parsed = z.object({ schema: z.literal("paperclip.stopped_native_conversation.v1"),
    runId: z.literal(source.id), nativeSessionId: z.literal(source.nativeSessionId), runnerInstanceId: z.literal(source.runnerInstanceId),
    executionWorkspaceId: z.string().uuid(), workspaceCwd: z.string().min(1),
  }).safeParse(proof.payload);
  if (!parsed.success) throw new Error("Verified native continuation workspace is unavailable");
  if (parsed.data.executionWorkspaceId === source.id) return null;
  const [bound] = await db.select({ id: executionWorkspaces.id, cwd: executionWorkspaces.cwd }).from(issues).innerJoin(executionWorkspaces, and(
    eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId),
  )).where(and(eq(issues.companyId, source.companyId), eq(issues.id, input.issueId),
    eq(issues.assigneeAgentId, source.agentId), eq(executionWorkspaces.id, parsed.data.executionWorkspaceId),
    eq(executionWorkspaces.cwd, parsed.data.workspaceCwd), eq(executionWorkspaces.status, "active"),
    eq(executionWorkspaces.providerType, "local_fs"),
    or(isNull(executionWorkspaces.sourceIssueId), eq(executionWorkspaces.sourceIssueId, input.issueId)),
  )).limit(1);
  if (!bound) throw new Error("Verified native continuation workspace binding changed");
  const [operation] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, source.companyId), eq(workspaceOperations.executionWorkspaceId, bound.id),
    eq(workspaceOperations.status, "running"), or(isNull(workspaceOperations.heartbeatRunId), ne(workspaceOperations.heartbeatRunId, input.runId)),
  )).limit(1);
  const [lease] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, source.companyId), eq(environmentLeases.executionWorkspaceId, bound.id),
    or(isNull(environmentLeases.heartbeatRunId), ne(environmentLeases.heartbeatRunId, input.runId)),
    or(isNull(environmentLeases.releasedAt), inArray(environmentLeases.status, ["active", "pending_cleanup"])),
  )).limit(1);
  if (operation || lease) throw new Error("Verified native continuation workspace cleanup is pending");
  return { mode: "resume_stopped_native_workspace" as const, retryIntentId: input.retryIntentId,
    sourceRunId: source.id, workspaceId: bound.id, cwd: parsed.data.workspaceCwd };
}

/** An automatic continuation of a fresh-workspace Retry attempt that a shutdown
 * stopped before provider work prepares the same attempt. Its own admission
 * receipt (`admitExplicitContinuationRetry`) records the selection; the run's
 * context must still name the same parent and Retry. */
async function readCarriedRetryReadiness(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "contextSnapshot">, issueId: string): Promise<ContinuationReadiness | null> {
  const explicit = run.contextSnapshot?.explicitUserContinuation as Record<string, unknown> | undefined;
  if (!explicit || typeof explicit.previousRunId !== "string" || typeof explicit.taskRetryRequestId !== "string") return null;
  const [receipt] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.cause, "explicit_user_continuation_retry"), eq(issueRecoveryActions.fingerprint, run.id),
    eq(issueRecoveryActions.status, "resolved"),
    sql`${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,runId}' = ${run.id}`,
    sql`${issueRecoveryActions.evidence}#>'{explicitUserContinuation,automaticRetry,readiness}' is not null`,
  )).limit(1);
  const authorization = receipt?.evidence.explicitUserContinuation as Record<string, unknown> | undefined;
  const automaticRetry = authorization?.automaticRetry as Record<string, unknown> | undefined;
  const parsed = freshReadinessSchema.safeParse(automaticRetry?.readiness);
  if (!parsed.success || automaticRetry?.sourceRunId !== explicit.previousRunId
    || authorization?.previousRunId !== explicit.previousRunId
    || authorization?.taskRetryRequestId !== explicit.taskRetryRequestId
    || parsed.data.retryIntentId !== explicit.taskRetryRequestId) return null;
  return parsed.data;
}

/** Preparation trusts the committed admission receipt, not a raw wake payload. */
export async function readFreshWorkspaceReadiness(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "issueId" | "nativeIssueId" | "contextSnapshot" | "runtimeMode" | "runnerProfileJson" | "retryOfRunId">): Promise<ContinuationReadiness | null> {
  const issueId = run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId;
  if (typeof issueId !== "string") return null;
  const admittedInput = run.runnerProfileJson?.nativeExecutionInput;
  if (run.runtimeMode === "native" && admittedInput !== undefined) {
    const admitted = parseNativeExecutionInput(admittedInput);
    if (admitted.binding.companyId !== run.companyId || admitted.binding.runId !== run.id
      || admitted.binding.agentId !== run.agentId || admitted.binding.issueId !== issueId) {
      throw new Error("native_execution_workspace_admission_binding_mismatch");
    }
    if (!nativeExecutionUsesTaskWorkspace(admitted)) return null;
    if (!z.string().uuid().safeParse(admitted.binding.executionWorkspaceId).success) {
      throw new Error("native_execution_workspace_admission_missing");
    }
    const [workspace] = await db.select({ id: executionWorkspaces.id }).from(executionWorkspaces).where(and(
      eq(executionWorkspaces.companyId, run.companyId), eq(executionWorkspaces.id, admitted.binding.executionWorkspaceId),
    )).limit(1);
    if (workspace) return null;
    if (admitted.binding.executionWorkspaceId !== run.id) throw new Error("native_execution_workspace_admission_missing");
  }
  // A fresh continuation whose old writer is not proven stopped never reuses
  // its directory. Read only when the run's context names that record.
  const freshContinuation = run.contextSnapshot?.freshContinuationIsolation
    ? await readFreshContinuationReadiness(db, run, issueId) : null;
  if (freshContinuation) return freshContinuation;
  const [action] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    sql`${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,runId}' = ${run.id}`,
    sql`${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,readiness,mode}' in ('fresh_isolated_workspace', 'reuse_issue_workspace')`,
    // Historical sibling holds also record the continuation, but only the
    // recovery generation owns its committed fresh attempt. Select that proof.
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,freshAttemptRunId}' = ${run.id}`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,sourceRunId}' = ${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,readiness,sourceRunId}'`,
    sql`${issueRecoveryActions.evidence}->>'runId' = ${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,readiness,sourceRunId}'`,
  )).limit(1);
  if (!action) {
    const carried = await readCarriedRetryReadiness(db, run, issueId);
    if (carried) return carried;
    // Fork: the start before tried the saved files once more for the person's Retry. This one answers without them.
    const requestId = run.contextSnapshot?.taskRetryRequestId;
    if (run.retryOfRunId && typeof requestId === "string" && await retryLeavesOwnSave(db, { companyId: run.companyId, issueId, agentId: run.agentId, requestId })) {
      const leases = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
        eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.retryOfRunId)));
      return { mode: "fresh_isolated_workspace", retryIntentId: requestId, sourceRunId: run.retryOfRunId, retainedSourceIds: leases.map(lease => lease.id) };
    }
    const [wake] = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.reason, "task_retry"),
      eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    )).limit(1);
    const intent = readTaskRetryIntent(wake?.payload);
    if (!wake || !intent || intent.canonicalIntentId ||
        intent.generationId !== wake.id || intent.actorId !== wake.requestedByActorId ||
        run.contextSnapshot?.taskRetryRequestId !== wake.id ||
        !["evaluate", "continue", "fresh_isolated_workspace"].includes(intent.strategy)) return null;
    if (intent.chatActionId) {
      const [chatWake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
        eq(agentWakeupRequests.id, intent.chatActionId), eq(agentWakeupRequests.runId, run.id),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      ));
      if (!chatWake || (run.contextSnapshot?.chatFailedRunRetry as Record<string, unknown> | undefined)?.actionId !== chatWake.id)
        return null;
    }
    const [source] = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.id, intent.sourceRunId), sql`coalesce(${heartbeatRuns.nativeIssueId}::text,
        ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueId}`,
    )).limit(1);
    if (!source) throw new Error("Fresh retry source changed");
    // Fork: this run takes the place of the one start after a crash, which was cancelled while it waited. The saved conversation can be
    // opened in the task's own workspace only, so that is chosen as for a person's message.
    if (intent.strategy !== "fresh_isolated_workspace" && source.status === "cancelled" && !source.startedAt && run.contextSnapshot?.requireSameSession === true) {
      await db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"continue"'::jsonb)` })
        .where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.runId, run.id), sql`${agentWakeupRequests.payload}#>>'{taskRetry,strategy}' = 'evaluate'`));
      return null;
    }
    // Fork: the task goes on in its own workspace, chosen as for a person's message.
    const asMessage = async () => {
      await db.update(agentWakeupRequests).set({
        payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"continue"'::jsonb)`,
      }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.runId, run.id),
        sql`${agentWakeupRequests.payload}#>>'{taskRetry,strategy}' = 'evaluate'`));
      return null;
    };
    // Fork: the saved folder that such a start never had is still the right one: no other task's, no sandbox in use there, and its save can be had.
    // At the person's second press such a save is tried once more, and then it counts as gone (savedWorkspaceStored): the task doesn't ask for it for ever.
    const ownFolderMissed = async () => {
      if (!await endedBeforeItsFolder(db, source, issueId)) return false;
      const retry = !intent.initiatedBy;
      const own = await ownSavedRemoteWorkspace(db, { companyId: run.companyId, issueId, agentId: run.agentId, runId: run.id, source, retry });
      if (own) return sourceAllowsOwnFolder(db, source, own);
      // The folder that a project's tasks share is no single task's own. Only its save counts.
      const [project] = await db.select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata }).from(issues)
        .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
        .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(executionWorkspaces.mode, "shared_workspace"), isNotNull(executionWorkspaces.projectWorkspaceId)));
      const snapshotId = readRemoteWorkspaceAuthority(project?.metadata)?.snapshotId;
      if (!project || !snapshotId) return false;
      const { savedWorkspaceStored } = await import("./remote-workspace-snapshot-storage.js");
      return savedWorkspaceStored(db, { companyId: run.companyId, issueId, workspaceId: project.id, snapshotId, retry });
    };
    // Fork: a refused start sent nothing to the provider, so there is nothing to keep apart.
    if (intent.strategy !== "fresh_isolated_workspace" && source.status === "failed"
      && (source.errorCode === NATIVE_TURN_START_REFUSED || retryGoesOnWithout(source.error) || await ownFolderMissed()
        || await startCouldNotReadSave(db, source))) return asMessage();
    if (intent.strategy !== "fresh_isolated_workspace") {
      // The fresh-continuation fallback already fenced the source's workspace at
      // a new epoch (remote_epoch): the task continues in that same workspace,
      // restored from its last committed snapshot with the unsaved root kept
      // aside. A Retry delivered as that continuation's saved input runs there,
      // never in a new empty workspace that would drop the saved files.
      const [fencedHold] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
        sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${source.id}`,
        sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,isolation}' = 'remote_epoch'`)).limit(1);
      const fenced = (fencedHold?.evidence.freshContinuation as { workspace?: { workspaceId?: unknown } } | undefined)?.workspace;
      if (fenced && typeof fenced.workspaceId === "string") {
        const [bound] = await db.select({ id: executionWorkspaces.id, cwd: executionWorkspaces.cwd }).from(issues)
          .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId),
            eq(executionWorkspaces.id, issues.executionWorkspaceId)))
          .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId)));
        if (bound?.id === fenced.workspaceId) {
          const readiness: ContinuationReadiness = { mode: "reuse_issue_workspace", retryIntentId: wake.id,
            sourceRunId: source.id, workspaceId: bound.id, cwd: bound.cwd };
          const changed = await db.update(agentWakeupRequests).set({
            payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"continue"'::jsonb)`,
          }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.runId, run.id),
            sql`${agentWakeupRequests.payload}#>>'{taskRetry,strategy}' = 'evaluate'`)).returning({ id: agentWakeupRequests.id });
          if (changed.length) await persistActivity(db, { companyId: run.companyId,
            actorType: "system", actorId: "task-recovery", action: "issue.retry_workspace_reused",
            entityType: "issue", entityId: issueId, runId: run.id, details: readiness });
          return readiness;
        }
      }
      const stoppedWorkspace = await stoppedNativeContinuationWorkspace(db, source, { runId: run.id, issueId, retryIntentId: wake.id });
      if (stoppedWorkspace) return stoppedWorkspace;
      const preservationReceiptId = await verifiedWorkspaceRepairReceipt(db, source);
      if (preservationReceiptId) return { mode: "resume_preserved_workspace", preservationReceiptId };
      const [bound] = await db.select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata }).from(issues)
        .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId),
          eq(executionWorkspaces.id, issues.executionWorkspaceId)))
        .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId)));
      const authority = readRemoteWorkspaceAuthority(bound?.metadata);
      if (bound && authority && !authority.dirty && !authority.writerRunId && authority.snapshotId) {
        const recovered = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
          nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
          contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId')`,
          runnerProfileJson: sql<Record<string, unknown>>`jsonb_build_object('remoteWorkspace', ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace',
            'nativeWorkspaceSync', ${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync')`,
        }).from(issueRecoveryActions)
          .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
            sql`${heartbeatRuns.id}::text = ${issueRecoveryActions.evidence}->>'runId'`))
          .where(and(eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
            eq(heartbeatRuns.agentId, run.agentId),
            sql`${issueRecoveryActions.evidence}#>>'{explicitUserContinuation,runId}' = ${run.id}`,
            sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,workspaceId}' = ${bound.id}`,
            sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,snapshotId}' = ${authority.snapshotId}`)).limit(1);
        for (const writer of recovered) {
          const remote = remoteWorkspaceRunReferenceSchema.safeParse(writer.runnerProfileJson?.remoteWorkspace);
          if (!remote.success || remote.data.state !== "saved" || remote.data.workspaceId !== bound.id
            || remote.data.epoch !== authority.epoch || remote.data.snapshotId !== authority.snapshotId) continue;
          const receipt = await verifiedWorkspaceRepairReceipt(db, writer);
          if (receipt) return { mode: "resume_preserved_workspace", preservationReceiptId: receipt };
        }
      }
      const workspace = run.contextSnapshot?.previousRunId === source.id
        ? await reusableDirectoryAfterPreparationFailure(db, source, issueId) : null;
      if (workspace?.cwd) {
        const readiness: ContinuationReadiness = { mode: "reuse_current_workspace", retryIntentId: wake.id,
          sourceRunId: source.id, workspaceId: workspace.id, cwd: workspace.cwd };
        await db.transaction(async tx => {
          const changed = await tx.update(agentWakeupRequests).set({
            payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"continue"'::jsonb)`,
          }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.runId, run.id),
            sql`${agentWakeupRequests.payload}#>>'{taskRetry,strategy}' = 'evaluate'`)).returning({ id: agentWakeupRequests.id });
          if (changed.length) await persistActivity(tx as unknown as Db, { companyId: run.companyId,
            actorType: "system", actorId: "task-recovery", action: "issue.retry_workspace_reused",
            entityType: "issue", entityId: issueId, runId: run.id, details: readiness });
        });
        return readiness;
      }
      // R2: a Retry whose source has no admitted fresh receipt (for example a
      // blocked recovery without a generation) also keeps a safe task workspace.
      // Every hold recorded for the source must permit the reuse.
      const holds = await db.select({ cause: issueRecoveryActions.cause, evidence: issueRecoveryActions.evidence })
        .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, run.companyId),
          eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${source.id}`));
      let retained: { id: string; cwd: string | null } | null = null;
      const gitProbes = new Map<string, Promise<boolean>>();
      for (const hold of holds.length ? holds : [{ cause: null, evidence: null }]) {
        const checked = await retainedIssueWorkspaceForRetry(db, { companyId: run.companyId, issueId,
          agentId: run.agentId, successorRunId: run.id, cause: hold.cause, source, evidence: hold.evidence, gitProbes });
        if (!checked || (retained && retained.id !== checked.id)) { retained = null; break; }
        retained = checked;
      }
      if (retained) {
        const readiness: ContinuationReadiness = { mode: "reuse_issue_workspace", retryIntentId: wake.id,
          sourceRunId: source.id, workspaceId: retained.id, cwd: retained.cwd };
        await db.transaction(async tx => {
          const changed = await tx.update(agentWakeupRequests).set({
            payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"continue"'::jsonb)`,
          }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.runId, run.id),
            sql`${agentWakeupRequests.payload}#>>'{taskRetry,strategy}' = 'evaluate'`)).returning({ id: agentWakeupRequests.id });
          if (changed.length) await persistActivity(tx as unknown as Db, { companyId: run.companyId,
            actorType: "system", actorId: "task-recovery", action: "issue.retry_workspace_reused",
            entityType: "issue", entityId: issueId, runId: run.id, details: readiness });
        });
        return readiness;
      }
      // Fork: the task's own saved folder, if only one of two named reasons kept it out above. Every other reason stands.
      const own = await ownSavedRemoteWorkspace(db, { companyId: run.companyId, issueId, agentId: run.agentId, runId: run.id, source, retry: !intent.initiatedBy });
      if (own && await sourceAllowsOwnFolder(db, source, own) && (ownFolderIsOnlyMissed(source, holds, own)
        || await admittedToOwnFolder(db, { companyId: run.companyId, issueId, retryRequestId: wake.id, workspaceId: own.workspaceId }))) return asMessage();
    }
    const leases = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, source.id),
    ));
    const readiness: ContinuationReadiness = { mode: "fresh_isolated_workspace",
      retryIntentId: wake.id, sourceRunId: source.id, retainedSourceIds: leases.map(lease => lease.id) };
    await db.transaction(async tx => {
      const changed = await tx.update(agentWakeupRequests).set({
        payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"fresh_isolated_workspace"'::jsonb)`,
      }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.runId, run.id),
        sql`${agentWakeupRequests.payload}#>>'{taskRetry,strategy}' in ('evaluate', 'continue')`)).returning({ id: agentWakeupRequests.id });
      if (changed.length) await persistActivity(tx as unknown as Db, { companyId: run.companyId,
        actorType: "system", actorId: "task-recovery", action: "issue.fresh_workspace_selected",
        entityType: "issue", entityId: issueId, runId: run.id, details: { ...readiness } });
    });
    return readiness;
  }
  const authorization = action?.evidence.explicitUserContinuation as Record<string, unknown> | undefined;
  const parsed = freshReadinessSchema.safeParse(authorization?.readiness);
  if (!parsed.success) return null;
  const readiness = parsed.data;
  const recovery = readSystemRecovery(action.evidence);
  if (action.evidence.runId !== readiness.sourceRunId || recovery?.sourceRunId !== readiness.sourceRunId ||
      recovery.freshAttemptRunId !== run.id) return null;
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, readiness.retryIntentId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
  )).limit(1);
  if (!wake) throw new Error("Fresh workspace admission lost its input receipt");
  return readiness;
}

// Fork: an owner message or Retry can win admission before the automatic
// continuation. Reuse the very same stopped, unchanged attachment proof;
// neither the fresh-workspace intent nor the session pin proves it alone.
async function retainedOpening(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot">,
  issueId: string, person: string | null, readiness: Extract<ContinuationReadiness, { mode: "fresh_isolated_workspace" }>) {
  const pin = run.contextSnapshot?.preTurnRetrySession as { receivingRunId?: string; driverKind?: string } | undefined;
  if (!person || pin?.receivingRunId !== run.id || pin.driverKind !== "pi_rpc" || run.contextSnapshot?.forceFreshSession || run.contextSnapshot?.requireSameSession ||
      run.contextSnapshot?.previousRunId !== readiness.sourceRunId || readiness.retainedSourceIds.length !== 1) return null;
  const { companyId, agentId } = run, runId = readiness.sourceRunId;
  return db.transaction(async tx => {
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId),
      eq(issues.assigneeAgentId, agentId))).for("no key update");
    if (!task?.executionWorkspaceId || task.workspacePendingSelection || ["done", "cancelled"].includes(task.status)) return null;
    const [wake] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.runId, run.id),
      eq(agentWakeupRequests.id, readiness.retryIntentId), eq(agentWakeupRequests.requestedByActorType, "user"),
      eq(agentWakeupRequests.requestedByActorId, person)));
    if (!wake) return null;
    const { preTurnFailure, preTurnRetrySession, repeatedSignInMiss, samePreTurnWriter } = await import("./native-runtime/pre-turn-session.js");
    const binding = { companyId, issueId, agentId, runId };
    const source = await preTurnFailure(tx, binding);
    if (!source || source.person !== person || !("retiredLeases" in source) || source.retiredLeases.length !== 1 ||
        source.retiredLeases[0]!.id !== readiness.retainedSourceIds[0]) return null;
    const writer = await preTurnRetrySession(tx, binding, true);
    if (!writer || !samePreTurnWriter(pin, writer)) return null;
    const [action] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${runId} and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'exhausted'`));
    if (!action) return null;
    const { releaseUnchangedRemoteWorkspaceWriterById } = await import("./remote-workspace-unchanged-release.js");
    const released = await releaseUnchangedRemoteWorkspaceWriterById(tx, { companyId, runId,
      workspaceId: task.executionWorkspaceId, retiredAttachmentOnly: true });
    if (!released?.authority.location || !released.authority.snapshotId) return null;
    const spentSignIn = source.detail?.piSignInWait === "await_remote_stop" && await repeatedSignInMiss(tx, binding, writer, run.id);
    if (!spentSignIn && source.detail?.piSignInWait === "await_remote_stop") {
      const { settleRecoveredWorkspaceRestoreHolds } = await import("./workspace-restore-hold-settlement.js");
      await settleRecoveredWorkspaceRestoreHolds(tx as unknown as Db, { ...binding, actionId: action.id },
        { ...released.authority.location, snapshotId: released.authority.snapshotId });
    }
    return { mode: "reuse_issue_workspace" as const, retryIntentId: wake.id, sourceRunId: runId,
      workspaceId: released.workspace.id, cwd: released.workspace.cwd, spentSignIn };
  });
}

/** Fork: asked by a Retry before it gives up what the failed start left in the task's own folder. The same proof as `retainedOpening`: that
 * start was this person's and never reached the agent, so the folder is as it was saved and stays in its sandbox. Nothing is lost then.
 * First comes the start that this is for: only one that goes on in the saved conversation may end the hold of the failed one. It has to be
 * this person's own request about this very start, and to get the session, as the queue decides it a moment later (heartbeat/queue.ts).
 * A second start in a row whose agent did not sign in there gets another sandbox, as before. */
export async function unusedOpeningReleased(db: Db, input: { companyId: string; issueId: string; agentId: string; runId: string; workspaceId: string;
  person: string; successorRunId: string; requestId: string; previousRunId: string; opensSavedSession: boolean; retry?: "task" }): Promise<boolean> {
  const { companyId, workspaceId } = input, binding = { companyId, issueId: input.issueId, agentId: input.agentId, runId: input.runId };
  if (!input.opensSavedSession || input.previousRunId !== input.runId) return false;
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.id, input.requestId), eq(agentWakeupRequests.requestedByActorType, "user"),
    eq(agentWakeupRequests.requestedByActorId, input.person)));
  const [action] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${input.runId}
      and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'exhausted'`));
  if (!wake || !action) return false;
  const { preTurnFailure, preTurnRetrySession, repeatedSignInMiss } = await import("./native-runtime/pre-turn-session.js");
  const source = await preTurnFailure(db, binding);
  if (!source || source.person !== input.person || !("retiredLeases" in source) || source.retiredLeases.length !== 1 || runRefusedBackup(source)) return false;
  const writer = await preTurnRetrySession(db, { ...binding, retry: input.retry }, true), signIn = source.detail?.piSignInWait === "await_remote_stop";
  if (!writer || writer.driverKind !== "pi_rpc" || signIn && await repeatedSignInMiss(db, binding, writer, input.successorRunId)) return false;
  const { releaseUnchangedRemoteWorkspaceWriterById } = await import("./remote-workspace-unchanged-release.js");
  const released = await db.transaction(tx => releaseUnchangedRemoteWorkspaceWriterById(tx, { companyId, runId: input.runId, workspaceId, retiredAttachmentOnly: true }));
  if (!released?.authority.location || !released.authority.snapshotId) return false;
  if (signIn) {
    const { settleRecoveredWorkspaceRestoreHolds } = await import("./workspace-restore-hold-settlement.js");
    await settleRecoveredWorkspaceRestoreHolds(db, { ...binding, actionId: action.id }, { ...released.authority.location, snapshotId: released.authority.snapshotId });
  }
  return true;
}

// Fork: the explicit and automatic paths can both acquire another box after
// the unchanged release. An older copy is not the saved writer's thread.
export async function retiredOpeningReset(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "responsibleUserId">,
  lease: Pick<typeof environmentLeases.$inferSelect, "companyId" | "heartbeatRunId" | "issueId" | "providerLeaseId" | "executionWorkspaceId">,
  pin: Record<string, unknown>, previous: unknown, assignedRoot: string | null | undefined) {
  const { companyId, agentId } = run;
  const { issueId } = lease;
  if (pin.receivingRunId !== run.id || pin.driverKind !== "pi_rpc" || lease.companyId !== companyId || lease.heartbeatRunId !== run.id ||
      !issueId || !lease.providerLeaseId || typeof previous !== "string" || !z.string().uuid().safeParse(previous).success) return false;
  return db.transaction(async tx => {
    const binding = { companyId, issueId, agentId, runId: previous };
    const { preTurnFailure, preTurnRetrySession, samePreTurnWriter } = await import("./native-runtime/pre-turn-session.js");
    const source = await preTurnFailure(tx, binding);
    if (!source) return false;
    const retired = "retiredLeases" in source ? source.retiredLeases : null;
    // Fork: a refused read can precede registration. The stopped lease
    // proves the old box is not a writer; it grants no right to reuse it.
    if (!retired) {
      // Setup that failed before any Runner existed has only its box to prove stopped, and so has a start whose
      // only order never left the server. That box may be this one again: the folder decides below.
      const setup = (source.mode === "legacy" || "undelivered" in source) && !pin.refused;
      if (!setup && (source.journal || source.phase !== "terminal_failure" || source.errorCode !== "native_session_interrupted" ||
          source.detail?.beforeFirstTurn !== true || source.detail.providerEventsExist !== false)) return false;
      const [old, other] = await tx.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, previous))).limit(2);
      // Setup that was refused before it got a box, because its folder was held say, has none to prove stopped.
      const neverHadBox = !old && setup && source.mode === "legacy";
      if (!neverHadBox && (!old || other || old.issueId !== issueId || (!setup && old.providerLeaseId === lease.providerLeaseId) || !hasRemoteTerminationReceipt(old))) return false;
    } else if (retired.length !== 1) return false;
    const writer = await preTurnRetrySession(tx, binding, true);
    if (!writer?.lastRunId || !samePreTurnWriter(pin, writer)) return false;
    // Fork: an isolated replacement cannot open the writer's old managed
    // folder. Do not turn that deliberate isolation into an impossible pin.
    const [prior] = await tx.select({ folder: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,binding,executionWorkspaceId}'`,
      root: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,workingDirectory}'` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
        eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, writer.lastRunId)));
    const moved = Boolean(prior?.folder && prior.folder !== writer.lastRunId && lease.executionWorkspaceId && prior.folder !== lease.executionWorkspaceId)
      || Boolean(prior?.root?.startsWith("/") && assignedRoot?.startsWith("/") && prior.root !== assignedRoot);
    if (!moved) {
      if (!retired || source.person !== run.responsibleUserId || retired[0]!.providerLeaseId === lease.providerLeaseId) return false;
      const [saved] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, previous),
        sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,state}' = 'saved'
          and ${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,leaseId}' = ${retired[0]!.id}`));
      if (!saved) return false;
    }
    // Without the writer's own copy its last turn is lost. The new conversation has to say so, moved or not.
    const [copy] = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(
      eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId),
      eq(nativeHarnessBackups.runId, source.inherited ?? writer.lastRunId), eq(nativeHarnessBackups.status, "current")));
    return copy ? moved && "moved" : "missing";
  });
}

/** A person's Retry went on without the old sandbox, and the new sandbox's lease names the conversation it left and that
 * conversation's last writer. A next Retry that is tied to exactly that conversation cannot resume it in this sandbox:
 * the Retry gave it up (its backup is unusable), or the task's folder moved and its state names the old one. A tie that
 * was refused, belongs to another run or is not a person's Retry stays, and so does one whose writer has changed. */
export async function conversationLeftByRetry(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId">,
  lease: Pick<typeof environmentLeases.$inferSelect, "issueId" | "providerLeaseId" | "metadata">, pin: Record<string, unknown>,
  previous: unknown, assignedRoot: string | null | undefined) {
  const left = lease.metadata?.retryLeftNativeSession as Record<string, unknown> | undefined;
  const { issueId } = lease, writerRunId = pin.lastRunId;
  if (!left || !issueId || !lease.providerLeaseId || left.providerLeaseId !== lease.providerLeaseId
    || typeof pin.sessionId !== "string" || left.sessionId !== pin.sessionId
    || typeof writerRunId !== "string" || left.writerRunId !== writerRunId || (left.readable !== false && left.readable !== true)
    || pin.receivingRunId !== run.id || pin.personRetry !== true || pin.refused
    || typeof previous !== "string" || !z.string().uuid().safeParse(previous).success) return null;
  return db.transaction(async tx => {
    const { preTurnRetrySession, samePreTurnWriter } = await import("./native-runtime/pre-turn-session.js");
    const writer = await preTurnRetrySession(tx, { companyId: run.companyId, issueId, agentId: run.agentId, runId: previous }, true);
    if (!samePreTurnWriter(pin, writer)) return null;
    if (left.readable === false) return "given_up" as const;
    if (!assignedRoot?.startsWith("/")) return null;
    const [row] = await tx.select({ root: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,workingDirectory}'` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
        eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, writerRunId)));
    return row?.root?.startsWith("/") && row.root !== assignedRoot ? "moved" as const : null;
  });
}

/** Whether a recovery of a run that recorded this workspace can still do something there. A save needs the workspace's
 * current epoch, so a recovery of an earlier epoch cannot, and a cancelled one does nothing any more. An open one ends by
 * itself: at its own deadline, or one recovery window after its record was made. */
async function openWorkspaceRecovery(db: Pick<Db, "select">, input: { companyId: string; issueId: string; workspaceId: string; epoch: number }) {
  const holds = await db.select({ evidence: issueRecoveryActions.evidence, createdAt: issueRecoveryActions.createdAt })
    .from(issueRecoveryActions).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, issueRecoveryActions.companyId), sql`${heartbeatRuns.id}::text = ${issueRecoveryActions.evidence}->>'runId'`))
    .where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
      ne(issueRecoveryActions.status, "cancelled"), sql`${issueRecoveryActions.evidence} ? 'systemRecovery'`,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,workspaceId}' = ${input.workspaceId}`,
      sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,epoch}' = ${String(input.epoch)}`));
  let open = false;
  for (const hold of holds) {
    const recovery = readSystemRecovery(hold.evidence);
    if (!recovery) return "unreadable" as const;
    if (!["scheduled", "running", "awaiting_evidence"].includes(recovery.state)) continue;
    if (Date.now() < (recovery.deadlineAt ?? hold.createdAt.getTime() + SYSTEM_RECOVERY_WINDOW_MS)) open = true;
  }
  return open ? "open" as const : null;
}

type VerifyRetryWorkspaceArguments = [
  db: Db,
  workers: WorkspaceWorkers | undefined,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot">,
  issueId: string,
  responsibleUserId: string | null,
  readiness: ContinuationReadiness,
  options?: {
    selectCandidate?: (workspace: typeof executionWorkspaces.$inferSelect) => Promise<boolean>;
  },
];

/** A running retry can retain its previous checkout after verifying a committed fresh fallback. A task whose saved
 * files are in a remote workspace is asked first: its Retry stays with them, or waits while they are being saved. */
export async function verifyRetryWorkspace(...args: VerifyRetryWorkspaceArguments): Promise<ContinuationReadiness & { spentSignIn?: boolean }> {
  const [db, , run, issueId, responsibleUserId, readiness] = args;
  if (readiness.mode !== "fresh_isolated_workspace") return readiness;
  const resumed = await retainedOpening(db, run, issueId, responsibleUserId, readiness);
  if (resumed) return resumed;
  if (run.contextSnapshot?.taskRetryRequestId !== readiness.retryIntentId) return readiness;
  // Fork: only the person's own next press goes on without a save that could not be opened. A Retry of the server's own tries it again.
  const seen = await lookAtOwnSave(db, { companyId: run.companyId, issueId, retry: await carriesPersonsRetry(db, { companyId: run.companyId,
    agentId: run.agentId, issueId, requestId: readiness.retryIntentId }) });
  const saved = await savedRemoteWorkspaceForRetry(db, { companyId: run.companyId, issueId, agentId: run.agentId,
    runId: run.id, sourceRunId: readiness.sourceRunId, seen });
  if (saved?.answer === "wait") throw conflict("Paperclip is recovering saved work before continuing. Press Retry again in a moment.",
    { code: "remote_workspace_save_pending", workspaceId: saved.workspace.id });
  if (saved?.answer === "stay") {
    const reuse = { mode: "reuse_issue_workspace" as const, retryIntentId: readiness.retryIntentId,
      sourceRunId: readiness.sourceRunId, workspaceId: saved.workspace.id, cwd: saved.workspace.cwd };
    await recordVerifiedRetryWorkspace(db, run, issueId, reuse);
    return { ...reuse, savedRemoteWorkspace: { seen } };
  }
  const result = await verifyRetainedRetryWorkspace(...args);
  if (saved?.answer === "leave" && saved.workspace && result.mode === "fresh_isolated_workspace") await persistActivity(db, { companyId: run.companyId,
    actorType: "system", actorId: "task-recovery", action: "issue.retry_workspace_left", entityType: "issue", entityId: issueId, runId: run.id,
    details: { reason: saved.reason, workspaceId: saved.workspace.id, snapshotId: saved.workspace.snapshotId, sourceRunId: readiness.sourceRunId } });
  return result.mode === "fresh_isolated_workspace" && seen ? { ...result, seenSave: seen } : result;
}

async function verifyRetainedRetryWorkspace(
  ...[db, workers, run, issueId, responsibleUserId, readiness, options]: VerifyRetryWorkspaceArguments
): Promise<ContinuationReadiness> {
  if (readiness.mode !== "fresh_isolated_workspace") return readiness;
  const [source] = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
    eq(heartbeatRuns.id, readiness.sourceRunId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueId}`,
  ));
  if (!source) return readiness;
  const holds = await db.select({ cause: issueRecoveryActions.cause, evidence: issueRecoveryActions.evidence })
    .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, run.companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${source.id}`));
  if (holds.some(hold => !recoveryGenerationSettled(hold.evidence, source.id) ||
      sourceNeedsWorkspaceRepair(hold.cause, source.resultJson))) return readiness;
  const retained = await retainedIssueWorkspaceForRetry(db, {
    companyId: run.companyId, issueId, agentId: run.agentId, successorRunId: run.id,
    source, cause: null, evidence: null,
    sourceRetryIntentId: source.contextSnapshot?.taskRetryRequestId,
    verifyProviderWorkspace: options?.selectCandidate ?? (workers ? async workspace => {
      try {
        return Boolean(await preparePluginWorkspace(db, workers, {
          companyId: run.companyId, issueId, agentId: run.agentId, runId: run.id, responsibleUserId,
          projectId: workspace.projectId, projectWorkspaceId: workspace.projectWorkspaceId,
          existingWorkspaceId: workspace.id, mode: workspace.mode, strategy: workspace.strategyType,
          verifyExisting: true,
        }));
      } catch (error) {
        const failure = findWorkspaceProviderFailure(error);
        if (failure?.reason !== "binding_mismatch" && failure?.reason !== "unsupported_operation") throw error;
        return false;
      }
    } : undefined),
  });
  if (!retained) return readiness;
  const reuse: ContinuationReadiness = { mode: "reuse_issue_workspace", retryIntentId: readiness.retryIntentId,
    sourceRunId: source.id, workspaceId: retained.id, cwd: retained.cwd };
  if (!options?.selectCandidate) await recordVerifiedRetryWorkspace(db, run, issueId, reuse);
  return reuse;
}

export async function recordVerifiedRetryWorkspace(db: Db, run: { companyId: string; id: string }, issueId: string,
  readiness: Extract<ContinuationReadiness, { mode: "reuse_issue_workspace" }>) {
  await persistActivity(db, { companyId: run.companyId, actorType: "system", actorId: "task-recovery",
    action: "issue.retry_workspace_reused", entityType: "issue", entityId: issueId, runId: run.id, details: readiness });
}

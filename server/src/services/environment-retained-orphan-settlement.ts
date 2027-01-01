import { homeLeftOutHeld, homeLeftOutHeldSql } from "./home-left-out.fork.js";
import { and, eq, inArray, ne, notInArray, or, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issueRecoveryActions, type Db } from "@paperclipai/db";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { leaseBackupSavedThroughSql } from "./native-runtime/native-backup-saved-through.fork.js";
import { nativeWorkspaceExportPendingForLease } from "./native-runtime/native-workspace-finalization-state.js";
import { abandonedWorkspaceFilesHeldOnLeaseRowSql } from "./remote-workspace-abandoned-files-hold.js";
import type { OwnerProof } from "./owner-proof.js";
import type { InProgressRecord, SettleOutcome } from "./recovery/ownership-registry.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { ORPHANED_SANDBOX_RECOVERY_KEY, prepareSupersededWarmSandboxStop } from "./sandbox-stop-and-retain.js";
import { hasDurableNativeHarnessStorage } from "./native-runtime/native-harness-backup-storage.js";
import { brokenOffWithoutRecordSql } from "./native-runtime/broken-off-turn.fork.js";
import { replacedSandboxUnsaved } from "./replaced-sandbox-cleanup.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, reusableSandboxRetired, reusableSandboxRetiredSql } from "./reusable-sandbox-kept-marker.js";

/** Failure reason on a retained orphan sandbox released for destruction. */
export const RETAINED_ORPHAN_RELEASED_REASON = "retained_orphan_sandbox_released";

/** Fork: lease metadata. The task finished (or the workspace closed) while another server could still be closing the session,
 * so the cleanup left the sandbox alone. It names its lease, so a copy on a later lease owes nothing. */
export const FINISHED_TASK_CLEANUP_OWED_KEY = "finishedTaskCleanupOwed";

const TERMINAL_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];
/** Runs on the same issue that may still continue from this sandbox. */
const OPEN_RUN_STATUSES = ["queued", "scheduled_retry", "running"];

type LeaseRow = typeof environmentLeases.$inferSelect;

/** A retained orphan: the ownership settle stopped and kept its sandbox, and
 * the stop is confirmed. Or an abandoned warm sandbox (see below). */
export function retainedOrphanSandboxCondition() {
  return or(orphanedRunSandboxCondition(), abandonedWarmSandboxCondition(), supersededRunningWarmSandboxCondition());
}

/** The newest lease row for its sandbox: an older row was handed on. */
function newestRowForSandbox() {
  return sql`not exists (select 1 from environment_leases newer where newer.id <> ${environmentLeases.id}
      and newer.provider = ${environmentLeases.provider} and newer.provider_lease_id = ${environmentLeases.providerLeaseId}
      and (newer.created_at > ${environmentLeases.createdAt}
        or (newer.created_at = ${environmentLeases.createdAt} and newer.id > ${environmentLeases.id})))`;
}

/** The lease's own task is now bound to a different workspace (positive
 * evidence of the move; an unbound task is not treated as moved), and no other
 * task is bound to the lease's workspace, so reuse, which matches the exact
 * workspace and agent, can never pick the sandbox again. */
function taskMovedToAnotherWorkspace() {
  return and(sql`${environmentLeases.executionWorkspaceId} is not null`,
    sql`exists (select 1 from issues task where task.id = ${environmentLeases.issueId}
      and task.company_id = ${environmentLeases.companyId}
      and task.execution_workspace_id is not null
      and task.execution_workspace_id <> ${environmentLeases.executionWorkspaceId})`,
    sql`not exists (select 1 from issues bound where bound.company_id = ${environmentLeases.companyId}
      and bound.execution_workspace_id = ${environmentLeases.executionWorkspaceId})`);
}

/** Fork: that cleanup is owed, the task (or workspace) is still closed, and the session was saved after its run began. An
 * unsaved one stays stopped and kept: a destroy would refuse it each time (warmSessionBackupOwed). */
function finishedTaskCleanupOwed() {
  return and(sql`${environmentLeases.metadata}->${FINISHED_TASK_CLEANUP_OWED_KEY}->>'leaseId' = ${environmentLeases.id}::text`,
    sql`(exists (select 1 from issues task where task.id = ${environmentLeases.issueId} and task.status in ('done', 'cancelled'))
      or exists (select 1 from execution_workspaces closed where closed.id = ${environmentLeases.executionWorkspaceId}
        and closed.status in ('archived', 'cleanup_failed')))`,
    sql`exists (select 1 from heartbeat_runs run where run.id = ${environmentLeases.heartbeatRunId}
      and ${leaseBackupSavedThroughSql()} >= date_trunc('milliseconds', run.started_at))`);
}

/**
 * A warm sandbox kept running for reuse (`retained` after a keep-running
 * release) whose task moved to another workspace. Its idle timer lived in the
 * process that kept it, so after a restart nothing else would ever stop it.
 * The settle stops it through the stop-only contract; once the provider
 * confirms the stop, it is an abandoned warm sandbox and is destroyed.
 */
export function supersededRunningWarmSandboxCondition() {
  return and(
    sql`${environmentLeases.status} = 'retained'`,
    sql`${environmentLeases.leasePolicy} = 'reuse_by_environment'`,
    sql`${environmentLeases.cleanupStatus} = 'success'`,
    sql`${environmentLeases.heartbeatRunId} is not null`,
    sql`${environmentLeases.provider} is not null`,
    sql`${environmentLeases.providerLeaseId} is not null`,
    taskMovedToAnotherWorkspace(),
    newestRowForSandbox(),
  );
}

/**
 * A warm sandbox no turn can resume: a reuse_by_environment lease whose
 * sandbox the provider confirmed stopped and kept, on the newest row for that
 * sandbox, where either
 * - the row is `failed`, which reuse never resumes; or
 * - the row is `released` (stopped, kept for reuse) but bound to a workspace the
 *   task no longer runs in: a Retry on a remote task keeps a fresh workspace,
 *   and reuse matches only the same workspace.
 * - or (fork) the row is `released` and its finished task still owes its cleanup.
 * Releases before this change wrote exactly these rows, so the condition reads
 * existing columns only. A row without a confirmed stop is never listed.
 */
export function abandonedWarmSandboxCondition() {
  return and(
    sql`${environmentLeases.leasePolicy} = 'reuse_by_environment'`,
    sql`${environmentLeases.cleanupStatus} = 'success'`,
    sql`${environmentLeases.heartbeatRunId} is not null`,
    sql`${environmentLeases.provider} is not null`,
    sql`${environmentLeases.providerLeaseId} is not null`,
    sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' = 'stopped'`,
    sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,leaseId}' = ${environmentLeases.id}::text`,
    sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,runId}' = ${environmentLeases.heartbeatRunId}::text`,
    or(
      sql`${environmentLeases.status} = 'failed'`,
      and(sql`${environmentLeases.status} = 'released'`, or(taskMovedToAnotherWorkspace(), finishedTaskCleanupOwed())),
      // Fork: a cleanup wanted to destroy it and stopped it for its agent's home instead. Held until that time is over.
      sql`${environmentLeases.metadata}->${ORPHANED_SANDBOX_RECOVERY_KEY}->>'homeLeftOut' = 'true'`,
    ),
    newestRowForSandbox(),
  );
}

function orphanedRunSandboxCondition() {
  return and(
    sql`${environmentLeases.status} = 'released'`,
    sql`${environmentLeases.cleanupStatus} = 'success'`,
    // An ephemeral lease only: a reusable lease stays for warm reuse, and a
    // retain-on-failure lease belongs to workspace restore recovery.
    sql`${environmentLeases.leasePolicy} = 'ephemeral'`,
    sql`${environmentLeases.heartbeatRunId} is not null`,
    sql`${environmentLeases.provider} is not null`,
    sql`${environmentLeases.providerLeaseId} is not null`,
    sql`${environmentLeases.metadata} ? ${ORPHANED_SANDBOX_RECOVERY_KEY}`,
    sql`${environmentLeases.metadata} ? 'sandboxStopAndRetainReceipt'`,
  );
}

/** SQL mirror of the "held only while the stop is a usable source" checks in
 * `heldBy`, so a held orphan is not listed (and not polled) until its last
 * reference clears or its retention window ends. The settle re-checks all of
 * them, plus the pending native export, under the row lock. */
export function softlyHeldSql(now?: Date) {
  const at = now ? sql`${now.toISOString()}::timestamptz` : sql`now()`;
  const issue = sql`coalesce(run.native_issue_id, run.issue_id, ${environmentLeases.issueId})`;
  return sql`(${environmentLeases.expiresAt} is null or ${environmentLeases.expiresAt} > ${at}) and (
    exists (select 1 from issue_recovery_actions action, heartbeat_runs run
      where run.id = ${environmentLeases.heartbeatRunId} and action.company_id = ${environmentLeases.companyId}
      and action.source_issue_id = ${issue} and action.status not in ('resolved', 'cancelled'))
    or exists (select 1 from heartbeat_runs run, heartbeat_runs other
      where run.id = ${environmentLeases.heartbeatRunId} and other.company_id = ${environmentLeases.companyId}
      and other.id <> run.id and other.status in ('queued', 'scheduled_retry', 'running')
      and (other.issue_id = ${issue} or other.native_issue_id = ${issue})))`;
}

/** Pure row-local metadata holds that require zero table/workspace lookups. */
function localAlwaysHeldSql() {
  return sql`(${environmentLeases.metadata} ?| array['nativeWorkspaceExportResume', 'sandboxStopAndRetain',
      'workspaceRestoreRecovery', 'workspaceRecoveryCleanup']
    -- Fork: the marker holds a sandbox to be kept, not one that was replaced and is to be removed.
    or (${environmentLeases.metadata} ? ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY} and not ${reusableSandboxRetiredSql()})
    or coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') = 'true'
    or coalesce(${environmentLeases.metadata}#>>'{legacyShutdownWorkspaceSettlement,state}' = 'pending', false))`;
}

/** Fork: the sandbox still has the only copy of a turn that broke off. It stays until that is recorded, or can't be any more.
 * Every run that worked in it is asked, not only the last one: another conversation can have gone on there since.
 * Without an object store there is no record, so nothing waits for one. */
function brokenOffTurnInSandboxSql() {
  // Asked for each query: some of these conditions are built once, when their file is loaded, and the settings may not be read by then.
  const inSandbox: SQLWrapper = { getSQL: () => hasDurableNativeHarnessStorage()
    ? sql`exists (select 1 from environment_leases had join heartbeat_runs broken on broken.id = had.heartbeat_run_id and broken.company_id = had.company_id
      where had.company_id = ${environmentLeases.companyId} and had.provider = ${environmentLeases.provider} and had.provider_lease_id = ${environmentLeases.providerLeaseId}
      and ${brokenOffWithoutRecordSql("broken")})` : sql`false` };
  return sql`${inSandbox}`;
}

function alwaysHeldSql() {
  return sql`(${localAlwaysHeldSql()}
    or ${abandonedWorkspaceFilesHeldOnLeaseRowSql()}
    or ${homeLeftOutHeldSql()}
    or coalesce((select run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')
    -- A prepared native workspace bound to this exact sandbox, for a run with
    -- workspace access. This is deliberately no wider than the settle's own
    -- export check: an orphan the settle would release must never be hidden
    -- here. Narrower cases (a prepared remote workspace, an observed failure)
    -- are listed and held by the settle until their export settles.
    -- The descriptor must also be one the settle's reader accepts
    -- (readNativeWorkspaceSyncReference); an invalid one holds nothing.
      or (run.runtime_mode = 'native'
        and profile.sync->>'schema' in
          ('paperclip.native-workspace-sync/v1', 'paperclip.native-workspace-sync/v2', 'paperclip.native-workspace-sync/v3')
        and profile.sync->>'state' = 'prepared'
        and coalesce(profile.sync->>'descriptorSha256' ~ '^[0-9a-f]{64}$', false)
        and coalesce(profile.sync->>'baselineSha256' ~ '^[0-9a-f]{64}$', false)
        and coalesce(jsonb_typeof(profile.sync->'finalHostSha256'), 'null') = 'null'
        and jsonb_typeof(profile.sync->'workspaceId') = 'string'
        and jsonb_typeof(profile.sync->'remoteCwd') = 'string'
        and coalesce(profile.sync->>'resourceDisposition', 'destroy') in ('keep_running', 'stop_and_retain', 'destroy')
        and profile.sync->>'leaseId' = ${environmentLeases.id}::text
        and profile.sync->>'providerLeaseId' = ${environmentLeases.providerLeaseId}
        and coalesce(profile.access, '') <> 'none')
      from heartbeat_runs run
      cross join lateral (select run.runner_profile_json->'nativeWorkspaceSync' as sync,
        run.runner_profile_json#>>'{nativeExecutionInput,workspace,access}' as access offset 0) profile
      where run.id = ${environmentLeases.heartbeatRunId}), false)
    -- Fork: a replaced sandbox without a save from after its run's end stays stopped (replacedSandboxUnsaved). Listed
    -- here, each destroy would only become the next stop.
    or (${reusableSandboxRetiredSql()} and coalesce(${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'onlyCopy', '') = 'true')
    or (${reusableSandboxRetiredSql()} and coalesce((select run.finished_at is null
        or not coalesce(${leaseBackupSavedThroughSql()} >= date_trunc('milliseconds', run.finished_at), false)
          -- A start that a person's Stop ended left no turn: the runs before it are asked when the sandbox is destroyed.
          and coalesce(run.result_json->>'providerStartEndedByStop', '') <> 'true'
      from heartbeat_runs run where run.id = ${environmentLeases.heartbeatRunId}), false))
    or ${brokenOffTurnInSandboxSql()}
    or exists (select 1 from environment_leases other where other.id <> ${environmentLeases.id}
      and other.provider = ${environmentLeases.provider} and other.provider_lease_id = ${environmentLeases.providerLeaseId}
      and other.status in ('active', 'retained', 'pending_cleanup')))`;
}

/** Retained orphans that nothing appears to reference now. */
// The listing is built once, so it reads the database clock.
export function releasableRetainedOrphanCondition(now?: Date) {
  return onlyForRetainedOrphans(sql`not ${alwaysHeldSql()} and not (${softlyHeldSql(now)})`);
}

function retainedOrphanCandidateCondition() {
  return sql`${environmentLeases.cleanupStatus} = 'success'
    and ${environmentLeases.heartbeatRunId} is not null
    and ${environmentLeases.provider} is not null
    and ${environmentLeases.providerLeaseId} is not null
    and ((${environmentLeases.status} = 'released' and ${environmentLeases.leasePolicy} = 'ephemeral'
      and ${environmentLeases.metadata} ? 'orphanedRunLeaseRecovery'
      and ${environmentLeases.metadata} ? 'sandboxStopAndRetainReceipt')
    or (${environmentLeases.leasePolicy} = 'reuse_by_environment' and ${environmentLeases.status} in ('released', 'failed')
      and ${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' = 'stopped')
    or (${environmentLeases.status} = 'retained' and ${environmentLeases.leasePolicy} = 'reuse_by_environment'
      and ${environmentLeases.executionWorkspaceId} is not null))`;
}

function onlyForRetainedOrphans(
  condition: SQL,
  candidate: SQL | undefined = retainedOrphanSandboxCondition(),
  preFilter?: SQL,
) {
  return and(
    retainedOrphanCandidateCondition(),
    preFilter,
    // Except for failed and ephemeral leases, both warm paths require a moved task
    // and no remaining binding. Reject bound workspaces before opening lease metadata.
    // Fork: a finished task keeps its workspace, and can still owe the cleanup of its stopped sandbox. Asked once for all
    // leases, like the binding, not once for each.
    // Keep the exact move, newest-row and hold checks (and the locked recheck) intact.
    // Fork: ask for the binding through its index. A list of all bound workspaces that outgrows work_mem is read again
    // for each lease. A sandbox stopped for its agent's home goes while its task is still bound to the workspace.
    sql`case when ${environmentLeases.status} = 'failed' or ${environmentLeases.leasePolicy} = 'ephemeral'
      or (${environmentLeases.executionWorkspaceId} is not null and not exists (select 1 from issues still_bound
        where still_bound.company_id = ${environmentLeases.companyId}
          and still_bound.execution_workspace_id = ${environmentLeases.executionWorkspaceId}))
      or ${environmentLeases.metadata}->${ORPHANED_SANDBOX_RECOVERY_KEY}->>'homeLeftOut' = 'true'
      or (${environmentLeases.status} = 'released' and (
        ${environmentLeases.issueId} in (select id from issues where status in ('done', 'cancelled'))
        or ${environmentLeases.executionWorkspaceId} in (select id from execution_workspaces where status in ('archived', 'cleanup_failed')))
        and ${environmentLeases.metadata} ? ${FINISHED_TASK_CLEANUP_OWED_KEY})
      then not ${localAlwaysHeldSql()} and (case when ${candidate} then ${condition} else false end)
      else false end`,
  );
}

/** When the next retained orphan's retention window ends while only soft
 * references hold it; the reconciler wakes then to release it. */
export async function nextRetainedOrphanDueAt(db: Db, now: Date): Promise<Date | null> {
  const [row] = await db.select({ due: sql<string | null>`min(${environmentLeases.expiresAt})` }).from(environmentLeases)
    .where(onlyForRetainedOrphans(
      sql`not ${alwaysHeldSql()} and ${softlyHeldSql(now)}`,
      retainedOrphanSandboxCondition(),
      sql`${environmentLeases.expiresAt} is not null`,
    ));
  return row?.due ? new Date(row.due) : null;
}

/**
 * Settle of the `environment_retained_orphan_sandbox` kind (plan Phase 2).
 *
 * The orphaned-run-lease settle stops a dead holder's sandbox and keeps it,
 * because recovery may still need its files. This settle destroys that
 * retained orphan once no obligation references it, so it is never kept
 * longer than the environment's own retention allows.
 *
 * It decides from database facts only, inside one transaction that locks the
 * lease row:
 * - the run is terminal;
 * - always held: an active operation on the sandbox (a native export resume,
 *   a stop-and-retain intent, an in-flight cleanup claim, a workspace restore
 *   recovery, a pending legacy shutdown fence) or another live lease on the
 *   same provider resource;
 * - always held: a pending native workspace export or preservation fence;
 * - held while the stop receipt is still a usable workspace source (the
 *   lease's provider-attested `expiresAt` has not passed): an open recovery
 *   action on the issue, or a queued, scheduled or running run on the issue. Past that
 *   retention window no recovery path accepts the stopped sandbox as a source
 *   (`hasConfirmedSandboxStopAndRetain`), so these no longer hold it.
 *
 * Then it hands the sandbox to the pending-cleanup sweep for destruction,
 * with a compare-and-swap on the exact row it judged. It never calls a
 * provider itself and never runs on the turn path.
 */
export async function settleRetainedOrphanSandbox(db: Db, record: InProgressRecord,
  context: { now: Date; proof: OwnerProof }): Promise<SettleOutcome> {
  if (!record.runId) return { settled: false, reason: "lease_has_no_run" };
  const runId = record.runId;
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    // Re-judge the row under its lock with the same listing predicate.
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, record.recordId),
      eq(environmentLeases.heartbeatRunId, runId), retainedOrphanSandboxCondition())).for("update");
    if (!lease || !lease.provider || !lease.providerLeaseId) return { settled: false, reason: "no_longer_a_retained_orphan" };
    const held = await heldBy(tx, lease, runId, context.now);
    if (held) return { settled: false, reason: held };
    if (lease.status === "retained") {
      // Still running: stop it first. The confirmed stop makes it destroyable.
      const stopping = await prepareSupersededWarmSandboxStop(tx, lease,
        { recoveredOrphanedRunLease: true, supersededWarmSandbox: true, ownerProof: context.proof.reason });
      return stopping ? { settled: true, reason: context.proof.reason } : { settled: false, reason: "lease_changed_since_proof" };
    }
    if (!hasRemoteTerminationReceipt(lease)
      || (lease.leasePolicy === "ephemeral" ? !lease.metadata?.[ORPHANED_SANDBOX_RECOVERY_KEY] : lease.leasePolicy !== "reuse_by_environment")) {
      return { settled: false, reason: "no_longer_a_retained_orphan" };
    }
    const status = lease.status;
    const now = context.now;
    // The destroy is queued through the recognized stopped-cleanup contract
    // (`workspaceRecoveryCleanup` with the verified stop receipt), so admission
    // and Retry keep treating the sandbox as stopped while it waits.
    const released = await writeEnvironmentCleanup(tx, write => write.update(environmentLeases).set({
      status: "pending_cleanup", cleanupStatus: "failed",
      failureReason: RETAINED_ORPHAN_RELEASED_REASON, updatedAt: now,
      metadata: sql`(${environmentLeases.metadata} - 'remoteExecutionTermination') || ${JSON.stringify({
        workspaceRecoveryCleanup: { runId, stopReceipt: lease.metadata?.remoteExecutionTermination,
          reason: RETAINED_ORPHAN_RELEASED_REASON, releasedAt: now.toISOString(), ownerProof: context.proof.reason },
        pendingCleanupInFlight: false, pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0,
        pendingCleanupLeaseExpiresAtMs: 0 })}::jsonb`,
    }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.heartbeatRunId, runId),
      eq(environmentLeases.status, status), eq(environmentLeases.cleanupStatus, "success"),
      sql`${environmentLeases.metadata} = ${JSON.stringify(lease.metadata)}::jsonb`))
      .returning({ id: environmentLeases.id }), { companyId: lease.companyId, runId, leaseId: lease.id });
    return released.length ? { settled: true, reason: context.proof.reason } : { settled: false, reason: "lease_changed_since_proof" };
  });
}

async function heldBy(tx: Db, lease: LeaseRow, runId: string, now: Date): Promise<string | null> {
  const metadata = lease.metadata ?? {};
  const [run] = await tx.select({ status: heartbeatRuns.status, issueId: heartbeatRuns.issueId,
    nativeIssueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
  if (run && !TERMINAL_RUN_STATUSES.includes(run.status)) return "run_active";

  // Always held: an operation on this sandbox is still in progress.
  if (metadata.nativeWorkspaceExportResume !== undefined) return "native_export_resume";
  if (metadata.sandboxStopAndRetain !== undefined) return "stop_and_retain_intent";
  if (metadata.pendingCleanupInFlight === true) return "cleanup_claim_in_flight";
  if (metadata.workspaceRestoreRecovery !== undefined) return "workspace_restore_recovery";
  if (metadata.workspaceRecoveryCleanup !== undefined) return "workspace_recovery_cleanup";
  if (metadata[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] !== undefined && !reusableSandboxRetired(lease)) return "kept_after_replacement";
  if (await replacedSandboxUnsaved(tx, lease)) return "replaced_sandbox_unsaved";
  if (await homeLeftOutHeld(tx, lease, now)) return "home_left_out_of_save";
  const [broken] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.id, lease.id), brokenOffTurnInSandboxSql()));
  if (broken) return "broken_off_turn_not_recorded";
  const shutdown = metadata.legacyShutdownWorkspaceSettlement as Record<string, unknown> | undefined;
  if (shutdown?.state === "pending") return "legacy_shutdown_fence";
  const [other] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    ne(environmentLeases.id, lease.id), eq(environmentLeases.provider, lease.provider!),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
    inArray(environmentLeases.status, ["active", "retained", "pending_cleanup"]))).limit(1);
  if (other) return "provider_resource_shared";

  // A pending native export is an active preservation operation; the cleanup
  // sweep would defer the destroy anyway, so it always holds the sandbox.
  if (await nativeWorkspaceExportPendingForLease(tx, lease)) return "workspace_preservation_pending";
  // Held only while the stopped sandbox is still a usable workspace source.
  if (lease.expiresAt && lease.expiresAt <= now) return null;
  const issueId = run?.nativeIssueId ?? run?.issueId ?? lease.issueId;
  if (!issueId) return null;
  const [action] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, lease.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    notInArray(issueRecoveryActions.status, ["resolved", "cancelled"]))).limit(1);
  if (action) return "recovery_action_open";
  const [next] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, lease.companyId), ne(heartbeatRuns.id, runId),
    inArray(heartbeatRuns.status, OPEN_RUN_STATUSES),
    sql`(${heartbeatRuns.issueId} = ${issueId} or ${heartbeatRuns.nativeIssueId} = ${issueId})`)).limit(1);
  if (next) return "issue_run_pending";
  return null;
}

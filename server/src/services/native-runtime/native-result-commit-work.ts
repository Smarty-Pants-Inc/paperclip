import { and, asc, eq, exists, gt, not, notInArray, or, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments, workspaceOperations,
  type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import type { NativeResultCommitScope } from "../native-result-commit-notifications.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { pendingNativeStatusEffectsCondition } from "./native-pending-effect-work.js";
import { nativeRunnerOwnershipNotHeldCondition } from "./native-runner-ownership.js";
import { finalizeNativeRun, NativeFinalizationDeferredError, recordNativeFinalizationFailure } from "./native-run-finalizer.js";
import { readNativeSupersededMonitorWait } from "./native-monitor-delivery.js";
import { readNativeWorkspaceSyncReference } from "./native-workspace-sync.js";
import { tryLockNativeWorkspaceFinalization } from "./native-workspace-finalization-ownership.js";
import { hasNativeWorkspaceFinalizationOwner } from "./native-workspace-finalization-recovery-state.js";
import { foreignNativeFinalizationControllerHeld, liveNativeFinalizationReserved, nativeFinalizationControllerColumns } from "./live-native-finalization.js";

const LIVE_HEARTBEAT_RECHECK_MS = 30_000;

type Entry = { id: string; companyId: string; issueId: string; dueAt: number };

function recordedFinalizationErrorCondition(db: Db): SQL {
  return and(eq(nativeRunFinalizations.phase, "retryable_failure"),
    sql`${nativeRunFinalizations.failureCode} is distinct from 'workspace_finalization_failed'`,
    exists(db.select({ id: statusDecisions.id }).from(statusDecisions)
      .innerJoin(workAssessments, and(eq(workAssessments.id, statusDecisions.assessmentId),
        eq(workAssessments.companyId, statusDecisions.companyId), eq(workAssessments.issueId, statusDecisions.issueId)))
      .where(and(eq(statusDecisions.id, nativeRunFinalizations.decisionId),
        eq(statusDecisions.companyId, nativeRunFinalizations.companyId), eq(statusDecisions.issueId, nativeRunFinalizations.issueId),
        eq(statusDecisions.assessmentId, nativeRunFinalizations.assessmentId),
        eq(workAssessments.runId, nativeRunFinalizations.runId), eq(workAssessments.resultId, nativeRunFinalizations.resultId),
        sql`${statusDecisions.decisionJson}->'effects' @> jsonb_build_array(jsonb_build_object(
          'kind', 'record_finalization_error', 'cause', ${nativeRunFinalizations.failureCode}::text))`))),
    sql`${issues.updatedAt} <= ${nativeRunFinalizations.updatedAt}`,
    sql`not exists (select 1 from heartbeat_runs successor
      where successor.company_id = ${nativeRunFinalizations.companyId} and successor.id <> ${nativeRunFinalizations.runId}
        and (successor.context_snapshot->>'issueId' = ${nativeRunFinalizations.issueId}::text
          or successor.issue_id = ${nativeRunFinalizations.issueId})
        and successor.created_at > ${nativeRunFinalizations.updatedAt})`)!;
}

/** Recovery's own queued, never-started continuation of a run is the action path its recorded lost monitor
 * wait waits for, whenever the last attempt was written. check() asks the wait's own proof before acting. */
function recoveryContinuationCondition(): SQL {
  return sql`${nativeRunFinalizations.failureCode} = 'monitor_wait_authority_lost'
    and ${issues.executionRunId} is distinct from ${nativeRunFinalizations.runId}
    and ${issues.checkoutRunId} is distinct from ${nativeRunFinalizations.runId}
    and exists (select 1 from heartbeat_runs successor
      join agent_wakeup_requests wake on wake.id = successor.wakeup_request_id
        and wake.company_id = successor.company_id and wake.agent_id = successor.agent_id
      where successor.company_id = ${nativeRunFinalizations.companyId} and successor.agent_id = ${heartbeatRuns.agentId}
        and successor.retry_of_run_id = ${nativeRunFinalizations.runId}
        and successor.status = 'queued' and successor.started_at is null
        and coalesce(successor.native_issue_id::text, successor.context_snapshot->>'issueId') = ${nativeRunFinalizations.issueId}::text
        and wake.reason = 'issue_continuation_needed' and wake.requested_by_actor_type = 'system'
        and wake.status = 'queued' and wake.payload->>'issueId' = ${nativeRunFinalizations.issueId}::text)`;
}

/** A run this worker committed in place of its exited heartbeat: settle what that heartbeat's completion would have. */
export type NativeResultCommittedRun = { id: string; companyId: string; agentId: string; status: string };
const COMMITTED_RUN_OUTCOMES = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];

export function nativeResultCommitWork(db: Db, finalize = finalizeNativeRun,
  onCommitted?: (run: NativeResultCommittedRun) => Promise<void>) {
  function candidates(scope?: NativeResultCommitScope, after?: string) {
    const projection = { id: nativeRunFinalizations.runId, companyId: nativeRunFinalizations.companyId,
      issueId: nativeRunFinalizations.issueId, nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
      leaseOwner: nativeRunFinalizations.leaseOwner, leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt,
      recorded: sql<boolean>`${recordedFinalizationErrorCondition(db)}`, agentId: heartbeatRuns.agentId };
    const selected: typeof projection & Partial<typeof nativeFinalizationControllerColumns> =
      crossProcessWorkEnabled() ? { ...projection, ...nativeFinalizationControllerColumns } : projection;
    return db.select(selected).from(nativeRunFinalizations)
      .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId),
        eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId), eq(heartbeatRuns.nativeIssueId, nativeRunFinalizations.issueId)))
      .innerJoin(issues, and(eq(issues.id, nativeRunFinalizations.issueId), eq(issues.companyId, nativeRunFinalizations.companyId)))
      .innerJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        eq(nativeRunResults.runId, nativeRunFinalizations.runId), eq(nativeRunResults.companyId, nativeRunFinalizations.companyId),
        eq(nativeRunResults.issueId, nativeRunFinalizations.issueId), eq(nativeRunResults.schemaStatus, "accepted")))
      .where(and(eq(heartbeatRuns.runtimeMode, "native"), nativeRunnerOwnershipNotHeldCondition(),
        notInArray(nativeRunFinalizations.phase, ["committed", "terminal_failure"]),
        not(pendingNativeStatusEffectsCondition(db)),
        or(not(recordedFinalizationErrorCondition(db)), recoveryContinuationCondition()),
        exists(db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
          eq(workspaceOperations.companyId, nativeRunFinalizations.companyId),
          eq(workspaceOperations.issueId, nativeRunFinalizations.issueId), eq(workspaceOperations.heartbeatRunId, nativeRunFinalizations.runId),
          eq(workspaceOperations.phase, "workspace_finalize"), eq(workspaceOperations.status, "succeeded"),
        ))),
        scope ? eq(nativeRunFinalizations.companyId, scope.companyId) : undefined,
        scope?.issueId ? eq(nativeRunFinalizations.issueId, scope.issueId) : undefined,
        scope?.runId ? eq(nativeRunFinalizations.runId, scope.runId) : undefined,
        after ? gt(nativeRunFinalizations.runId, after) : undefined,
      )).orderBy(asc(nativeRunFinalizations.runId)).limit(100);
  }
  function entry(row: Awaited<ReturnType<typeof candidates>>[number]): Entry {
    return { id: row.id, companyId: row.companyId, issueId: row.issueId,
      dueAt: Math.max(row.nextAttemptAt?.getTime() ?? 0, row.leaseOwner ? row.leaseExpiresAt?.getTime() ?? 0 : 0) };
  }
  async function load(scope?: NativeResultCommitScope, signal?: AbortSignal, canRun = () => true): Promise<Entry[]> {
    const entries: Entry[] = [];
    let after: string | undefined;
    while (canRun() && !signal?.aborted) {
      const rows = await candidates(scope, after);
      entries.push(...rows.map(entry));
      if (rows.length < 100) return entries;
      after = rows[rows.length - 1].id;
    }
    throw new Error("Native result commit discovery stopped");
  }
  async function check(current: Entry, signal?: AbortSignal): Promise<Entry | null> {
    if (signal?.aborted) throw new Error("Native result commit stopped");
    const scope = { companyId: current.companyId, issueId: current.issueId, runId: current.id };
    const [row] = await candidates(scope);
    if (!row) return null;
    const due = entry(row);
    // The live heartbeat commits its own result. Its release wakes this queue;
    // the recheck still finds the run if that notification is lost.
    if (liveNativeFinalizationReserved(current.id)) return { ...due, dueAt: Math.max(due.dueAt, Date.now() + LIVE_HEARTBEAT_RECHECK_MS) };
    if (due.dueAt > Date.now()) return due;
    if ("controllerBootId" in row && await foreignNativeFinalizationControllerHeld(row)) {
      return { ...due, dueAt: Date.now() + LIVE_HEARTBEAT_RECHECK_MS };
    }
    const [run] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, current.companyId), eq(heartbeatRuns.id, current.id)));
    if (!run) return null;
    if (row.recorded) {
      // Selected only for recovery's continuation: act only while the wait's own proof still holds.
      const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, current.companyId), eq(issues.id, current.issueId)));
      if (!issue || !(await readNativeSupersededMonitorWait(db, { ...scope, agentId: row.agentId }, issue))) return null;
    }
    if (crossProcessWorkEnabled() && hasNativeWorkspaceFinalizationOwner(run.profile)
      && !await db.transaction(tx => tryLockNativeWorkspaceFinalization(tx as unknown as Db, { companyId: current.companyId, runId: current.id }))) {
      return { ...due, dueAt: Date.now() + LIVE_HEARTBEAT_RECHECK_MS };
    }
    if (signal?.aborted) throw new Error("Native result commit stopped");
    try {
      // This worker often finishes a run in place of its live heartbeat. Post
      // the agent's reply in the same pass, as the heartbeat would; the
      // presentation worker remains the retry owner if this attempt fails.
      await finalize({ db, runId: current.id, workspaceFinalizeStatus: "succeeded", projectRunStatus: true,
        onlyWhenDue: true, skipNativeReviewResponse: true,
        preserveProviderAttempt: Boolean(readNativeWorkspaceSyncReference(run.profile?.nativeWorkspaceSync)),
      });
    } catch (error) {

      if (!(error instanceof NativeFinalizationDeferredError)) {
        await recordNativeFinalizationFailure({ db, runId: current.id, error, projectRunStatus: true });
      }
    }
    // Its heartbeat already exited (a live one would have reserved the commit above), so nothing else
    // runs the completion step for this run: release the task and promote its queued messages, and
    // settle the agent's status, as the heartbeat's completion does.
    if (onCommitted) {
      const [settled] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
        status: heartbeatRuns.status, phase: nativeRunFinalizations.phase }).from(heartbeatRuns)
        .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
          eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
        .where(and(eq(heartbeatRuns.companyId, current.companyId), eq(heartbeatRuns.id, current.id)));
      if (settled?.phase === "committed" && COMMITTED_RUN_OUTCOMES.includes(settled.status)) await onCommitted(settled);
    }
    const [remaining] = await candidates(scope);
    if (!remaining) return null;
    const next = entry(remaining);


    return next.dueAt > Date.now() ? next : { ...next, dueAt: Date.now() + 30_000 };
  }
  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean,
    canRecover: () => Promise<boolean> = async () => true) {
    return registerScopedDeadlineWork(coordinator, {
      queue: DELIVERY_QUEUES.nativeResultCommit, batchSize: 1,
      decodeScope: (hint: string): NativeResultCommitScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
      matches: (item: Entry, scope?: NativeResultCommitScope) => !scope || item.companyId === scope.companyId
        && (!scope.issueId || item.issueId === scope.issueId) && (!scope.runId || item.id === scope.runId),
      load: async (scope, signal) => await canRecover() ? load(scope, signal, canRun) : [],
      check: async (item, signal) => {
        if (!canRun()) throw new Error("Native result commit paused");
        return await canRecover() ? check(item, signal) : null;
      },
    }, canRun);
  }
  return { load, check, register };
}

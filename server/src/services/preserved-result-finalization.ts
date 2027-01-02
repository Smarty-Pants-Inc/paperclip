import { notifyNativeFinalizationWork } from "./native-finalization-notifications.js";
import { nativeEffectiveRunTerminalStateSql, nativeSuccessfulTerminalCondition } from "./native-runtime/native-accepted-outcome.js";
import { and, desc, eq, gte, inArray, isNull, ne, not, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { readSystemRecovery } from "./system-recovery-state.js";
import { preservedResultHasStop, stoppedByCompanyOnly } from "./native-runtime/preserved-native-result-finalization.js";
import { completedWorkspaceRecoveryCondition, readWorkspaceRecovery, verifiedWorkspaceRepairReceipt } from "./workspace-recovery-receipt.js";
import { preDispatchExecutionWaitPredicate } from "./pre-dispatch-execution-wait.js";
import { noRetainedExecutionPredicate } from "./pre-dispatch-execution-evidence.js";
import { NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES } from "./native-runtime/saved-work-under-way.fork.js";
import { persistActivity, publishActivity } from "./activity-log.js";
import { logger } from "../middleware/logger.js";

function isLockNotAvailable(error: unknown): boolean {
  for (let current = error, depth = 0; current && depth < 4; depth++) {
    if ((current as { code?: unknown }).code === "55P03") return true;
    current = (current as { cause?: unknown }).cause;
  }
  return false;
}

/** The durable facts that let a terminal run's accepted result be applied once
 * its files are saved: the coordinator names an accepted, succeeded result of
 * this run; the run's own saved-work recovery completed with a verified receipt;
 * no personal Stop; and no newer run, owner or applied generation exists.
 * Any missing or contradicting fact returns null, so callers keep their existing
 * behaviour. `lock` takes the row locks that resumption needs. */
type Lock = false | "nowait" | "wait";

async function readPreservedResult(db: Db, companyId: string, runId: string, lock: Lock) {
  const applicable = await readApplicableResult(db, companyId, runId, lock);
  if (!applicable) return null;
  const { coordinator, issue, run, result } = applicable;
  const [action] = await db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
    sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`,
    run.status === "cancelled" ? and(eq(issueRecoveryActions.kind, "active_run_watchdog"),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), eq(issueRecoveryActions.cause, coordinator.failureCode!),
      completedWorkspaceRecoveryCondition(runId)) : undefined,
  )).orderBy(desc(issueRecoveryActions.createdAt)).limit(1);
  const recovery = readSystemRecovery(action?.evidence);
  const workspace = readWorkspaceRecovery(action?.evidence ?? null);
  if (recovery?.state !== "complete" || recovery.sourceRunId !== run.id || !recovery.preservationOperationIds.length
    || workspace?.status !== "recovered" || workspace.runId !== run.id) return null;
  const receipt = await verifiedWorkspaceRepairReceipt(db, run);
  if (!receipt || (run.status === "cancelled" && !recovery.preservationOperationIds.includes(receipt))) return null;
  const [intent] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), eq(agentWakeupRequests.reason, "task_retry"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    sql`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}' = ${runId}`,
  )).orderBy(desc(agentWakeupRequests.requestedAt)).limit(1);
  const generationId = intent?.id ?? recovery.generationId;
  if (coordinator.recoveryHistory.some(entry => entry.kind === "preserved_result_finalization" &&
      entry.generationId === generationId)) return null;
  return { coordinator, issue, run, result, recovery, intent, generationId };
}

/** Dispatch checks the issue from the run context under the same issue lock as recovery. A turn still in line
 * from before the save hold cannot pass that gate until the result commits. Count later admissions, even if a
 * replacement hold was created afterwards. An unrelated or already released hold proves nothing. */
function queuedBeforeSaveHold(companyId: string, issueId: string, sourceRunId: string) {
  return and(
    eq(heartbeatRuns.status, "queued"),
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
    or(isNull(heartbeatRuns.issueId), eq(heartbeatRuns.issueId, issueId)),
    noRetainedExecutionPredicate(),
    sql`${heartbeatRuns.createdAt} < (
      select min(${issueRecoveryActions.createdAt}) from ${issueRecoveryActions}
      where ${issueRecoveryActions.companyId} = ${companyId} and ${issueRecoveryActions.sourceIssueId} = ${issueId}
        and ${issueRecoveryActions.evidence}->>'runId' = ${sourceRunId}
        and ${inArray(issueRecoveryActions.cause, [...NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES])}
      having bool_or(${issueRecoveryActions.status} in ('active', 'escalated')
        and ${issueRecoveryActions.evidence}#>'{executionReconciliation,workspaceReconstruction}' is null)
    )`,
  )!;
}

// Fork: admission and finalization must agree. A cancelled start counts, but a verified refusal before dispatch
// and an unstarted turn still behind the same save hold do not.
export async function newerResultAttempt(db: Db, companyId: string, issueId: string,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "createdAt">) {
  const [newer] = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, run.id),
    or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`),
    gte(heartbeatRuns.createdAt, run.createdAt), not(preDispatchExecutionWaitPredicate()),
    sql`(${queuedBeforeSaveHold(companyId, issueId, run.id)}) is not true`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return newer;
}

/** The facts that do not depend on the saved-work proof: an accepted, succeeded
 * result held by a terminal coordinator, no personal Stop, no newer run, and the same
 * agent owner with no current execution. */
async function readApplicableResult(db: Db, companyId: string, runId: string, lock: Lock) {
  // The finalizer and owner-stop confirmation lock the coordinator before the
  // issue; Retry dispatch locks the issue first. This takes the coordinator
  // first (like the finalizer). With "nowait" it does not wait for the issue or
  // run while it holds the coordinator: a busy row fails the attempt
  // (lock_not_available) and the caller tries again.
  const coordinatorQuery = db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
  const [coordinator] = lock ? await coordinatorQuery.for("update") : await coordinatorQuery;
  // A result retired as superseded is never applied, even after its files are saved.
  if (!coordinator?.resultId || coordinator.phase !== "terminal_failure" || coordinator.leaseOwner ||
      coordinator.failureDetail?.successorRunId || coordinator.failureCode === "native_finalization_superseded") return null;
  const issueQuery = db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, coordinator.issueId)));
  const [issue] = lock === "nowait" ? await issueQuery.for("update", { noWait: true })
    : lock ? await issueQuery.for("update") : await issueQuery;
  const runQuery = db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  const [run] = lock === "nowait" ? await runQuery.for("update", { noWait: true })
    : lock ? await runQuery.for("update") : await runQuery;
  if (!issue || !run) return null;
  if (run.status === "cancelled") {
    if (!stoppedByCompanyOnly(run) || run.runtimeMode !== "native" || run.nativeIssueId !== issue.id || !run.completionContractId
      || !["native_workspace_sync_out_retry_exhausted", "native_workspace_sync_out_unrecoverable"].includes(coordinator.failureCode ?? "")) return null;
  } else if (preservedResultHasStop(run.resultJson)) return null;
  if (issue.assigneeAgentId !== run.agentId || issue.assigneeUserId || ["done", "cancelled"].includes(issue.status) ||
      issue.executionRunId || issue.checkoutRunId) return null;
  if (await newerResultAttempt(db, companyId, issue.id, run)) return null;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issue.id),
    eq(nativeRunResults.runId, runId), eq(nativeRunResults.id, coordinator.resultId),
    eq(nativeRunResults.schemaStatus, "accepted"),
    run.status === "cancelled" ? and(eq(nativeRunResults.completionContractId, run.completionContractId!),
      nativeSuccessfulTerminalCondition(nativeRunResults.resultJson)) : sql`${nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson)} = 'succeeded'`,
  ));
  return result ? { coordinator, issue, run, result } : null;
}

/** Read-only: whether resumePreservedResultFinalization would apply this run's
 * saved accepted result now (`ready`), or could once the run's saved-work
 * recovery completes (`pending`). Retry admission uses it to wait for that
 * result instead of starting a new agent turn. It takes no locks. */
export async function canResumePreservedResultFinalization(db: Db, companyId: string, runId: string,
  when: "ready" | "pending" = "ready") {
  return (when === "ready" ? await readPreservedResult(db, companyId, runId, false)
    : await readApplicableResult(db, companyId, runId, false)) !== null;
}

/** Re-enter the existing finalizer only after preservation. This does not
 * recreate a result, grant an executor budget, or apply it over newer work. */
export async function resumePreservedResultFinalization(db: Db, companyId: string, runId: string) {
  // Each attempt rereads every fact. A row held by another writer (usually a
  // Retry dispatch for this task) is briefly retried without waiting while the
  // coordinator is held. The last attempt waits for its locks, as this
  // resumption always did, so a recovered result is never left unapplied
  // because a row stayed busy.
  for (let attempt = 1; ; attempt += 1) {
    const wait = attempt >= PRESERVED_RESULT_LOCK_ATTEMPTS;
    const resumed = await attemptPreservedResultFinalization(db, companyId, runId, wait);
    if (resumed !== "busy") return resumed;
    await new Promise(resolve => setTimeout(resolve, PRESERVED_RESULT_LOCK_DELAY_MS));
  }
}

const PRESERVED_RESULT_LOCK_ATTEMPTS = 10;
const PRESERVED_RESULT_LOCK_DELAY_MS = 100;

async function attemptPreservedResultFinalization(db: Db, companyId: string, runId: string, wait: boolean): Promise<boolean | "busy"> {
  const resumed = await db.transaction(tx => resumeInTransaction(tx as unknown as Db, companyId, runId, wait ? "wait" : "nowait")).catch(error => {
    if (isLockNotAvailable(error)) return "busy" as const;
    throw error;
  });
  if (resumed === "busy") return "busy";
  if (!resumed) return false;
  publishResumed(resumed, runId);
  return true;
}

function publishResumed(resumed: Resumed, runId: string) {
  try { publishActivity(resumed.publication); } catch { logger.warn({ runId }, "Saved result activity delivery deferred"); }
}

type Resumed = Awaited<ReturnType<typeof persistActivity>>;

/** Fork: how long the finalizer leaves a result to the recovery that applied it. That recovery still owns the run when it
 * commits, and lets the finalizer start as soon as it doesn't (startResumedResult). This is for a server that stops first. */
const RESUMED_RESULT_START_MS = 60_000;

/** Fork: ends a run's saved-work recovery (`complete`) and applies the run's saved result in one transaction. No wake can be
 * admitted between the two, and a server that stops there leaves neither or both. The task is locked first, as wake admission
 * does; then this waits for the coordinator, and a busy run gives everything back and is tried again, as in
 * resumePreservedResultFinalization. */
export async function completeAndResumePreservedResult<T>(db: Db, input: { companyId: string; issueId: string; runId: string },
  complete: (tx: Parameters<Parameters<Db["transaction"]>[0]>[0]) => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    const wait = attempt >= PRESERVED_RESULT_LOCK_ATTEMPTS;
    const ended = await db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
      const completed = await complete(tx);
      return { completed, resumed: await resumeInTransaction(tx as unknown as Db, input.companyId, input.runId, wait ? "wait" : "nowait",
        new Date(Date.now() + RESUMED_RESULT_START_MS)) };
    }).catch(error => {
      if (!wait && isLockNotAvailable(error)) return "busy" as const;
      throw error;
    });
    if (ended !== "busy") {
      if (ended.resumed) publishResumed(ended.resumed, input.runId);
      return ended.completed;
    }
    await new Promise(resolve => setTimeout(resolve, PRESERVED_RESULT_LOCK_DELAY_MS));
  }
}

/** The recovery no longer owns the run: the finalizer of the result it applied starts now. */
export async function startResumedResult(db: Db, companyId: string, runId: string) {
  await db.transaction(async tx => {
    await notifyNativeFinalizationWork(tx, { companyId, runId });
    await tx.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(and(eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.runId, runId), inArray(nativeRunFinalizations.phase, ["workspace_finalizing", "arbitrating"]),
      isNull(nativeRunFinalizations.leaseOwner)));
  });
}

async function resumeInTransaction(tx: Db, companyId: string, runId: string, lock: Lock, startAt = new Date()): Promise<Resumed | null> {
  const found = await readPreservedResult(tx, companyId, runId, lock);
  if (!found) return null;
  const { coordinator, issue, run, result, recovery, intent, generationId } = found;
  await notifyNativeFinalizationWork(tx, { companyId, runId });
  await tx.update(nativeRunFinalizations).set({
    phase: coordinator.assessmentId ? "arbitrating" : "workspace_finalizing",
    nextAttemptAt: startAt, failureCode: null, failureDetail: null, updatedAt: new Date(),
    recoveryHistory: [...coordinator.recoveryHistory, {
      kind: "preserved_result_finalization", generationId,
      preservationGenerationId: recovery.generationId,
      resultId: result.id, previousFailureCode: coordinator.failureCode,
      previousFailureDetail: coordinator.failureDetail, at: new Date().toISOString(),
    }],
  }).where(eq(nativeRunFinalizations.runId, runId));
  if (intent) await tx.update(agentWakeupRequests).set({
    status: "coalesced", runId, finishedAt: new Date(), updatedAt: new Date(),
    payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{taskRetry,strategy}', '"finalize_result"'::jsonb)`,
  }).where(eq(agentWakeupRequests.id, intent.id));
  return persistActivity(tx, { companyId, actorType: "system", actorId: "task-recovery",
    action: "issue.saved_result_finalization_resumed", entityType: "issue", entityId: issue.id, runId: run.id,
    details: { resultId: result.id, preservationGenerationId: recovery.generationId,
      ...(intent ? { requestId: intent.id, strategy: "finalize_result" } : {}) } });
}

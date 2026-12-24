// Fork: the end of a GitHub review that the system stopped for a newer version is planned. It is not an incident that a
// person must resolve. One question stays open after such a Stop: has the old Runner really ended? This module answers it,
// and clears the system's hold on the event that proves it.
import { and, desc, eq, gt, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { nativeStopExecutionHasStopped } from "./acknowledged-native-stop.js";
import { persistActivity } from "./activity-log.js";
import { ReviewCommentsInseparable, separateReviewComments } from "./held-github-review.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { recordedLocalExecutionStopped } from "./native-local-process-stop.js";
import { NATIVE_TERMINAL_HOLD_CAUSE } from "./native-runtime/native-terminal-hold.js";
import { effectiveReconciliationHoldPredicate } from "./pre-dispatch-execution-evidence.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { remoteExecutionHasStopped } from "./remote-execution-termination.js";
import { readRunCancellation } from "./run-cancellation.js";

type Run = typeof heartbeatRuns.$inferSelect;
type StoppedRun = Pick<Run, "id" | "companyId" | "status" | "errorCode" | "resultJson" | "processPid" | "processGroupId"
  | "processStartedAt" | "processHostHash">;

const NOTE = "A newer version replaced this review, and its execution has stopped. No action outcomes were inferred.";
/** The value that replaces `blocked` in a no-replay receipt: the receipt stays as history and holds nothing. */
const REPLAY_SETTLED = "superseded_review_stopped";

/** The system's own Stop. A person's Stop keeps its own rules, whatever code it carries. */
export function isSupersededReviewStop(run: Pick<StoppedRun, "status" | "errorCode" | "resultJson">) {
  const cancellation = readRunCancellation(run.resultJson);
  return run.status === "cancelled" && run.errorCode === "github_review_superseded" && cancellation?.expected === true
    && cancellation.source === "control_plane" && cancellation.initiator.type === "system";
}

/** An acknowledgement of the Stop is not proof. Proven means: nothing finalizes the run any more, its environments are
 * released, and its process or its remote environment has a stop record. A process id counts only on its own host. */
export async function supersededReviewStopProven(db: Db, run: StoppedRun): Promise<boolean> {
  if (!isSupersededReviewStop(run)) return false;
  const [coordinator] = await db.select({ phase: nativeRunFinalizations.phase, leaseOwner: nativeRunFinalizations.leaseOwner })
    .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)));
  if (coordinator && (coordinator.leaseOwner || !["committed", "applied", "terminal_failure"].includes(coordinator.phase))) return false;
  return stoppedExecutionProven(db, run);
}

/** The run's environments are released, and its process or its remote environment has a stop record. A process id that is
 * missing here proves nothing when the run was started on another host. */
export async function stoppedExecutionProven(db: Db, run: StoppedRun): Promise<boolean> {
  if (!await nativeStopExecutionHasStopped(db, run)) return false;
  return (!run.processPid && !run.processGroupId) || await remoteExecutionHasStopped(db, run.companyId, run.id)
    || await recordedLocalExecutionStopped(db, run);
}

/** Nothing finalizes the run any more. The committer locks this row before the task, so nobody waits for it here: a row
 * that somebody holds is still in use. The sweep of waiting requests looks again. */
export async function finalizationEnded(tx: Db, run: Pick<Run, "id" | "companyId">): Promise<boolean> {
  const key = and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id));
  const [coordinator] = await tx.select({ phase: nativeRunFinalizations.phase, leaseOwner: nativeRunFinalizations.leaseOwner })
    .from(nativeRunFinalizations).where(key).for("update", { skipLocked: true });
  if (!coordinator) return !(await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(key)).length;
  return !coordinator.leaseOwner && ["committed", "applied", "terminal_failure"].includes(coordinator.phase);
}

/** Clears the hold that the release of a superseded review left while its Runner was still ending. Files that recovery
 * still saves have their own hold, and it stays. Returns whether the stop is proven. */
export async function settleSupersededReviewHold(db: Db, scope: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    // The shared lock order: task, coordinator (never waited for), run, recovery actions.
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
    if (!await finalizationEnded(tx, { id: scope.runId, companyId: scope.companyId })) return false;
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId),
      eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.nativeIssueId, scope.issueId))).for("update");
    if (!task || !run || !await supersededReviewStopProven(tx, run)) return false;
    // Until every comment has its own request back the hold stays, and the next pass tries again.
    if (await separateSavedComments(tx, { ...scope, agentId: run.agentId }) === "failed") return false;
    const holds = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, scope.companyId),
      eq(issueRecoveryActions.sourceIssueId, scope.issueId), eq(issueRecoveryActions.cause, NATIVE_TERMINAL_HOLD_CAUSE),
      eq(issueRecoveryActions.fingerprint, `native-continuation:${scope.runId}`), effectiveReconciliationHoldPredicate(),
      // Fork: a save can stand on this very hold. It keeps it while it runs; a complete one keeps nothing.
      sql`(not (${issueRecoveryActions.evidence} ? 'systemRecovery') or ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete')`)).for("update");
    for (const hold of holds) {
      await issueRecoveryActionService(tx).resolveActiveForIssue({ companyId: scope.companyId, sourceIssueId: scope.issueId,
        actionId: hold.id, status: "resolved", outcome: "cancelled", resolutionNote: NOTE }, tx);
      await tx.update(issueRecoveryActions).set({ ownerType: "system", nextAction: NOTE, resolutionNote: NOTE, updatedAt: new Date(),
        evidence: sql`case when ${issueRecoveryActions.evidence} ? 'automaticRecovery'
          then jsonb_set(${issueRecoveryActions.evidence}, '{automaticRecovery,replay}', ${JSON.stringify(REPLAY_SETTLED)}::jsonb)
          else ${issueRecoveryActions.evidence} end` }).where(and(eq(issueRecoveryActions.companyId, scope.companyId),
        eq(issueRecoveryActions.id, hold.id)));
      // A hold recorded before this rule also set Blocked. Only that status is undone; a newer decision keeps its own.
      if (holdOwnsBlockedStatus(hold, task, run)) {
        await tx.update(issues).set({ status: "todo", blockedTransitionAt: null, blockedOwnerNotifiedAt: null, updatedAt: new Date() })
          .where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId)));
        await persistActivity(tx, { companyId: scope.companyId, actorType: "system", actorId: "execution-recovery",
          action: "issue.updated", entityType: "issue", entityId: scope.issueId, runId: scope.runId,
          details: { status: "todo", previousStatus: "blocked", reason: REPLAY_SETTLED, _previous: { status: "blocked" } } });
      }
      await persistActivity(tx, { companyId: scope.companyId, actorType: "system", actorId: "execution-recovery",
        action: "issue.execution_recovery_settled", entityType: "issue", entityId: scope.issueId, runId: scope.runId,
        details: { recoveryActionId: hold.id, outcome: "cancelled", reason: REPLAY_SETTLED } });
    }
    return true;
  });
}

/** A run that a hold refused before it started is no newer work: its request waits again (run-dispatch adapter). */
export function isRefusedBeforeItStarted(run: Pick<Run, "status" | "errorCode" | "startedAt">) {
  return run.status === "cancelled" && !run.startedAt && run.errorCode === "execution_reconciliation_required";
}

async function latestRunIsSupersededReview(db: Db, scope: { companyId: string; issueId: string }): Promise<boolean> {
  const [latest] = await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, resultJson: heartbeatRuns.resultJson })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId), or(eq(heartbeatRuns.nativeIssueId, scope.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${scope.issueId}`),
      sql`not (${heartbeatRuns.startedAt} is null and ${heartbeatRuns.status} = 'cancelled'
        and coalesce(${heartbeatRuns.errorCode}, '') = 'execution_reconciliation_required')`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return Boolean(latest && isSupersededReviewStop(latest));
}

/** The system's Stop lets the saved requests go on by themselves. Whoever blocks or closes the task after the last of them
 * was saved decides against that: they wait while that status stands. A newer request, or another status, lets them go. */
export async function laterStatusHoldsReviewRequests(db: Db, scope: { companyId: string; issueId: string }): Promise<boolean> {
  const [task] = await db.select({ status: issues.status, blocked: issues.blockedTransitionAt, done: issues.completedAt,
    cancelled: issues.cancelledAt }).from(issues).where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId)));
  const decidedAt = task && (task.status === "blocked" || task.status === "done" || task.status === "cancelled") ? task[task.status] : null;
  if (!decidedAt) return false;
  if (!await latestRunIsSupersededReview(db, scope)) return false;
  const [newer] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), or(eq(agentWakeupRequests.status, "deferred_issue_execution"), laterRetryClick()),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`, gt(agentWakeupRequests.requestedAt, decidedAt))).limit(1);
  return !newer;
}

/** A person's new click on Retry joins the Retry that still waits, so its own record is closed at once. It says when they
 * asked again. A replay of the same click writes no record, and a Retry that the system adds is nobody's new request. */
function laterRetryClick() {
  return and(eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.reason, "task_retry"), isNull(agentWakeupRequests.runId),
    sql`coalesce(${agentWakeupRequests.payload}#>>'{taskRetry,initiatedBy}', 'person_comment') = 'person_comment'`,
    sql`exists (select 1 from agent_wakeup_requests waiting where waiting.company_id = ${agentWakeupRequests.companyId}
      and waiting.id::text = ${agentWakeupRequests.payload}#>>'{taskRetry,canonicalIntentId}'
      and waiting.status = 'deferred_issue_execution' and waiting.run_id is null)`);
}

/** A newer review starts with its own message only. False: a comment still depends on the request, so it cannot start yet. */
export async function separateCommentsBeforeReview(db: Db,
  scope: { companyId: string; issueId: string; agentId: string; requestId: string }): Promise<boolean> {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
    return !await latestRunIsSupersededReview(tx, scope) || await separateSavedComments(tx, scope) !== "failed";
  });
}

/** The saved request of a newer review is closed with its task. A person's comment that joined it is not: it gets its own
 * saved request back and waits, as a comment that never joined one does. The caller holds the task's lock, and closes the
 * request only if this says that no comment depends on it any more. */
export async function keepReviewCommentsOnClose(tx: Db,
  scope: { companyId: string; issueId: string; agentId: string; requestId: string }): Promise<boolean> {
  return !await latestRunIsSupersededReview(tx, scope) || await separateSavedComments(tx, scope) === "separated";
}

/** A person's comment can have joined a newer review's saved request. That review starts with its own message only, so
 * the comment gets its own saved request back first. Its author, its time and its place in the queue stay.
 * "inseparable": trying again cannot help. "failed": it can. */
async function separateSavedComments(tx: Db, scope: { companyId: string; issueId: string; agentId: string; requestId?: string }) {
  const reviews = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    scope.requestId ? eq(agentWakeupRequests.id, scope.requestId) : undefined,
    sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`)).for("update");
  let outcome: "separated" | "inseparable" | "failed" = "separated";
  for (const review of reviews) {
    try {
      await tx.transaction(savepoint => separateReviewComments(savepoint as unknown as Db, scope, { id: review.id, siblings: [review.id] }, new Date()));
    } catch (error) {
      const reason = error instanceof ReviewCommentsInseparable ? "inseparable" : "failed";
      if (outcome !== "failed") outcome = reason;
      // Never the exception itself: a database error carries the values of its query.
      logger.warn({ requestId: review.id, reason }, "a comment stays joined to a saved review request");
    }
  }
  return outcome;
}

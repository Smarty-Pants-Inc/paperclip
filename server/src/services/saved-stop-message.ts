import { and, desc, eq, gt, inArray, isNotNull, isNull, notInArray, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
  workspaceOperations, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { logger } from "../middleware/logger.js";
import { hasAcknowledgedNativeRunStopRequest, hasRecordedUserStopRequest } from "./acknowledged-native-stop.js";
import { getExecutionBlocker, stoppedBeforeProviderTurnCondition } from "./execution-blocker.js";
import { liftInterruptionBlock } from "./interruption-block-release.js";
import { undeliveredLegacyUserCommentIds } from "./queued-comment-delivery.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { userStopBoundaryAt } from "./run-cancellation.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { applyReleasingRetry, returnedPersonRetry, savedReceiptCurrent, type SavedDecision } from "./saved-receipt-authority.js";

type Wake = typeof agentWakeupRequests.$inferSelect;
type Task = typeof issues.$inferSelect;
type Hold = typeof issueRecoveryActions.$inferSelect;
type Run = typeof heartbeatRuns.$inferSelect;

/** The statuses in which a person's message starts a run without a reopen. */
const OPEN_STATUSES = new Set(["todo", "in_progress", "in_review"]);

export type SavedStopMessage = { stoppedRunId: string } & (
  | { start: true; decision: SavedDecision; lift: { task: Task; hold: Hold; stopped: Run } | null }
  | { start: false; reason: "task_closed" | "newer_block" | "changed_since_hand_back" | "receipt_not_current" | "stopped_log_not_final" });

/**
 * Whether a person's message saved behind a stopped run's workspace hold may start a run by itself. The one place that
 * decides it: the recovery callback, admission and the release drain all ask here, and this takes the task's lock.
 *
 * It may start a run while the task is open, or blocked only by that hold. Once a run for it was handed back because the
 * task changed, only new input from a person starts it again. Null means the message is not such a message, or that its
 * save is not verified yet: the caller's ordinary rules apply, and they keep it waiting.
 *
 * The comment route does not reopen a task whose workspace repair is unverified, and explicit continuation no longer
 * takes the hold as its source once the save is verified. So nothing else reopens the task for this message.
 *
 * It reads the message and the stopped run, never the wait's reason: a Pause replaces the wait.
 */
export async function savedStopMessageMayStart(tx: Db, input: { companyId: string; issueId: string; wake: Wake;
  /** The run whose release considers the message, when a release does. */
  releasedBy?: Parameters<typeof applyReleasingRetry>[2] }): Promise<SavedStopMessage | null> {
  const { companyId, issueId, wake } = input;
  const payload = parseObject(wake.payload);
  if (wake.requestedByActorType !== "user" || wake.runId || payload.interactionId || payload.queuedCommentInterrupt ||
      payload.preDispatchInputOnly === true || payload.taskRetry || wake.idempotencyKey?.startsWith("chat-inbound:")) return null;
  const saves = await stoppedSaves(tx, companyId, issueId, wake.agentId);
  if (!saves.length) return null;
  const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  const ids = task ? await undeliveredLegacyUserCommentIds(tx, companyId, issueId, wake.agentId, queuedCommentIdsFromWakePayload(payload)) : [];
  const [message] = ids.length ? await tx.select({ id: issueComments.id, createdAt: issueComments.createdAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, ids)))
    .orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1) : [];
  if (!task || !message) return null;
  const wait = parseObject(payload.executionWait), heldWait = parseObject(wait.heldWait);
  const save = saves.find(({ hold, stopped, verifiedAt }) => message.createdAt > stopPressedAt(stopped) &&
    ((verifiedAt !== null && message.createdAt < new Date(verifiedAt)) || wait.recoveryActionId === hold.id || heldWait.recoveryActionId === hold.id));
  if (!save || await getExecutionBlocker(tx, companyId, issueId)) return null;

  const { hold, stopped } = save;
  const refuse = (reason: Extract<SavedStopMessage, { start: false }>["reason"]) => ({ start: false as const, reason, stoppedRunId: stopped.id });
  const blocked = task.status === "blocked";
  if (blocked ? !holdOwnsBlockedStatus(hold, task, stopped) : !OPEN_STATUSES.has(task.status)) return refuse(blocked ? "newer_block" : "task_closed");
  if (await changedSinceHandBack(tx, task, wake.agentId, message.id)) return refuse("changed_since_hand_back");
  const decision: SavedDecision = { wakeId: wake.id, sourceRunId: stopped.id, kind: "comment", originalReason: wake.reason,
    // What the request waits on if dispatch hands it back. A lifted Pause's own wait is over.
    wait: { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved.",
      ...(wait.trigger === "pause_lifted" ? heldWait : wait), recoveryActionId: hold.id },
    ...await returnedPersonRetry(tx, issueId, wake),
    status: blocked ? "todo" : task.status, statusVersion: task.statusVersion, lastStatusDecisionId: task.lastStatusDecisionId };
  if (input.releasedBy) await applyReleasingRetry(tx, decision, input.releasedBy, issueId, wake.agentId);
  // Everything but the hold's own block: the assignee, and any Stop since the message.
  if (!await savedReceiptCurrent(tx, { ...task, status: decision.status }, wake.agentId, decision)) return refuse("receipt_not_current");
  // The stopped run's trace is kept first: no successor until its log is final.
  if (stopped.logStore && stopped.logBytes === null) return refuse("stopped_log_not_final");
  return { start: true, stoppedRunId: stopped.id, decision, lift: blocked ? { task, hold, stopped } : null };
}

/** Lift the block the hold still owns for a message that may start, in the transaction that queues its run: the reopen
 * the comment route left to the verified save. Returns the decision at the lifted version. Null when the block is not the
 * hold's to lift, or when the task is no longer as the lift left it; the message then stays saved. */
export async function liftForSavedStopMessage(tx: Db, message: Extract<SavedStopMessage, { start: true }>): Promise<SavedDecision | null> {
  if (!message.lift) return message.decision;
  const { task, hold, stopped } = message.lift;
  const lifted = await liftInterruptionBlock(tx, task, [hold], [stopped], null,
    { reason: "saved_message_after_workspace_save", requestId: message.decision.wakeId });
  if (!lifted) return null;
  const [current] = await tx.select({ status: issues.status, statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId })
    .from(issues).where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id)));
  return current?.status === "todo" && current.statusVersion === lifted.statusVersion ? { ...message.decision, ...current } : null;
}

/** Rebuild a settled native log from the run's own events, as a read of the log does. Never under the task's lock. */
export async function rebuildStoppedRunLog(db: Db, companyId: string, runId: string) {
  const [run] = await db.select({ logStore: heartbeatRuns.logStore, logRef: heartbeatRuns.logRef, logBytes: heartbeatRuns.logBytes })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (run?.logStore !== "s3_segments" || !run.logRef || run.logBytes !== null) return;
  const [{ recoverSettledNativeRunLog }, { getRunLogStore }] = await Promise.all([
    import("./native-runtime/native-run-log-recovery.js"), import("./run-log-store.js")]);
  await recoverSettledNativeRunLog(db, getRunLogStore(), run.logRef).catch(() => logger.warn({ runId,
    reason: "native_run_log_recovery_incomplete" }, "stopped run log is not final yet; its saved message waits"));
}

/** Pi runs of this task that a person stopped before any provider turn, whose files their own no-replay hold keeps. */
async function stoppedSaves(tx: Db, companyId: string, issueId: string, agentId: string) {
  const rows = await tx.select({ hold: issueRecoveryActions, stopped: heartbeatRuns, verifiedAt: sql<string | null>`(
      select max(op.finished_at) from ${workspaceOperations} op where op.company_id = ${heartbeatRuns.companyId}
        and op.heartbeat_run_id = ${heartbeatRuns.id} and op.issue_id = ${issueRecoveryActions.sourceIssueId}
        and op.phase = 'workspace_finalize' and op.status = 'succeeded' and op.metadata->>'owningService' = 'workspace_recovery')` })
    .from(issueRecoveryActions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`))))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
      sql`${issueRecoveryActions.fingerprint} = 'native-workspace:' || ${heartbeatRuns.id}::text`,
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.nativeIssueId, issueId), isNotNull(heartbeatRuns.finishedAt),
      sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,kind}' = 'pi_rpc'`,
      // No executor still owns the stopped run.
      inArray(nativeRunFinalizations.phase, ["terminal_failure", "applied"]), isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId),
      sql`exists (select 1 from ${heartbeatRuns} stopped where stopped.id = ${heartbeatRuns.id} and ${stoppedBeforeProviderTurnCondition()})`))
    .orderBy(desc(heartbeatRuns.finishedAt), desc(heartbeatRuns.id));
  return rows.filter(({ stopped }) => hasAcknowledgedNativeRunStopRequest(stopped) && hasRecordedUserStopRequest(stopped) &&
    parseObject(stopped.resultJson?.nativeCancellation).beforeProviderTurn === true && !stopped.resultJson?.firstTurnDispatchCommitted);
}

function stopPressedAt(stopped: Run): Date {
  const pressed = parseObject(stopped.resultJson?.personStop).requestedAt;
  return typeof pressed === "string" && Number.isFinite(Date.parse(pressed)) ? new Date(pressed) : userStopBoundaryAt(stopped)!;
}

/** The latest run that carried this message was handed back unstarted, and the task has changed since the version that
 * run still owned. Found by the message, not by its request. A person's newer message is the authority to start again. */
async function changedSinceHandBack(tx: Db, task: Task, agentId: string, commentId: string): Promise<boolean> {
  const context = heartbeatRuns.contextSnapshot;
  const [last] = await tx.select({ context, result: heartbeatRuns.resultJson, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.agentId, agentId), eq(boundRunIssueIdSql(), task.id),
    sql`(${context}->>'wakeCommentId' = ${commentId} or (jsonb_typeof(${context}->'wakeCommentIds') = 'array' and ${context}->'wakeCommentIds' ? ${commentId}))`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (last?.result?.savedReceiptReturned !== true || !last.finishedAt) return false;
  const stamp = parseObject(last.context?.savedPersonDecision);
  if (task.statusVersion === (last.result.savedReceiptStatusVersion ?? stamp.statusVersion) &&
      task.lastStatusDecisionId === (stamp.lastStatusDecisionId ?? null)) return false;
  const carried = queuedCommentIdsFromRunContext(last.context);
  const [newer] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, task.companyId), eq(issueComments.issueId, task.id), eq(issueComments.authorType, "user"),
    isNotNull(issueComments.authorUserId), isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt),
    gt(issueComments.createdAt, last.finishedAt), carried.length ? notInArray(issueComments.id, carried) : undefined)).limit(1);
  return !newer;
}

import { and, desc, eq, gt, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
  workspaceOperations, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { isConversation } from "../lib/conversation-wake-policy.js";
import { logger } from "../middleware/logger.js";
import { persistActivity } from "./activity-log.js";
import { hasAcknowledgedNativeRunStopRequest, hasRecordedUserStopRequest } from "./acknowledged-native-stop.js";
import { getExecutionBlocker, stoppedBeforeProviderTurnCondition } from "./execution-blocker.js";
import { isUserCommentContinuationReason } from "./explicit-native-continuation.js";
import { interruptionBlockMayLift, liftInterruptionBlock } from "./interruption-block-release.js";
import { effectivePersonStopPresses } from "./native-runtime/native-person-stop-delivery.js";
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

export type SavedStopMessage = { stoppedRunId: string; holdId: string } & (
  | { start: true; decision: SavedDecision; lift: { task: Task; hold: Hold; stopped: Run; reopens: boolean } | null }
  | { start: false; reason: "task_closed" | "newer_block" | "changed_since_hand_back" | "receipt_not_current" | "stopped_log_not_final" });

/**
 * Whether a person's message saved behind a stopped run's workspace hold may start a run by itself. The one place that
 * decides it: the recovery callback, admission and the release drain all ask here, and this takes the task's lock.
 *
 * It may start a run while the task is open, or blocked only by that hold. Once a run for it was handed back because the
 * task changed, only new input from a person starts it again: a message that still waits and that run did not carry.
 * Nobody reopens a chat for a new message, as the comment route reopens a task. So in a chat that is blocked or in the
 * backlog, a message written after that step is the person's word to go on, and the oldest waiting one starts first.
 * Null means the message is not such a message, or that its save is not verified yet: the caller's ordinary rules
 * apply, and they keep it waiting.
 *
 * The comment route does not reopen a task whose workspace repair is unverified, and explicit continuation no longer
 * takes the hold as its source once the save is verified. So nothing else reopens the task for this message.
 *
 * The hold is the one the message's wait names, also under a Pause, which replaces the wait. Only a message whose wait
 * names none is matched by time. The wait's reason is not read; the request's own reason must be a person's message.
 */
export async function savedStopMessageMayStart(tx: Db, input: { companyId: string; issueId: string; wake: Wake;
  /** The run whose release considers the message, when a release does. */
  releasedBy?: Parameters<typeof applyReleasingRetry>[2] }): Promise<SavedStopMessage | null> {
  const { companyId, issueId, wake } = input;
  const payload = parseObject(wake.payload);
  if (wake.requestedByActorType !== "user" || wake.runId || payload.interactionId || payload.queuedCommentInterrupt ||
      payload.preDispatchInputOnly === true || payload.taskRetry || wake.idempotencyKey?.startsWith("chat-inbound:")) return null;
  const { wakeReason } = parseObject(payload[DEFERRED_WAKE_CONTEXT_KEY]);
  if (!isUserCommentContinuationReason(typeof wakeReason === "string" && wakeReason ? wakeReason : wake.reason)) return null;
  const saves = await stoppedSaves(tx, companyId, issueId, wake.agentId);
  if (!saves.length) return null;
  const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  const ids = task ? await undeliveredLegacyUserCommentIds(tx, companyId, issueId, wake.agentId, queuedCommentIdsFromWakePayload(payload)) : [];
  const [message] = ids.length ? await tx.select({ id: issueComments.id, createdAt: issueComments.createdAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, ids)))
    .orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1) : [];
  if (!task || !message) return null;
  const wait = parseObject(payload.executionWait), heldWait = parseObject(wait.heldWait);
  const named = wait.recoveryActionId ?? heldWait.recoveryActionId;
  const save = saves.find(({ hold, stopped, verifiedAt }) => message.createdAt > stopPressedAt(stopped) &&
    (named ? named === hold.id : verifiedAt !== null && message.createdAt < new Date(verifiedAt)));
  // The hold is this message's authority: it keeps its decision until the caller's transaction ends.
  const hold = save && await lockDecidedHold(tx, save.hold);
  if (!hold || await getExecutionBlocker(tx, companyId, issueId)) return null;

  const { stopped } = save;
  const refuse = (reason: Extract<SavedStopMessage, { start: false }>["reason"]) =>
    ({ start: false as const, reason, stoppedRunId: stopped.id, holdId: hold.id });
  const blocked = task.status === "blocked", owned = blocked && holdOwnsBlockedStatus(hold, task, stopped);
  const lifts = owned && await interruptionBlockMayLift(tx, task, [hold], [stopped]);
  const reopens = !lifts && (blocked || task.status === "backlog") && isConversation(task) && await askedSinceStatus(tx, task, wake.agentId, owned);
  if (!lifts && !reopens && !OPEN_STATUSES.has(task.status)) return refuse(blocked ? "newer_block" : "task_closed");
  if (await changedSinceHandBack(tx, task, wake.agentId, message.id)) return refuse("changed_since_hand_back");
  const decision: SavedDecision = { wakeId: wake.id, sourceRunId: stopped.id, kind: "comment", originalReason: wake.reason,
    // What the request waits on if dispatch hands it back. A lifted Pause's own wait is over, and the next refusal is a first one.
    wait: { ...(wait.trigger === "pause_lifted" ? heldWait : wait), ...waitForStart(hold.id), refusalKept: false },
    ...await returnedPersonRetry(tx, issueId, wake),
    status: lifts || reopens ? "todo" : task.status, statusVersion: task.statusVersion, lastStatusDecisionId: task.lastStatusDecisionId };
  if (input.releasedBy) await applyReleasingRetry(tx, decision, input.releasedBy, issueId, wake.agentId);
  // Everything but the status that admission lifts: the assignee, and any Stop since the message.
  if (!await savedReceiptCurrent(tx, { ...task, status: decision.status }, wake.agentId, decision)) return refuse("receipt_not_current");
  // The stopped run's trace is kept first: no successor until its log is final.
  if (stopped.logStore && stopped.logBytes === null) return refuse("stopped_log_not_final");
  return { start: true, stoppedRunId: stopped.id, holdId: hold.id, decision, lift: lifts || reopens ? { task, hold, stopped, reopens } : null };
}

/** Lift the block the hold still owns for a message that may start, the reopen the comment route left to the verified
 * save, or reopen the chat that the person wrote in again. Admission calls it last, right before it inserts the run, and rolls it back when no run is inserted. Returns the
 * decision at the lifted version. Null when the task is no longer as the lift left it; the message then stays saved. */
export async function liftForSavedStopMessage(tx: Db, message: Extract<SavedStopMessage, { start: true }>): Promise<SavedDecision | null> {
  if (!message.lift) return message.decision;
  const { task, hold, stopped, reopens } = message.lift;
  const lifted = reopens ? await reopenChat(tx, task, message.decision.wakeId)
    : await liftInterruptionBlock(tx, task, [hold], [stopped], null,
      { reason: "saved_message_after_workspace_save", requestId: message.decision.wakeId });
  if (!lifted) return null;
  const [current] = await tx.select({ status: issues.status, statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId })
    .from(issues).where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id)));
  return current?.status === "todo" && current.statusVersion === lifted.statusVersion ? { ...message.decision, ...current } : null;
}

async function reopenChat(tx: Db, task: Task, requestId: string): Promise<{ statusVersion: number } | null> {
  const [reopened] = await tx.update(issues).set({ status: "todo", unblockDescriptor: null, blockedTransitionAt: null, blockedOwnerNotifiedAt: null,
    updatedAt: new Date() }).where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id), eq(issues.status, task.status),
    eq(issues.statusVersion, task.statusVersion))).returning({ statusVersion: issues.statusVersion });
  if (!reopened) return null;
  await persistActivity(tx, { companyId: task.companyId, actorType: "system", actorId: "task-recovery", action: "issue.updated",
    entityType: "issue", entityId: task.id, details: { status: "todo", previousStatus: task.status, reason: "chat_message_after_status_change",
      requestId, _previous: { status: task.status } } });
  return reopened;
}

/** What such a message waits on once its save is verified: a start. A gate that refuses it may write its own reason over
 * this one; `awaitsStart` stays, and the periodic pass over resolved holds sends the message again by it. It does not
 * name `refusalKept`: a try beside the recovery callback can be refused before the callback writes this. */
export const waitForStart = (holdId: string) => ({ reason: "execution_recovery",
  message: "Waiting for execution recovery. Your message is saved.", recoveryActionId: holdId, awaitsStart: true });

/**
 * Whether what admission wrote while it refused this message stays. The passes send the message until it starts, so the
 * first refusal is kept as the record, and a later one only when it changed the task. Otherwise the caller rolls the
 * attempt back: as long as nothing changes, trying again adds nothing, whichever gate refuses.
 */
export async function keepsStartRefusal(tx: Db, companyId: string, issueId: string, message: SavedStopMessage | null): Promise<boolean> {
  if (!message?.start) return true;
  const [task] = await tx.select({ statusVersion: issues.statusVersion }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (task?.statusVersion !== message.decision.statusVersion) return true;
  const wait = sql`coalesce(${agentWakeupRequests.payload}->'executionWait', ${JSON.stringify(waitForStart(message.holdId))}::jsonb)`;
  const first = await tx.update(agentWakeupRequests).set({
    payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait}', ${wait} || '{"refusalKept":true}'::jsonb)`,
  }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, message.decision.wakeId),
    sql`${wait}->'refusalKept' is distinct from 'true'::jsonb`)).returning({ id: agentWakeupRequests.id });
  return first.length > 0;
}

/** Under the task's lock: the hold as it is now, still resolved with no replay. Nobody changes it before the caller commits. */
async function lockDecidedHold(tx: Db, hold: Hold): Promise<Hold | undefined> {
  const [decided] = await tx.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, hold.companyId), eq(issueRecoveryActions.id, hold.id),
    eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"))).for("share");
  return decided;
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

/** When a person last pressed Stop on this run, of the presses that took effect. The run's mark keeps only the first. */
function stopPressedAt(stopped: Run): Date {
  const pressed = Math.max(...effectivePersonStopPresses(stopped).map(press => Date.parse(press.pressedAt)).filter(Number.isFinite));
  return Number.isFinite(pressed) ? new Date(pressed) : userStopBoundaryAt(stopped)!;
}

/** The latest run that carried this message was handed back unstarted, and the task has changed since the version that
 * run still owned. Found by the message, not by its request. */
async function changedSinceHandBack(tx: Db, task: Task, agentId: string, message: string): Promise<boolean> {
  const context = heartbeatRuns.contextSnapshot;
  const [last] = await tx.select({ context, result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.agentId, agentId), eq(boundRunIssueIdSql(), task.id),
    sql`(${context}->>'wakeCommentId' = ${message} or (jsonb_typeof(${context}->'wakeCommentIds') = 'array' and ${context}->'wakeCommentIds' ? ${message}))`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (last?.result?.savedReceiptReturned !== true) return false;
  const stamp = parseObject(last.context?.savedPersonDecision);
  if (task.statusVersion === (last.result.savedReceiptStatusVersion ?? stamp.statusVersion) &&
      task.lastStatusDecisionId === (stamp.lastStatusDecisionId ?? null)) return false;
  return !await newerMessageWaits(tx, task, agentId, message, queuedCommentIdsFromRunContext(last.context));
}

/** A person's newer message, which that run did not carry, still waits for this agent. It starts by its own rules, whether
 * it was written before or after the change, so it is the authority to start the older one first: a newer message never
 * overtakes it. */
async function newerMessageWaits(tx: Db, task: Task, agentId: string, message: string, carried: string[]): Promise<boolean> {
  const others = (await waitingMessages(tx, task, agentId)).filter(id => id !== message && !carried.includes(id));
  if (!others.length) return false;
  const [newer] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, task.companyId), inArray(issueComments.id, others),
    sql`(${issueComments.createdAt}, ${issueComments.id}) > (select sent.created_at, sent.id from ${issueComments} sent where sent.id = ${message})`)).limit(1);
  return Boolean(newer);
}

/** Whether a person's message that still waits was written after the step that set the chat's status. When the version is
 * still that of the hold's own block, only a person's record of blocking it again is such a step. */
async function askedSinceStatus(tx: Db, task: Task, agentId: string, owned: boolean): Promise<boolean> {
  const preflight = eq(activityLog.action, "issue.workspace_preflight_blocked"), written = sql<string>`${activityLog.details}->>'status'`;
  const status = sql<string>`case when ${preflight} then 'blocked' else ${written} end`;
  const [step] = await tx.select({ actorType: activityLog.actorType, at: activityLog.createdAt,
    status }).from(activityLog).where(and(
    eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
    or(preflight, and(eq(activityLog.action, "issue.updated"), sql`${written} is not null`)),
    // One transaction can record two steps at one time (a gate lifts a block and sets its own): the one that stands counts.
  )).orderBy(desc(activityLog.createdAt), desc(sql`${status} = ${task.status}`), desc(activityLog.id)).limit(1);
  const recorded = step?.status === task.status && (!owned || step.actorType === "user") ? step.at : null;
  const at = [recorded, owned ? null : task.blockedTransitionAt].filter(date => date !== null).sort((a, b) => b.getTime() - a.getTime())[0];
  const waiting = at ? await waitingMessages(tx, task, agentId) : [];
  if (!at || !waiting.length) return false;
  const [asked] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, task.companyId), inArray(issueComments.id, waiting), gt(issueComments.createdAt, at))).limit(1);
  return Boolean(asked);
}

/** The messages of people that still wait for this agent on the task, delivered to no run. */
async function waitingMessages(tx: Db, task: Task, agentId: string): Promise<string[]> {
  const requests = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`));
  return undeliveredLegacyUserCommentIds(tx, task.companyId, task.id, agentId,
    requests.flatMap(request => queuedCommentIdsFromWakePayload(request.payload)));
}

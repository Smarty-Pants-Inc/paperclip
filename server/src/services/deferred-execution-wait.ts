import { HttpError } from "../errors.js";
import { and, asc, desc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { afterTransactionCommit, agentWakeupRequests, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { boundedErrorFields } from "../lib/bounded-log.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";
import { parseObject } from "../adapters/utils.js";
import { textAsUuid } from "../database-id-filter.js";
import { logger } from "../middleware/logger.js";
import { isAcknowledgedNativeStop } from "./acknowledged-native-stop.js";
import { agentDirectionCommentIds, overruledAgentDirectionWake } from "./agent-direction.fork.js";
import { endedBeforeStartingWorkSql } from "./fresh-continuation-eligibility.js";
import { publishLiveEvent } from "./live-events.js";
import { personStopOutcome } from "./person-stop-result.js";
import { runOfTaskSql } from "./recovery/task-runs.fork.js";
import { recordedUserStop } from "./run-cancellation.js";
import { savedInputFollowsStops } from "./saved-receipt-authority.js";

/** Admission has saved this refusal on the caller's durable deferred receipt.
 * HTTP callers still receive the existing 409; receipt recovery waits for its
 * owning gate producer instead of treating the refusal as infrastructure debt. */
export class PersistedExecutionWaitRefusal extends HttpError {
  constructor(message: string, details?: unknown) { super(409, message, details); }
}

/** What the page says when admission names no other reason for a message to wait. A recovery is named only when one is open: most of these messages
 * wait only for the run before them to close, and need nobody to repair anything. */
export function unnamedExecutionWait(recoveryActionId: unknown) {
  return { reason: "execution_recovery", message: typeof recoveryActionId === "string" && recoveryActionId ? "Waiting for execution recovery. Your message is saved."
    : "Your message is saved. Your agent takes it as soon as the reply before it is finished." };
}

/** The wait text of a Pause-saved receipt that a recovery hold refused as older than the stopped run. */
export const PAUSE_SAVED_RECOVERY_WAIT_MESSAGE =
  "Saved while the agent was paused. It waits for the previous run's recovery and is sent once recovery allows it.";

/**
 * Save why a deferred request cannot start yet. When the reason changes, the
 * request's task also records an `issue.execution_waiting` activity. Its live
 * event refreshes an open task page, so a person who just pressed Retry sees
 * the kept failure and the named wait (for example the budget) without
 * reloading. Pass `publications` when the caller's transaction is still open;
 * they must be published after it commits.
 */
export async function writeDeferredExecutionWait(db: Db, scope: { companyId: string; requestId: string; issueId?: string; agentId?: string },
  condition: Record<string, unknown>, options: { replace?: boolean; publications?: ActivityPublication[] } = {}) {
  const pending: ActivityPublication[] = [];
  const receipt = and(
    eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.id, scope.requestId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"),
    scope.issueId ? sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}` : undefined,
    scope.agentId ? eq(agentWakeupRequests.agentId, scope.agentId) : undefined,
  );
  const saved = await db.transaction(async tx => {
    const [current] = await tx.select({ payload: agentWakeupRequests.payload, agentId: agentWakeupRequests.agentId }).from(agentWakeupRequests)
      .where(receipt).for("update");
    if (!current) return false;
    const previous = current.payload?.executionWait;
    const previousReason = previous && typeof previous === "object" && !Array.isArray(previous)
      ? (previous as Record<string, unknown>).reason : undefined;
    const reasonChanged = !previous || previousReason !== condition.reason;
    // A receipt that keeps the Resume's claim (savedAtPauseStop) is selected again once nothing
    // holds it, so it is never told to send a new message because it predates the stopped run.
    const marks = previous && typeof previous === "object" && !Array.isArray(previous) ? previous as Record<string, unknown> : {};
    const pauseSaved = marks.savedAtPauseStop === true;
    const written = pauseSaved && condition.reason === "message_predates_stop"
      ? { ...condition, message: PAUSE_SAVED_RECOVERY_WAIT_MESSAGE } : condition;
    if (reasonChanged) await notifyDeferredExecutionWork(tx, scope);
    // A replacement drops the previous refusal's details, but never a Pause's marks on
    // the receipt (savedAtPauseStop, its pause_lifted trigger and status): the Resume
    // still sends it, and a later Pause's stop still keeps it. The new condition wins.
    const previousWait = sql`${agentWakeupRequests.payload}->'executionWait'`;
    const pauseMarks = sql`case when coalesce(${previousWait}->'savedAtPauseStop' = 'true'::jsonb, false)
        or ${previousWait}->>'trigger' = 'pause_lifted'
      then jsonb_strip_nulls(jsonb_build_object('savedAtPauseStop', ${previousWait}->'savedAtPauseStop',
        'trigger', ${previousWait}->'trigger', 'status', ${previousWait}->'status')) else '{}'::jsonb end`;
    const [saved] = await tx.update(agentWakeupRequests).set({
      payload: sql`jsonb_set(coalesce(${agentWakeupRequests.payload}, '{}'::jsonb), '{executionWait}',
        ${options.replace ? pauseMarks : sql`coalesce(${previousWait}, '{}'::jsonb)`}
          || ${JSON.stringify(written)}::jsonb)`,
      updatedAt: new Date(),
    }).where(receipt).returning({ id: agentWakeupRequests.id });
    const issueId = current.payload?.issueId;
    if (saved && reasonChanged && typeof issueId === "string" && issueId && typeof condition.reason === "string") {
      const { publication } = await persistActivity(tx as unknown as Db, { companyId: scope.companyId, actorType: "system",
        actorId: "execution-admission", action: "issue.execution_waiting", entityType: "issue", entityId: issueId,
        agentId: current.agentId, details: { requestId: scope.requestId, reason: condition.reason } });
      pending.push(publication);
    }
    return Boolean(saved);
  });
  if (options.publications) options.publications.push(...pending);
  else for (const publication of pending) publishActivity(publication);
  return saved;
}

const PARKED_NOTICE_TITLES = { blocked: "Agent messages waiting", stopped: "Agent messages waiting for you to write", none: "No agent messages waiting" };

/** Fork: the saved messages that only a person's next message takes along: a person's Stop ended the task's last turn, and nothing of the task is
 * at work, in line or planned. Worked out from what is saved: a reason on the request itself would change what starts. */
async function messagesLeftByStop(tx: Db, scope: { companyId: string; issueId: string }, agentId: string): Promise<string[]> {
  const requests = await tx.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload, at: agentWakeupRequests.requestedAt,
    actorType: agentWakeupRequests.requestedByActorType, actorId: agentWakeupRequests.requestedByActorId,
    wait: sql<string | null>`${agentWakeupRequests.payload}#>>'{executionWait,reason}'`,
    // Its wait names a recovery that is over: the run that this one held.
    heldRunId: sql<string | null>`case when ${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery' then (select coalesce(hold.evidence->>'runId',
      hold.evidence->>'sourceRunId') from issue_recovery_actions hold where hold.company_id = ${scope.companyId} and hold.source_issue_id = ${scope.issueId}
      and hold.id::text = ${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' and hold.status in ('resolved', 'cancelled')) end` }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, agentId), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution', 'claimed')`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`));
  // A request in line, one that says itself what it waits for, and a message that is to be answered now: each still takes the others along.
  if (!requests.length || requests.some(request => request.status !== "deferred_issue_execution" || request.wait && !request.heldRunId || request.payload?.queuedCommentInterrupt)) return [];
  // A run that is live counts as the last one, whenever it was made. Its result can be large, so only the chosen run's is read.
  const last = tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId),
    runOfTaskSql(scope.companyId, scope.issueId), sql`not ${endedBeforeStartingWorkSql("heartbeat_runs")}`))
    .orderBy(sql`(${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')) desc`, desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, nativeIssueId: heartbeatRuns.nativeIssueId,
    finishedAt: heartbeatRuns.finishedAt, resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId), inArray(heartbeatRuns.id, last)));
  // A Pause leaves the same marks, and its Resume goes on. A run that ended well in spite of the Stop hands its queue on.
  if (!run?.finishedAt || !["cancelled", "failed"].includes(run.status) || ["pauseStop", "pauseTurnStop", "treeHoldTurnStop"].some(mark => run.resultJson?.[mark])
    || recordedUserStop(run)?.source !== "operator" && personStopOutcome(run.resultJson) !== "confirmed") return [];
  // Such a recovery hands its queue on, unless it was the stopped run's own and the Stop is confirmed.
  const confirmed = parseObject(run.resultJson?.executionCancellation).state === "acknowledged" || isAcknowledgedNativeStop(run);
  if (requests.some(request => request.heldRunId && (request.heldRunId !== run.id || !confirmed))) return [];
  const ids = [...new Set(requests.flatMap(request => queuedCommentIdsFromWakePayload(request.payload)))];
  // Somebody's own words that the Stop doesn't hold back start by themselves, and so does a comment that broke a run off after it.
  const people = [...requests.filter(request => request.actorType === "user" && !queuedCommentIdsFromWakePayload(request.payload).length),
    ...ids.length ? await tx.select({ at: issueComments.createdAt, actorId: issueComments.authorUserId }).from(issueComments).where(and(
      eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), inArray(sql`${issueComments.id}::text`, ids),
      eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt))) : []];
  for (const { at, actorId } of people)
    if (await savedInputFollowsStops(tx, { companyId: scope.companyId, id: scope.issueId }, agentId, at, run.id, actorId, ids)) return [];
  for (const { payload } of requests) if (typeof payload?.interruptedRunId === "string"
    && (await agentDirectionCommentIds(tx, { ...scope, agentId, commentIds: queuedCommentIdsFromWakePayload(payload) })).length
    && !await overruledAgentDirectionWake(tx, { ...scope, agentId, payload })) return [];
  return ids;
}

/** One durable system notice per task, not per comment or recovery action.
 * The existing task lock serializes count/upsert with admission and restart
 * reconciliation. This is visibility only: no wake, replay, or status change. */
export async function upsertParkedAgentMessageNotice(db: Db, scope: { companyId: string; issueId: string }) {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    // Fork: admission locks the task "for update", so this lock is enough to keep it out. A stronger one would wait here for a comment that is just
    // being saved, while that waits for a caller that has locked the task already.
    const [task] = await tx.select({ status: issues.status, agentId: issues.assigneeAgentId, monitorAt: issues.monitorNextCheckAt }).from(issues)
      .where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("no key update");
    if (!task) return;
    const [notice] = await tx.select({ id: issueComments.id, body: issueComments.body, deletedAt: issueComments.deletedAt,
      title: sql<string>`${issueComments.presentation}->>'title'` })
      .from(issueComments).where(and(eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId),
        eq(issueComments.authorType, "system"), inArray(sql`${issueComments.presentation}->>'title'`, Object.values(PARKED_NOTICE_TITLES))))
      .orderBy(asc(issueComments.createdAt), asc(issueComments.id)).limit(1);
    const blocked = task.status === "blocked", closed = task.status === "done" || task.status === "cancelled";
    if (closed && !notice) return;

    let count = 0;
    if (task.agentId && !closed) {
      const receipts = blocked ? await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, task.agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
        eq(agentWakeupRequests.requestedByActorType, "agent"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
        sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery'`)) : [];
      // A planned check of the task is a turn too, and takes the messages along.
      const ids = blocked ? [...new Set(receipts.flatMap(receipt => queuedCommentIdsFromWakePayload(receipt.payload)))]
        : task.monitorAt ? [] : await messagesLeftByStop(tx, scope, task.agentId);
      const comments = ids.length ? await tx.select({ id: issueComments.id }).from(issueComments).where(and(
        eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId),
        inArray(sql`${issueComments.id}::text`, ids), eq(issueComments.authorType, "agent"),
        ne(issueComments.authorAgentId, task.agentId), isNull(issueComments.deletedAt),
        sql`nullif(trim(${issueComments.body}), '') is not null`)) : [];
      const delivered = await deliveredQueuedCommentIds(tx, { ...scope, agentId: task.agentId, commentIds: comments.map(comment => comment.id) });
      count = comments.filter(comment => !delivered.has(comment.id)).length;
    }
    if (!notice && !count) return;
    const waiting = `${count} ${count === 1 ? "message from an agent is" : "messages from agents are"} waiting`;
    const title = !count ? PARKED_NOTICE_TITLES.none : blocked ? PARKED_NOTICE_TITLES.blocked : PARKED_NOTICE_TITLES.stopped;
    const body = blocked ? count ? `${waiting} until this task is unblocked.` : "No agent messages are waiting for this task to be unblocked."
      : count ? `${waiting}. Send a message, and this task's agent reads ${count === 1 ? "both" : "them all"}.`
        : "No agent messages are waiting for your next message.";
    const presentation = systemNoticePresentation({ tone: count ? "warning" : "neutral", title });
    if (notice) {
      if (notice.body === body && notice.title === title && !notice.deletedAt) return;
      await notifyStatusCardIssueChange(tx, scope.companyId);
      // A new wait begins: the notice goes to the end of the thread, where the person is. Any other change leaves it where it stands.
      const begins = count > 0 && (notice.deletedAt || !/^\d/.test(notice.body));
      await tx.update(issueComments).set({ body, presentation, deletedAt: null, updatedAt: new Date(),
        ...(begins ? { createdAt: sql`clock_timestamp()` } : {}) }).where(and(
        eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), eq(issueComments.id, notice.id)));
    } else {
      await insertIssueComment(tx, { ...scope, authorType: "system", body, presentation });
    }
    // An open page reads the notice now. Only a live event, no activity: a saved one, or a comment's, would also tell people elsewhere and count as new input.
    afterTransactionCommit(() => publishLiveEvent({ companyId: scope.companyId, type: "activity.logged", payload: { actorType: "system", actorId: "execution-admission",
      action: "issue.waiting_notice_written", entityType: "issue", entityId: scope.issueId } }));
  });
}

/** Fork: saved requests were cancelled together, not by their tasks: the notices of those tasks follow. After the commit, each by itself, because the
 * caller has locked the requests, and admission locks a task before its requests. */
export function noticesFollowCancelledRequests(db: Db, requestIds: string[]) {
  if (requestIds.length) afterTransactionCommit(() => void (async () => {
    const tasks = await db.selectDistinct({ companyId: issueComments.companyId, issueId: issueComments.issueId }).from(agentWakeupRequests)
      .innerJoin(issueComments, and(eq(issueComments.companyId, agentWakeupRequests.companyId), eq(issueComments.authorType, "system"),
        eq(issueComments.issueId, textAsUuid(sql`${agentWakeupRequests.payload}->>'issueId'`)),
        inArray(sql`${issueComments.presentation}->>'title'`, Object.values(PARKED_NOTICE_TITLES))))
      .where(inArray(agentWakeupRequests.id, requestIds));
    for (const task of tasks) await upsertParkedAgentMessageNotice(db, task)
      .catch(error => logger.warn({ ...task, ...boundedErrorFields(error) }, "waiting-agent notice could not follow its cancelled request"));
  })().catch(error => logger.warn(boundedErrorFields(error), "waiting-agent notices could not follow their cancelled requests")));
}

export async function releaseDecisionHeldExecution(tx: object, scope: { companyId: string; issueId?: string | null }) {
  if (!scope.issueId) return;
  const db = tx as Pick<Db, "select" | "update">;
  await db.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
  const held = and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
    sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'decision_pending'`);
  const receipts = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(held).for("update");
  if (!receipts.length) return;
  for (const { id } of receipts) await notifyDeferredExecutionWork(tx, { companyId: scope.companyId, requestId: id });
  await db.update(agentWakeupRequests).set({
    payload: sql`${agentWakeupRequests.payload} - 'executionWait'`,
    updatedAt: new Date(),
  }).where(and(held, inArray(agentWakeupRequests.id, receipts.map(receipt => receipt.id))));
}

import { HttpError } from "../errors.js";
import { and, asc, eq, inArray, isNull, ne, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { needsReplayGrant, waitingAfterRepair } from "./replay-held-obligation.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { deliveredQueuedCommentIds } from "./queued-comment-delivery.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { persistActivity, publishActivity, type ActivityPublication } from "./activity-log.js";

/** Admission has saved this refusal on the caller's durable deferred receipt.
 * HTTP callers still receive the existing 409; receipt recovery waits for its
 * owning gate producer instead of treating the refusal as infrastructure debt. */
export class PersistedExecutionWaitRefusal extends HttpError {
  constructor(message: string, details?: unknown) { super(409, message, details); }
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

/** One durable system notice per task, not per comment or recovery action.
 * The existing task lock serializes count/upsert with admission and restart
 * reconciliation. This is visibility only: no wake, replay, or status change. */
export async function upsertParkedAgentMessageNotice(db: Db, scope: { companyId: string; issueId: string }) {
  const title = "Agent messages waiting", waiting = "Task waiting after file repair", released = "File repair recorded";
  const withdrawn = "Task waiting for direction", resumed = "Recovery wait ended";
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [task] = await tx.select({ status: issues.status, agentId: issues.assigneeAgentId,
      report: sql<boolean>`exists (select 1 from ${agentWakeupRequests}
        where ${agentWakeupRequests.companyId} = ${scope.companyId} and ${agentWakeupRequests.agentId} = ${issues.assigneeAgentId}
          and ${agentWakeupRequests.status} = 'deferred_issue_execution' and ${agentWakeupRequests.runId} is null
          and ${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId} and ${agentWakeupRequests.payload} ? 'replayInputOnlyAt'
          and ${agentWakeupRequests.payload}#>>'{_paperclipWakeContext,wakeReason}' = 'issue_children_completed')`,
      hold: sql<{ id: string; repair: boolean } | null>`(select jsonb_build_object(
        'id', ${issueRecoveryActions.id}, 'repair', ${waitingAfterRepair()}) from ${issueRecoveryActions}
        where ${issueRecoveryActions.companyId} = ${scope.companyId} and ${issueRecoveryActions.sourceIssueId} = ${scope.issueId}
        and ${issueRecoveryActions.returnOwnerAgentId} = ${issues.assigneeAgentId} and ${issueRecoveryActions.status} = 'resolved'
        and ${needsReplayGrant()} order by ${issueRecoveryActions.updatedAt} desc limit 1)`,
    }).from(issues)
      .where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
    if (!task) return;
    const [notice] = await tx.select({ id: issueComments.id, body: issueComments.body, deletedAt: issueComments.deletedAt,
      presentation: issueComments.presentation })
      .from(issueComments).where(and(eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId),
        eq(issueComments.authorType, "system"), inArray(sql`${issueComments.presentation}->>'title'`, [title, waiting, released, withdrawn, resumed])))
      .orderBy(asc(issueComments.createdAt), asc(issueComments.id)).limit(1);
    const hold = ["todo", "in_progress", "blocked"].includes(task.status) ? task.hold : null;
    if (task.status !== "blocked" && !notice && !hold && !task.report) return;

    let count = 0;
    let senders: string[] = [];
    if ((task.status === "blocked" || hold) && task.agentId) {
      const receipts = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, task.agentId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
        eq(agentWakeupRequests.requestedByActorType, "agent"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
        hold ? sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' = ${hold.id}` : undefined,
        sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery'`));
      const ids = [...new Set(receipts.flatMap(receipt => queuedCommentIdsFromWakePayload(receipt.payload)))];
      const comments = ids.length ? await tx.select({ id: issueComments.id, sender: agents.name }).from(issueComments)
        .leftJoin(agents, and(eq(agents.companyId, scope.companyId), eq(agents.id, issueComments.authorAgentId))).where(and(
        eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId),
        inArray(sql`${issueComments.id}::text`, ids), eq(issueComments.authorType, "agent"),
        ne(issueComments.authorAgentId, task.agentId), isNull(issueComments.deletedAt),
        sql`nullif(trim(${issueComments.body}), '') is not null`)) : [];
      const delivered = await deliveredQueuedCommentIds(tx, { ...scope, agentId: task.agentId, commentIds: comments.map(comment => comment.id) });
      const pending = comments.filter(comment => !delivered.has(comment.id));
      count = pending.length;
      if (hold) senders = [...new Set(pending.map(comment => comment.sender ?? "another agent"))].sort();
    }
    if (!notice && !count && !hold && !task.report) return;
    const prior = notice?.presentation?.title;
    const afterRepair = prior === waiting || prior === released;
    const afterWithdrawal = prior === withdrawn || prior === resumed;
    const heading = hold ? (hold.repair ? waiting : withdrawn)
      : !task.report && task.status !== "blocked" && afterRepair ? released
      : !task.report && task.status !== "blocked" && afterWithdrawal ? resumed : title;
    const presentation = { ...systemNoticePresentation({ tone: "warning", title: heading }), detailsDefaultOpen: Boolean(hold || task.report) };
    const report = "A child report is waiting.";
    const body = hold
      ? (hold.repair ? "The files were repaired. Work has not restarted. " : "The previous instruction to continue is no longer current. ")
        + (task.status === "blocked" ? "Unblock the task to continue."
          : hold.repair ? "Send a new message or choose Retry to continue." : "Send a new message to continue.")
        + (count ? ` ${count} ${count === 1 ? "message is" : "messages are"} waiting from ${senders.join(", ")}.` : "")
        + (task.report ? ` ${report}` : "")
      : task.report ? `${report} ${task.status === "blocked" ? "Unblock the task" : "Send a new message"} to continue.`
      : heading === released ? "The file repair was recorded."
      : heading === resumed ? "This task is no longer waiting for that recovery decision."
      : task.status !== "blocked"
      ? "This task is no longer blocked. Saved agent messages follow normal execution admission."
      : count ? `${count} ${count === 1 ? "message from an agent is" : "messages from agents are"} waiting until this task is unblocked.`
        : "No agent messages are waiting for this task to be unblocked.";
    if (notice) {
      if (notice.body === body && notice.presentation?.title === presentation.title && !notice.deletedAt) return;
      await notifyStatusCardIssueChange(tx, scope.companyId);
      await tx.update(issueComments).set({ body, presentation, deletedAt: null, updatedAt: new Date() }).where(and(
        eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), eq(issueComments.id, notice.id)));
    } else {
      await insertIssueComment(tx, { ...scope, authorType: "system", body, presentation });
    }
  });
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

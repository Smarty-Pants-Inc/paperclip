import { and, asc, desc, eq, gt, inArray, isNotNull, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, boardEvents, chatDeliveries, chatMessageLinks, documentAnnotationCommentReactions, emailMessages, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueQuestionResponseDeliveries, issueRecoveryActions, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { conflict, HttpError } from "../errors.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { hasCommittedIssueDeliveryOwner } from "./conversation-owed-input.js";
import { notifyDeferredExecutionEligibility, notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { endedBeforeStartingWorkSql } from "./fresh-continuation-eligibility.js";
import { deliveredQueuedCommentIds, personAuthorSql } from "./queued-comment-delivery.js";
import { recordedUserStop } from "./run-cancellation.js";
import { notifyRunDispatch } from "./run-dispatch-notifications.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { deferredWorkIntentWait } from "./work-intent-outbox.js";

type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "assigneeAgentId" | "executionRunId">;
/** What brings messages to an agent: a saved wake, or a run. `retry`: a person has asked for it. `starting`: a run at work whose turn hasn't begun. */
type Carrier = { agentId: string; commentIds: unknown[]; answer: Record<string, unknown>; context: Record<string, unknown>; retry: boolean; starting?: boolean };

const REFUSED = "person_message_waits";
const record = (value: unknown) => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
/** A person's press on Retry. The server uses the same kind of wake for a start of its own, and names itself in it. */
const personsRetry = sql<boolean>`(${agentWakeupRequests.requestedByActorType} = 'user' and ${agentWakeupRequests.reason} in ('task_retry', 'retry_failed_run')
  and ${agentWakeupRequests.payload}#>>'{taskRetry,initiatedBy}' is null)`;
/** Longer than it takes from saving what a person sends until a start names it. */
const JUST_NOW = sql`now() - interval '30 seconds'`;
const RUN_IS_OVER = new Set(["succeeded", "interrupted", "failed", "cancelled", "timed_out"]);

/** The runs of this task, looked up by each way in which a run names its task, over that way's own index. */
const runsOfTask = ({ companyId, id }: Task) => sql`${heartbeatRuns.id} = any(array(select native.id from heartbeat_runs native where native.company_id = ${companyId} and native.native_issue_id = ${id}
  union select bound.id from heartbeat_runs bound where bound.company_id = ${companyId} and bound.issue_id = ${id}
  union select named.id from heartbeat_runs named where named.company_id = ${companyId} and named.context_snapshot->>'issueId' = ${id}))`;

/** This run's turn has begun, so it has received what it brings. Before that it only prepares: its sandbox, its files, its session. */
const turnHasBegun = (run: SQL) => sql<boolean>`exists (select 1 from ${heartbeatRunEvents} began where began.company_id = ${run}.company_id
  and began.run_id = ${run}.id and began.event_type in ('turn.accepted', 'turn.started', 'adapter.invoke'))`;

/** Everything that is still to bring messages to an agent on this task. The run that asks is at work: it has received what it brings itself. */
async function carriers(db: Db, task: Task, asking: string | null): Promise<Carrier[]> {
  const { companyId, id: issueId } = task;
  const runs = await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
    begun: sql<boolean>`(${heartbeatRuns.status} = 'running' and ${turnHasBegun(sql`${heartbeatRuns}`)})` }).from(heartbeatRuns)
    .innerJoin(agents, eq(agents.id, heartbeatRuns.agentId))
    .where(and(eq(heartbeatRuns.companyId, companyId), runsOfTask(task), ne(agents.status, "terminated")))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id));
  // A run that has begun or succeeded has read the task up to its start: what a run before it left behind has reached the agent with it.
  const upToDate = new Set<string>();
  const open = runs.filter(run => {
    if (run.status === "succeeded" || run.begun || run.id === asking) upToDate.add(run.agentId);
    else return !RUN_IS_OVER.has(run.status) || !upToDate.has(run.agentId);
  });
  const result = heartbeatRuns.resultJson;
  const details = new Map((open.length ? await db.select({ id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot,
    gaveWay: endedBeforeStartingWorkSql("heartbeat_runs") as SQL<boolean>,
    retry: sql<boolean>`exists (select 1 from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${companyId}
      and (${agentWakeupRequests.id} = ${heartbeatRuns.wakeupRequestId} or ${agentWakeupRequests.runId} = ${heartbeatRuns.id}) and ${personsRetry})`,
    stop: sql<Record<string, unknown>>`jsonb_build_object('cancellation', ${result}->'cancellation', 'personStop', ${result}->'personStop')`,
  }).from(heartbeatRuns).where(inArray(heartbeatRuns.id, open.map(run => run.id))) : []).map(run => [run.id, run]));
  const wakes = await db.select({ agentId: agentWakeupRequests.agentId, reason: agentWakeupRequests.reason, payload: agentWakeupRequests.payload, retry: personsRetry })
    .from(agentWakeupRequests).innerJoin(agents, eq(agents.id, agentWakeupRequests.agentId)).where(and(
      eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      sql`${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution', 'claimed')`, isNull(agentWakeupRequests.runId),
      ne(agents.status, "terminated")));

  const sure: Carrier[] = [], ifTheTaskGoesOn: Carrier[] = [];
  for (const wake of wakes) {
    const context = record(wake.payload?._paperclipWakeContext), reason = String(context.wakeReason ?? wake.reason);
    // A plain message to an agent that doesn't have the task any more starts nothing: the task's next owner reads it.
    if (wake.agentId !== task.assigneeAgentId && ["issue_commented", "issue_reopened_via_comment"].includes(reason)) continue;
    const carrier = { agentId: wake.agentId, answer: { ...wake.payload }, context, retry: wake.retry,
      commentIds: [...queuedCommentIdsFromWakePayload(wake.payload), wake.payload?.commentId, wake.payload?.wakeCommentId, context.wakeCommentId] };
    // Input of a start that fell before its turn: it starts nothing itself and goes along with the task's next run.
    (wake.payload?.preDispatchInputOnly === true ? ifTheTaskGoesOn : sure).push(carrier);
  }
  const stopped = new Set<string>();
  for (const run of open) {
    const detail = details.get(run.id), context = record(detail?.context);
    const carrier = { agentId: run.agentId, commentIds: [...queuedCommentIdsFromRunContext(context), context.wakeCommentId, context.commentId],
      answer: { mutation: "interaction", interactionId: context.interactionId, interactionStatus: context.interactionStatus }, context,
      retry: Boolean(detail?.retry) && !RUN_IS_OVER.has(run.status), starting: run.status === "running" };
    if (!RUN_IS_OVER.has(run.status)) { sure.push(carrier); continue; }
    // It ended without an answer. A person's Stop gives its messages back to the person; otherwise the next try brings them.
    if (recordedUserStop({ status: run.status, resultJson: detail?.stop ?? null }) || detail?.stop?.personStop) stopped.add(run.agentId);
    if (stopped.has(run.agentId) || (run.status === "cancelled" && !detail?.gaveWay)) continue;
    if (run.id === task.executionRunId) sure.push(carrier);
    else if (run.agentId === task.assigneeAgentId) ifTheTaskGoesOn.push(carrier);
  }
  return ifTheTaskGoesOn.length && await goesOn(db, task) ? [...sure, ...ifTheTaskGoesOn] : sure;
}

/** Whether the task's agent gets another turn on it: the server sees to that for a task in work, or a recovery is open or already planned. */
async function goesOn(db: Db, task: Task) {
  if (["todo", "in_progress"].includes(task.status)) return true;
  const [recovery] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
    inArray(issueRecoveryActions.status, ["active", "escalated"]))).limit(1);
  return Boolean(recovery) || hasCommittedIssueDeliveryOwner(db, task.companyId, task.id);
}

/** The comment holds an e-mail that came in, and no automatic one. */
const personsEmail = sql`(${issueComments.authorType} = 'system' and exists (select 1 from ${chatMessageLinks} link join ${emailMessages} mail
  on mail.company_id = link.company_id and mail.endpoint_id = link.endpoint_id and mail.provider_message_id = link.provider_message_id
  where link.company_id = ${issueComments.companyId} and link.comment_id = ${issueComments.id} and mail.direction = 'inbound' and not mail.automatic))`;

/** An event of GitHub's wrote the comment by itself, such as the request for an automatic review. It can stand in a person's name, but it is nobody's word. */
const wroteItself = sql`exists (select 1 from ${chatMessageLinks} link join ${chatDeliveries} delivery on delivery.id = link.delivery_id and delivery.company_id = link.company_id
  where link.company_id = ${issueComments.companyId} and link.comment_id = ${issueComments.id}
    and delivery.normalized_event ?| array['githubAutomatic', 'githubIssue'] and not delivery.normalized_event ? 'githubManual')`;
/** A person's own words, in whatever way they came. */
const personsWords = ({ companyId, id }: Task) => and(or(personAuthorSql(companyId, id), personsEmail), sql`not ${wroteItself}`,
  isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt));

/** No start, saved or begun, names this message or card. */
const unnamed = ({ companyId, id }: Task, sent: SQL) => sql`not exists (select 1 from ${agentWakeupRequests} where ${agentWakeupRequests.companyId} = ${companyId}
  and ${agentWakeupRequests.payload}->>'issueId' = ${id} and strpos(${agentWakeupRequests.payload}::text, ${sent}::text) > 0)`;
/** A run was at work on the task when the comment was written. */
const someoneWasAtWork = (task: Task) => sql`exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${task.companyId} and ${runsOfTask(task)}
  and ${heartbeatRuns.startedAt} <= ${issueComments.createdAt} and coalesce(${heartbeatRuns.finishedAt}, now()) >= ${issueComments.createdAt})`;

/**
 * What a person sent a moment ago and no start names yet: a message or a card. A run that was at work then has taken the message in, or it waits behind that
 * run. On a task without an agent no start will ever name it: see waitsForNextAgent for what comes after that moment.
 */
async function justSent(db: Db, task: Task): Promise<"answer" | "message" | null> {
  const { companyId, id: issueId } = task, card = issueThreadInteractions;
  // The answer to a question is delivered by a record of its own. Another card's answer has none.
  const delivery = (status: SQL) => sql`exists (select 1 from ${issueQuestionResponseDeliveries} sent where sent.interaction_id = ${card.id} and ${status})`;
  const [answer] = await db.select({ by: card.resolvedByUserId }).from(card).where(and(eq(card.companyId, companyId), eq(card.issueId, issueId), isNotNull(card.resolvedByUserId),
    or(delivery(sql`sent.status in ('pending', 'delivering')`),
      and(sql`not ${delivery(sql`true`)}`, gt(card.resolvedAt, JUST_NOW), unnamed(task, sql`${card.id}`),
        or(eq(card.continuationPolicy, "wake_assignee"), and(eq(card.continuationPolicy, "wake_assignee_on_accept"), eq(card.status, "accepted"))))))).limit(1);
  if (answer?.by) return "answer";
  const [message] = await db.select({ by: issueComments.authorType }).from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    gt(issueComments.createdAt, JUST_NOW), personsWords(task), unnamed(task, sql`${issueComments.id}`), sql`not ${someoneWasAtWork(task)}`)).limit(1);
  return message?.by ? "message" : null;
}

const CLOSED = sql`('done', 'cancelled')`;
const statusSince = (entry: SQL) => sql`coalesce(${entry}.details#>>'{changes,status,to}', ${entry}.details->>'status')`;
const statusBefore = (entry: SQL) => sql`coalesce(${entry}.details#>>'{changes,status,from}', ${entry}.details#>>'{_previous,status}',
  ${entry}.details->>'reopenedFrom', ${entry}.details->>'previousStatus')`;
/** The task was closed at this entry of its log, or opened again. Only the change's own entry counts: a comment's repeats the change, and comes after it. */
const closedIt = (entry: SQL) => sql`(${entry}.action in ('issue.completed', 'issue.cancelled')
  or (${entry}.action = 'issue.updated' and ${statusSince(entry)} in ${CLOSED} and ${statusBefore(entry)} not in ${CLOSED}))`;
const openedItAgain = (entry: SQL) => sql`(${entry}.action in ('issue.updated', 'issue.reopened', 'issue.reopened_for_resume')
  and ${statusSince(entry)} not in ${CLOSED} and ${statusBefore(entry)} in ${CLOSED})`;

/**
 * What a person sent while the task had no agent. No start names it, and it can take hours until somebody takes the task up and reads it: the agent of its
 * channel, or a worker that claims it, from the channel or from the company's queue. "next": the task still has no agent. "message": it has one now, whose
 * start hasn't begun.
 *
 * Nothing waits for good. What an agent has had since doesn't count: a run's turn has begun, or a worker has claimed the task and kept it. (A worker whose
 * claim ran out may have read nothing.) Nor does what was never meant for one: a note on a closed task that was opened again later, and an answer that the
 * card says nobody waits for.
 */
async function waitsForNextAgent(db: Db, task: Task, asking: string | null, startWaits: boolean): Promise<"message" | "next" | null> {
  const { companyId, id: issueId, assigneeAgentId } = task, card = issueThreadInteractions;
  if (["done", "cancelled"].includes(task.status) || (assigneeAgentId && !startWaits)) return null;
  if (!assigneeAgentId) {
    // A person has the task, or the run that asks belongs to the worker that has claimed it and is at work on it.
    const [free] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId),
      isNull(issues.assigneeUserId), isNull(issues.hiddenAt), isNull(issues.conversationAgentId),
      sql`not exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.id} = ${asking} and ${heartbeatRuns.agentId} = ${issues.claimHolderAgentId})`));
    if (!free) return null;
  }
  const ofTask = (entry: SQL) => sql`${entry}.company_id = ${companyId} and ${entry}.entity_type = 'issue' and ${entry}.entity_id = ${issueId}`;
  const takenUp = sql`greatest(
    (select max(coalesce(${heartbeatRuns.startedAt}, ${heartbeatRuns.createdAt})) from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${companyId} and ${runsOfTask(task)}
      and (${heartbeatRuns.id} = ${asking} or ${heartbeatRuns.status} = 'succeeded' or (${heartbeatRuns.status} = 'running' and ${turnHasBegun(sql`${heartbeatRuns}`)})
        /* A person's Stop gives its messages back to the person (recordedUserStop). */
        or (${heartbeatRuns.status} in ('cancelled', 'failed') and (${heartbeatRuns.resultJson} ? 'personStop'
          or (${heartbeatRuns.resultJson}#>>'{cancellation,initiator,type}' = 'user' and ${heartbeatRuns.resultJson}#>>'{cancellation,source}' in ('operator', 'queued_message')))))),
    (select max(claimed.created_at) from ${activityLog} claimed where ${ofTask(sql`claimed`)} and claimed.action = 'issue.claimed'
      and not exists (select 1 from ${boardEvents} ran_out where ran_out.company_id = ${companyId} and ran_out.issue_id = ${issueId}
        and ran_out.event_type in ('task.lease_expired_requeued', 'task.lease_poison_blocked')
        and ran_out.payload->'claimEpoch' = to_jsonb((claimed.details->>'claimEpoch')::bigint + 1))))`;
  const waits = (sentAt: typeof issueComments.createdAt | typeof card.resolvedAt) => sql`(${sentAt} > coalesce(${takenUp}, '-infinity'::timestamptz)
    and not exists (select 1 from ${activityLog} opened where ${ofTask(sql`opened`)} and opened.created_at > ${sentAt} and ${openedItAgain(sql`opened`)}
      and not exists (select 1 from ${activityLog} closed where ${ofTask(sql`closed`)} and closed.created_at > ${sentAt} and closed.created_at < opened.created_at and ${closedIt(sql`closed`)})))`;
  // Once the task has an agent, a start of its own brings what is sent from then on. Only what no start names is left from before.
  const left = (id: SQL) => assigneeAgentId ? unnamed(task, id) : undefined;

  const [answer] = await db.select({ id: card.id }).from(card).where(and(eq(card.companyId, companyId), eq(card.issueId, issueId), isNotNull(card.resolvedByUserId),
    or(and(inArray(card.status, ["answered", "accepted", "rejected"]), sql`${card.continuationPolicy} in ('wake_assignee', 'requeue_on_resolve')`),
      and(eq(card.status, "accepted"), eq(card.continuationPolicy, "wake_assignee_on_accept"))), waits(card.resolvedAt), left(sql`${card.id}`),
    sql`not exists (select 1 from ${issueQuestionResponseDeliveries} sent join ${heartbeatRuns} reader on reader.id = sent.target_run_id
      where sent.interaction_id = ${card.id} and sent.status = 'delivered' and reader.status in ('running', 'succeeded'))`)).limit(1);
  const kind = assigneeAgentId ? "message" : "next";
  if (answer) return kind;
  const sent = await db.select({ id: issueComments.id, at: issueComments.createdAt }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), personsWords(task), waits(issueComments.createdAt), left(sql`${issueComments.id}`),
    assigneeAgentId ? sql`not ${someoneWasAtWork(task)}` : undefined)).orderBy(asc(issueComments.createdAt));
  if (!sent.length) return null;
  // A run that was at work when she wrote can have taken her words into its turn, and the task has lost its agent since.
  const since = await db.selectDistinct({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), runsOfTask(task),
    eq(heartbeatRuns.status, "succeeded"), sql`${heartbeatRuns.finishedAt} >= ${sent[0]!.at.toISOString()}::timestamptz`));
  const unheard = new Set(sent.map(({ id }) => id));
  for (const { agentId } of since) for (const id of await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: [...unheard] })) unheard.delete(id);
  return unheard.size ? kind : null;
}

/** What of a person has reached no run yet, though one still will: an answer to a card, or a message. What nobody brings any more doesn't count. */
async function whatWaits(db: Db, task: Task, asking: string | null): Promise<"answer" | "message" | "next" | null> {
  const { companyId, id: issueId } = task, all = await carriers(db, task, asking);
  for (const { answer, starting } of all) {
    if (typeof answer.interactionId !== "string" || !isUuidLike(answer.interactionId)) continue;
    // Loaded here: it reads the queue's own modules, and those read the task service, which asks this question.
    const { readQueuedInteractionResponse } = await import("./queued-interaction-response.js");
    const [answered] = starting ? await db.select({ by: issueThreadInteractions.resolvedByUserId }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.id, answer.interactionId),
      isNotNull(issueThreadInteractions.resolvedByUserId))) : [{ by: (await readQueuedInteractionResponse(db, companyId, issueId, answer))?.comment.authorUserId }];
    if (answered?.by) return "answer";
  }
  const byAgent = new Map<string, Set<string>>();
  for (const { agentId, commentIds } of all) for (const id of commentIds)
    if (typeof id === "string" && isUuidLike(id)) byAgent.set(agentId, (byAgent.get(agentId) ?? new Set()).add(id));
  for (const [agentId, ids] of byAgent) {
    const written = (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
      eq(issueComments.issueId, issueId), inArray(issueComments.id, [...ids]), personsWords(task)))).map(comment => comment.id);
    const received = await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: written });
    if (written.some(id => !received.has(id))) return "message";
  }
  for (const { retry, context: { annotationReaction, annotationCommentId: commentId, annotationReactionUserId: actorId } } of all) {
    if (retry) return "message";
    // A person has put a question mark on a remark in one of the task's documents.
    if (annotationReaction !== "question" || typeof commentId !== "string" || !isUuidLike(commentId) || typeof actorId !== "string") continue;
    const mark = documentAnnotationCommentReactions;
    if ((await db.select({ id: mark.id }).from(mark).where(and(eq(mark.companyId, companyId), eq(mark.commentId, commentId), eq(mark.actorType, "user"),
      eq(mark.actorId, actorId), eq(mark.reaction, "question"), isNull(mark.removedAt))).limit(1)).length) return "message";
  }
  return await justSent(db, task) ?? waitsForNextAgent(db, task, asking, all.some(({ agentId }) => agentId === task.assigneeAgentId));
}

type Change = { status?: unknown; assigneeAgentId?: string | null; blockedByIssueIds?: string[]; /** The task is given back: it has no agent any more. */ givenBack?: boolean };
/**
 * Whether a change ends what is to bring her words. On a task without an agent that is the next agent ("next"), and only a closed task gets none.
 * Otherwise it is a start. Nothing starts on a closed task. A task that is put aside, or gets a new blocker, throws
 * an answer's start away, and a next try as well. To do throws an answer's start away once the task has been worked on, unless the task goes to another
 * agent with it. After the task's own run it is different: the server opens a task that is done again for her words.
 */
function endsHerStart(task: Task, { status, assigneeAgentId, blockedByIssueIds, givenBack }: Change, ownRun: boolean, waits: "answer" | "message" | "next") {
  const next = status === task.status ? undefined : status;
  const handedOn = task.assigneeAgentId !== null && assigneeAgentId !== undefined && assigneeAgentId !== task.assigneeAgentId;
  if (next === "cancelled") return true;
  if (waits === "next") return next === "done" && !ownRun;
  if (waits === "answer" && next === "todo" && !handedOn) return true;
  if (ownRun) return waits === "answer" && ["backlog", "blocked"].includes(String(next));
  // Handed on by another run, the task leaves the start behind.
  if (handedOn) return true;
  return ["done", "backlog", "blocked"].includes(String(next)) || Boolean(blockedByIssueIds?.length) || givenBack === true;
}

/**
 * Fork: while a person's message or answer on this task has reached no run yet, a run may not make a change that ends what is to bring it: nobody
 * would hear her. A run that only holds the task, after a checkout, doesn't work on it: her message waits behind that run and is heard once it is
 * over. `runId` is the run that asks; null: a run that is known to work on another task, or an agent without a run. The answer that counts is the one
 * given under the task's lock, where the change is saved.
 */
export async function assertNoPersonMessageWaits(db: Db, task: Task, change: Change, runId: string | null) {
  // Nothing is read for a change that is always allowed.
  if (!endsHerStart(task, change, false, "answer")) return;
  const [run] = runId ? await db.select({ worksOn: boundRunIssueIdSql() }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)) : [];
  const ownRun = run?.worksOn === task.id;
  if (ownRun && !endsHerStart(task, change, true, "answer")) return;
  const waits = await whatWaits(db, task, runId);
  if (!waits || !endsHerStart(task, change, ownRun, waits)) return;
  throw conflict(ownRun
    ? "What a person sent to this task hasn't reached you yet, so this run can't end or put aside the task in this way. Nothing was changed. Report your " +
      "work and end your turn as usual: the next run on this task reads it."
    : waits === "next" ? "What a person sent to this task hasn't reached any agent yet. The task has no agent, and the next one that takes it up reads it. Nothing was " +
      "changed. Leave the task as it is, don't try again, and go on with the rest of your work as usual. Only if the task is yours to decide: take it up first, by a claim " +
      "or a checkout, and read what was sent. Then you can close it. A person can still make the change."
    : "What a person sent to this task hasn't reached the task's agent yet, and this change would end what is to bring it. Nothing was changed. Leave the " +
      "task as it is: the agent's next run on it reads it. Don't try again, and go on with the rest of your work as usual. A person can still make the change.",
  { code: REFUSED });
}
export const isPersonMessageWaits = (error: unknown) => error instanceof HttpError && record(error.details).code === REFUSED;

/**
 * Fork: this request took a free task for its run, and is then refused, because a person's message arrived in between. The task is given back, so that
 * the message needn't wait until that run is over. What was put off behind the run starts now.
 */
export async function giveTaskBack(db: Db, { companyId, issueId, runId }: { companyId: string; issueId: string; runId: string }) {
  await db.transaction(async tx => {
    const holds = and(eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.checkoutRunId, runId), eq(issues.executionRunId, runId));
    if (!(await tx.select({ id: issues.id }).from(issues).where(holds).for("no key update")).length) return;
    await notifyRunDispatch(tx, { companyId, issueId });
    await notifyDeferredExecutionEligibility(tx, { companyId });
    await tx.update(issues).set({ checkoutRunId: null, executionRunId: null, executionAgentNameKey: null, executionLockedAt: null, updatedAt: new Date() }).where(holds);
    // Without a hold that it waits for, the worker for saved requests starts it.
    const executionWait = deferredWorkIntentWait("wake_lost", "The run before it has given the task back.");
    const waiting = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId),
      eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->'executionWait' is null`)).orderBy(asc(agentWakeupRequests.id)).for("update");
    for (const { id } of waiting) {
      await tx.update(agentWakeupRequests).set({ updatedAt: new Date(), payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({ executionWait })}::jsonb` })
        .where(eq(agentWakeupRequests.id, id));
      await notifyDeferredExecutionWork(tx, { companyId, requestId: id, immediate: true });
    }
  });
}

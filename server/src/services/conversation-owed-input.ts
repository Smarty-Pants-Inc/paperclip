import { and, asc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { directHumanCommentCondition } from "./issue-participation.js";

/** A resource-recovery receipt is not a delivery receipt. Only committed work
 * can promise another turn. Correlated with the current issue/assignee; no
 * historical completed wake, coalesced action or future recovery check owns it.
 * Qualify outer columns explicitly: Drizzle unqualifies selected SQL columns. */
function committedDeliveryOwner() {
  return sql<boolean>`(
    exists (select 1 from agent_wakeup_requests w
      where w.company_id = issues.company_id and w.agent_id = issues.assignee_agent_id
        and w.payload->>'issueId' = issues.id::text
        and w.status in ('queued', 'deferred_issue_execution')
        and coalesce(w.payload->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb
        -- A completion report carries no person input and its reply answers none (chat-completion-delivery.ts).
        and not (w.requested_by_actor_type = 'system' and coalesce(w.payload ? 'chatCompletionDeliveryIds', false)))
    or exists (select 1 from heartbeat_runs r
      where r.company_id = issues.company_id and r.agent_id = issues.assignee_agent_id
        and coalesce(r.native_issue_id::text, r.issue_id::text, r.context_snapshot->>'issueId') = issues.id::text
        and r.status in ('queued', 'running', 'scheduled_retry')
        and (issues.conversation_agent_id is null or r.context_snapshot->>'conversationSessionGeneration' is null
          or r.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text))
    or exists (select 1 from issue_recovery_actions a join heartbeat_runs source
      on source.company_id = a.company_id and source.id::text = a.evidence->>'runId'
      where a.company_id = issues.company_id and a.source_issue_id = issues.id
        and a.return_owner_agent_id = issues.assignee_agent_id and a.status = 'resolved'
        and a.evidence->>'continuationDelivery' = 'pending'
        and a.evidence#>>'{executionReconciliation,runId}' = source.id::text
        and source.agent_id = issues.assignee_agent_id
        and coalesce(source.native_issue_id::text, source.issue_id::text, source.context_snapshot->>'issueId') = issues.id::text
        and (issues.conversation_agent_id is null
          or source.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text))
  )`;
}

export async function hasCommittedIssueDeliveryOwner(db: Pick<Db, "select">, companyId: string, issueId: string) {
  const [row] = await db.select({ owned: committedDeliveryOwner() }).from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  return row?.owned === true;
}

/** Whether answer_run's own receipts name the comment `id` as input it received: its wake or carried messages, a
 * first-turn claim, an acknowledged steer or input continued from its session. With null, whether they name any
 * input. A reply answers a person's input only from a run that received it: an earlier turn still answering its own
 * question does not answer a message queued behind it. A run that records no input answers only a message it could
 * have read: one saved before a person asked for that run (personRequestedAfter). */
function runReceived(id: ReturnType<typeof sql> | null, run: SQL = sql`answer_run`) {
  const names = (value: ReturnType<typeof sql>) => id
    ? sql`(case when jsonb_typeof(${value}) = 'array' then ${value} ? ${id} else false end)`
    : sql`(case when jsonb_typeof(${value}) = 'array' then jsonb_array_length(${value}) > 0 else false end)`;
  const context = sql`${run}.context_snapshot`, result = sql`${run}.result_json`;
  const steered = id
    ? sql`coalesce(${result}#>'{queuedSteeringAcknowledgements}'->(${id})->>'status' = 'acknowledged', false)`
    : sql`coalesce(jsonb_typeof(${result}->'queuedSteeringAcknowledgements') = 'object'
        and ${result}->'queuedSteeringAcknowledgements' <> '{}'::jsonb, false)`;
  return sql`(${id ? sql`coalesce(${context}->>'wakeCommentId' = ${id}, false)` : sql`${context}->>'wakeCommentId' is not null`}
    or ${names(sql`${context}->'wakeCommentIds'`)} or ${names(sql`${context}->'carriedQuestionCommentIds'`)}
    or (coalesce(${context}#>>'{firstTurnQueuedInput,runId}' = ${run}.id::text, false)
      and ${names(sql`${context}#>'{firstTurnQueuedInput,commentIds}'`)})
    or ${steered}
    or (coalesce(${result}#>>'{continuedSessionInput,runId}' = ${run}.id::text
      and ${result}#>>'{continuedSessionInput,sessionId}' = ${run}.native_session_id::text, false)
      and ${names(sql`${result}#>'{continuedSessionInput,commentIds}'`)}))`;
}

/** SQL: the task Pause, not a person's Stop, ended `run`'s work. A Pause ends a live Pi turn with Stop's interrupt
 * (pause-turn-before-cancel.ts, which marks `treeHoldTurnStop` first) or cancels the run. A Pause that finds a person's
 * Stop already under way only joins it, and that Stop keeps its first press time (routes/agents.ts), so a press
 * earlier than the Pause's own time (its turn-stop mark, else `pausedAt`, the pause hold's creation) means the person
 * stopped this work. */
export function pauseOwnsStopSql(run: SQL, pausedAt: SQL) {
  const time = (path: string) => {
    const value = sql`${run}.result_json#>>${sql.raw(`'{${path}}'`)}`;
    return sql`(case when ${value} ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' then (${value})::timestamptz end)`;
  };
  return sql`not coalesce(${time("personStop,requestedAt")} < coalesce(${time("treeHoldTurnStop,stoppedAt")}, ${pausedAt}), false)`;
}

/** The reply is the turn-stop note of answer_run, a run whose live turn a task Pause ended: its presented reply,
 * Pi's "Stopped." alone or after the partial answer it cut. The note marks the stop. The Resume restarts that work
 * (issue-tree-resume.ts), so it answers no message. */
function pauseTurnStopNote() {
  return sql`coalesce(answer_run.result_json ? 'treeHoldTurnStop' and ${pauseOwnsStopSql(sql`answer_run`, sql`null`)}
    and answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text
    and (reply.body = 'Stopped.' or reply.body like ${"%\n\nStopped."}), false)`;
}

/** answer_run was started by a person's own wake (not a system or automatic one, such as a completion report) that
 * was requested once the person's input was saved. */
function personRequestedAfter() {
  return sql`exists (select 1 from agent_wakeup_requests asked
    where asked.company_id = answer_run.company_id and asked.id = answer_run.wakeup_request_id
      and asked.requested_by_actor_type = 'user' and asked.created_at >= person.created_at)`;
}

/** `person` is a person's own message in the task's current conversation: not generated session context, not a
 * /new, and after the conversation's last boundary. */
function personInput() {
  return sql`person.author_agent_id is null and coalesce(person.author_type, 'user') = 'user' and person.origin = 'comment'
    and person.deleted_at is null and person.conversation_session_generation is null and btrim(person.body) <> '/new'
    and (issues.conversation_boundary_comment_id is null or (person.created_at, person.id) >
      (select boundary.created_at, boundary.id from issue_comments boundary
        where boundary.company_id = issues.company_id and boundary.id = issues.conversation_boundary_comment_id))`;
}

/** Some agent reply answers `person`'s message: a published reply from a run that received it, or the reply its
 * receipts name. Progress notes, the no-summary placeholder and a task Pause's turn-stop note answer nothing.
 * `perMessage` reads one named message, where a run's failure note is no answer either. `handledOnly` also drops the
 * reply of a run that records no input, which could only have read the message in its history. */
function answered(perMessage: boolean, handledOnly = false) {
  return sql`exists (select 1 from issue_comments reply left join heartbeat_runs answer_run
      on answer_run.company_id = reply.company_id and answer_run.id = coalesce(reply.created_by_run_id, reply.derived_created_by_run_id)
      where reply.company_id = person.company_id and reply.issue_id = person.issue_id
        and reply.author_type = 'agent' and reply.deleted_at is null and btrim(reply.body) <> ''
        and reply.body <> 'Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).'
        and reply.created_at > person.created_at
        and not ${pauseTurnStopNote()}
        and (answer_run.id is null or answer_run.context_snapshot->>'conversationSessionGeneration' is null
          or answer_run.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text)
        and coalesce(answer_run.native_issue_id::text, answer_run.issue_id::text, answer_run.context_snapshot->>'issueId',
          answer_run.context_snapshot->>'taskId') = reply.issue_id::text
        and (case when jsonb_typeof(answer_run.result_json->'continuousReplies') = 'object'
            and answer_run.result_json->'continuousReplies' <> '{}'::jsonb then
          exists (select 1 from jsonb_each(answer_run.result_json->'continuousReplies') receipt
            where receipt.value->>'commentId' = reply.id::text and receipt.value->'questionCommentIds' ? person.id::text)
          else ((not coalesce(answer_run.result_json ? 'presentationDecision', false)
            or answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text)
            and (answer_run.id is null or ${runReceived(sql`person.id::text`)}
              ${handledOnly ? sql`` : sql`or (not ${runReceived(null)} and ${personRequestedAfter()})`})) end)
        ${perMessage ? sql`and not coalesce(answer_run.status = 'failed'
          and answer_run.result_json#>>'{presentationDecision,chosenSource}' = 'semantic_result_summary'
          and answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text
          and btrim(reply.body) ~ '^The .+ run (failed|stopped) before it completed[.]$', false)` : sql``}
        and not exists (select 1 from jsonb_each(case when jsonb_typeof(answer_run.result_json->'semanticToolReceipts') = 'object'
          then answer_run.result_json->'semanticToolReceipts' else '{}'::jsonb end) progress
          where progress.value->>'operationId' = 'report_progress' and progress.value#>>'{result,commentId}' = reply.id::text))`;
}

/** A person's Stop handed `person`'s message back to them. */
function stopReturned() {
  return sql`exists (select 1 from heartbeat_runs stopped
    where stopped.company_id = person.company_id and stopped.agent_id = issues.assignee_agent_id
      and coalesce(stopped.native_issue_id::text, stopped.issue_id::text, stopped.context_snapshot->>'issueId') = person.issue_id::text
      and coalesce(stopped.context_snapshot->>'conversationSessionGeneration', issues.conversation_session_generation::text) = issues.conversation_session_generation::text
      and coalesce(stopped.result_json#>'{personStop,returned}', '[]'::jsonb) ? person.id::text)`;
}

/** Read saved person input, not attempted delivery. New-session boundaries,
 * published answers and explicitly returned Stop inputs retire the obligation.
 * Ordinary person comments have a null generation; generated session context
 * has a generation and must not be mistaken for new input. Select the newest
 * eligible person comment before checking its receipts: settling that input
 * must not revive older unmapped comments. */
export async function conversationOwedInputs(db: Pick<Db, "select">, companyId: string, issueIds: string[], through?: Date, only?: string) {
  if (!issueIds.length) return new Map<string, { commentId: string; createdAt: Date; deliveryOwner: boolean }>();
  const rows = await db.select({ issueId: issues.id, deliveryOwner: committedDeliveryOwner(),
    input: sql<{ id: string; createdAt: string; awaitingFirstWake: boolean } | null>`(select jsonb_build_object(
      'id', person.id, 'createdAt', person.created_at,
      'awaitingFirstWake', person.client_request_id is not null and not exists (select 1 from agent_wakeup_requests w
        where w.company_id = person.company_id and w.idempotency_key = 'conversation-comment:' || person.id::text))
      from (select person.* from issue_comments person
      where person.company_id = issues.company_id and person.issue_id = issues.id
        and person.author_user_id = issues.conversation_user_id and ${personInput()}
        ${only ? sql`and person.id::text = ${only}` : sql``}
        ${through ? sql`and person.created_at <= ${through.toISOString()}::timestamptz` : sql``}
      order by person.created_at desc, person.id desc limit 1) person
      where not ${answered(Boolean(only))} and not ${stopReturned()}
      )` }).from(issues).where(and(
    eq(issues.companyId, companyId), inArray(issues.id, issueIds),
    sql`${issues.conversationAgentId} is not null`, sql`${issues.status} not in ('done', 'cancelled')`,
  ));
  return new Map(rows.flatMap(row => row.input ? [[row.issueId, { commentId: row.input.id,
    createdAt: new Date(row.input.createdAt), deliveryOwner: row.deliveryOwner || row.input.awaitingFirstWake }]] : []));
}

export async function unansweredHandedInputs(db: Pick<Db, "select">, companyId: string, issueId: string, commentIds: string[]) {
  const owed: string[] = [];
  for (const id of new Set(commentIds)) {
    if ((await conversationOwedInputs(db, companyId, [issueId], undefined, id)).has(issueId)) owed.push(id);
  }
  return inSavedOrder(db, companyId, issueId, owed);
}

/** `person` is a person's own message, typed by them: not posted by or on behalf of a run or an agent. */
function directPersonMessage() {
  return sql`(person.author_user_id is not null and person.created_by_run_id is null
    and person.derived_author_agent_id is null and person.derived_created_by_run_id is null and person.derived_author_source is null)`;
}

/** The person messages a run a task Pause interrupted had received (its receipts, as `runReceived` reads them) and
 * that no reply answers, as the owed read decides. The Pause, not a person's Stop, ended that run: it ended its live
 * turn with only the turn-stop note as its reply, or cancelled the run (pauseOwnsStopSql, against the pause hold
 * `holdId`). Delivery to that run is not an answer, so the Resume's restart (issue-tree-resume.ts) carries them as
 * messages still owed, in saved order. Only a reply from a run that had the message as input settles it, never a
 * history read. Ordinary tasks and chats alike; in a chat only the conversation's person, in its current session,
 * and nothing a later /new put aside, even before its new session starts.
 * Pass only the run the owed-resume read selected (findOwedPauseResume, issue-tree-control.ts) and its hold: that
 * read proves a pause interrupted that run. A message a later run of the task received is not listed. */
export async function pauseInterruptedRunInputs(db: Pick<Db, "select">, companyId: string, issueId: string, runId: string,
  holdId: string) {
  const person = alias(issueComments, "person"), interrupted = alias(heartbeatRuns, "interrupted_run");
  const pausedAt = sql`(select hold.created_at from issue_tree_holds hold where hold.company_id = ${companyId} and hold.id = ${holdId})`;
  const rows = await db.select({ id: person.id }).from(person)
    .innerJoin(issues, and(eq(issues.companyId, person.companyId), eq(issues.id, person.issueId)))
    .innerJoin(interrupted, and(eq(interrupted.companyId, person.companyId), eq(interrupted.id, runId)))
    .where(and(eq(person.companyId, companyId), eq(person.issueId, issueId), sql`${personInput()}`, sql`${directPersonMessage()}`,
      sql`(issues.conversation_agent_id is null or person.author_user_id = issues.conversation_user_id)`,
      sql`(interrupted_run.status = 'cancelled' or interrupted_run.result_json ? 'treeHoldTurnStop')`,
      sql`${pauseOwnsStopSql(sql`interrupted_run`, pausedAt)}`,
      sql`(interrupted_run.context_snapshot->>'conversationSessionGeneration' is null
        or interrupted_run.context_snapshot->>'conversationSessionGeneration' = issues.conversation_session_generation::text)`,
      sql`${runReceived(sql`person.id::text`, sql`interrupted_run`)}`,
      // A later run of the task that received the message has it; the restart does not send it again.
      sql`not exists (select 1 from heartbeat_runs later_run where later_run.company_id = interrupted_run.company_id
        and later_run.id <> interrupted_run.id and later_run.created_at >= interrupted_run.created_at
        and coalesce(later_run.issue_id::text, later_run.context_snapshot->>'issueId') = person.issue_id::text
        and ${runReceived(sql`person.id::text`, sql`later_run`)})`,
      sql`not ${answered(true, true)}`, sql`not ${stopReturned()}`,
      sql`not exists (select 1 from issue_comments reset where reset.company_id = person.company_id
        and reset.issue_id = person.issue_id and reset.author_user_id is not null and reset.author_agent_id is null
        and reset.deleted_at is null and btrim(reset.body) = '/new' and reset.created_at > person.created_at)`))
    .orderBy(asc(person.createdAt), asc(person.id));
  return rows.map(row => row.id);
}

/** Of `commentIds`, in saved order, the ones a Resume restart of `runId` may carry: a person's own direct message
 * (directHumanCommentCondition: not a channel's inbound or sender-tagged message, nor run- or agent-posted), not
 * deleted, by the interrupted run's own principal, its persisted responsible user. The restart then keeps that run's
 * authority and never batches two people's messages under one (run-preparation takes a batch's identity from its
 * authors). A run put back in the queue after its controller was lost has no principal yet (heartbeat/queue.ts):
 * its messages are carried when they are all one person's. */
export async function pauseResumeCarry(db: Pick<Db, "select">, companyId: string, issueId: string, runId: string,
  commentIds: string[]) {
  const ids = [...new Set(commentIds)].filter(isUuidLike);
  if (!ids.length) return [];
  const [run] = await db.select({ principal: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  const rows = await db.select({ id: issueComments.id, author: issueComments.authorUserId }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids),
      isNull(issueComments.deletedAt), directHumanCommentCondition()))
    .orderBy(asc(issueComments.createdAt), asc(issueComments.id));
  const authors = new Set(rows.map(row => row.author));
  const principal = run?.principal ?? (authors.size === 1 ? [...authors][0] : null);
  return rows.filter(row => principal && row.author === principal).map(row => row.id);
}

export async function inSavedOrder(db: Pick<Db, "select">, companyId: string, issueId: string, commentIds: string[]) {
  const ids = [...new Set(commentIds)];
  const known = ids.filter(isUuidLike);
  if (known.length < 2) return ids;
  const saved = (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, known))).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id);
  return [...saved, ...ids.filter(id => !saved.includes(id))];
}

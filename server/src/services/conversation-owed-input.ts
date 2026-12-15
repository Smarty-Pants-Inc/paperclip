import { and, asc, eq, inArray, sql, type SQL } from "drizzle-orm";
import { issueComments, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";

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
function runReceived(id: ReturnType<typeof sql> | null) {
  const names = (value: ReturnType<typeof sql>) => id
    ? sql`(case when jsonb_typeof(${value}) = 'array' then ${value} ? ${id} else false end)`
    : sql`(case when jsonb_typeof(${value}) = 'array' then jsonb_array_length(${value}) > 0 else false end)`;
  const context = sql`answer_run.context_snapshot`, result = sql`answer_run.result_json`;
  const steered = id
    ? sql`coalesce(${result}#>'{queuedSteeringAcknowledgements}'->(${id})->>'status' = 'acknowledged', false)`
    : sql`coalesce(jsonb_typeof(${result}->'queuedSteeringAcknowledgements') = 'object'
        and ${result}->'queuedSteeringAcknowledgements' <> '{}'::jsonb, false)`;
  return sql`(${id ? sql`coalesce(${context}->>'wakeCommentId' = ${id}, false)` : sql`${context}->>'wakeCommentId' is not null`}
    or ${names(sql`${context}->'wakeCommentIds'`)} or ${names(sql`${context}->'carriedQuestionCommentIds'`)}
    or (coalesce(${context}#>>'{firstTurnQueuedInput,runId}' = answer_run.id::text, false)
      and ${names(sql`${context}#>'{firstTurnQueuedInput,commentIds}'`)})
    or ${steered}
    or (coalesce(${result}#>>'{continuedSessionInput,runId}' = answer_run.id::text
      and ${result}#>>'{continuedSessionInput,sessionId}' = answer_run.native_session_id::text, false)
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
        and person.author_user_id = issues.conversation_user_id and person.author_agent_id is null
        and coalesce(person.author_type, 'user') = 'user' and person.origin = 'comment'
        and person.deleted_at is null and person.conversation_session_generation is null
        and btrim(person.body) <> '/new' ${only ? sql`and person.id::text = ${only}` : sql``}
        ${through ? sql`and person.created_at <= ${through.toISOString()}::timestamptz` : sql``}
        and (issues.conversation_boundary_comment_id is null or (person.created_at, person.id) >
          (select boundary.created_at, boundary.id from issue_comments boundary
            where boundary.company_id = issues.company_id and boundary.id = issues.conversation_boundary_comment_id))
      order by person.created_at desc, person.id desc limit 1) person
      where not exists (select 1 from issue_comments reply left join heartbeat_runs answer_run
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
                  or (not ${runReceived(null)} and ${personRequestedAfter()}))) end)
            ${only ? sql`and not coalesce(answer_run.status = 'failed'
              and answer_run.result_json#>>'{presentationDecision,chosenSource}' = 'semantic_result_summary'
              and answer_run.result_json#>>'{presentationDecision,commentId}' = reply.id::text
              and btrim(reply.body) ~ '^The .+ run (failed|stopped) before it completed[.]$', false)` : sql``}
            and not exists (select 1 from jsonb_each(case when jsonb_typeof(answer_run.result_json->'semanticToolReceipts') = 'object'
              then answer_run.result_json->'semanticToolReceipts' else '{}'::jsonb end) progress
              where progress.value->>'operationId' = 'report_progress' and progress.value#>>'{result,commentId}' = reply.id::text))
        and not exists (select 1 from heartbeat_runs stopped
          where stopped.company_id = person.company_id and stopped.agent_id = issues.assignee_agent_id
            and coalesce(stopped.native_issue_id::text, stopped.issue_id::text, stopped.context_snapshot->>'issueId') = person.issue_id::text
            and coalesce(stopped.context_snapshot->>'conversationSessionGeneration', issues.conversation_session_generation::text) = issues.conversation_session_generation::text
            and coalesce(stopped.result_json#>'{personStop,returned}', '[]'::jsonb) ? person.id::text)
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

export async function inSavedOrder(db: Pick<Db, "select">, companyId: string, issueId: string, commentIds: string[]) {
  const ids = [...new Set(commentIds)];
  const known = ids.filter(isUuidLike);
  if (known.length < 2) return ids;
  const saved = (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, known))).orderBy(asc(issueComments.createdAt), asc(issueComments.id))).map(row => row.id);
  return [...saved, ...ids.filter(id => !saved.includes(id))];
}

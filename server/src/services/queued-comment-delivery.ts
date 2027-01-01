import { and, desc, eq, inArray, isNotNull, isNull, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { activityLog, agentWakeupRequests, chatCompletionDeliveries, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  issueThreadInteractions, type Db } from "@paperclipai/db";
import { ANTIGRAVITY_SWARM_REQUESTED_ACTION } from "./antigravity-swarm-refusal.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { agentDirectoryPreparationWaitPredicate } from "./pre-dispatch-execution-evidence.js";
import { steeredReplyCoversSql } from "./steered-reply-coverage.js";

/** The wake reason an inbound chat message records (see chat inbound wakeups). */
export const EXTERNAL_CHAT_MESSAGE_WAKE_REASON = "External chat message received";
/** The mutation an inbound chat message wake records. */
export const EXTERNAL_CHAT_MESSAGE_WAKE_MUTATION = "chat_message_received";

/** Fork: how far a run's saved end can lie before a message that the run did take (see firstTurnDeliveredSql). */
export const RUN_END_CLOCK_DIFFERENCE = sql`interval '2 hours'`;

/** Validate the whole saved queue, preserving order and original authors.
 * Call again under the task lock before adopting IDs into a new run.
 */
export async function undeliveredLegacyUserCommentIds(
  db: Db, companyId: string, issueId: string, agentId: string, commentIds: string[],
): Promise<string[]> {
  return undeliveredCommentIds(db, companyId, issueId, agentId, commentIds, signedInAuthorSql());
}

export async function undeliveredPersonCommentIds(
  db: Db, companyId: string, issueId: string, agentId: string, commentIds: string[],
): Promise<string[]> {
  return undeliveredCommentIds(db, companyId, issueId, agentId, commentIds, personAuthorSql(companyId, issueId));
}

/** A person wrote the comment: signed in, or from a chat channel without an account of theirs here. */
export function personAuthorSql(companyId: string, issueId: string) {
  return sql`(${signedInAuthorSql()}
    or (${issueComments.authorType} = 'system' and exists (select 1 from chat_actions inbound
      where inbound.company_id = ${companyId} and inbound.kind = 'inbound_wakeup'
        and inbound.payload->>'issueId' = ${issueId} and inbound.payload->>'commentId' = ${issueComments.id}::text)))`;
}

function signedInAuthorSql() {
  return sql`(${issueComments.authorType} = 'user' and nullif(trim(${issueComments.authorUserId}), '') is not null)`;
}

async function undeliveredCommentIds(
  db: Db, companyId: string, issueId: string, agentId: string, commentIds: string[], author: SQL,
): Promise<string[]> {
  if (!commentIds.length) return [];
  const comments = await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    inArray(issueComments.id, commentIds), author,
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt),
    sql`nullif(trim(${issueComments.body}), '') is not null`,
  ));
  const valid = new Set(comments.map(comment => comment.id));
  if (valid.size === 0) return [];
  const validIdsCsv = [...valid].join(",");
  const previous = await db.execute<{ wakeCommentId: string | null; wakeCommentIds: unknown; givenBack: Record<string, unknown> | null }>(sql`
    with candidate_runs as materialized (
      select
        id, company_id, agent_id, runtime_mode, status, started_at, error_code, result_json, context_snapshot
      from ${heartbeatRuns}
      where company_id = ${companyId}::uuid
        and (context_snapshot->>'wakeCommentId') = any(string_to_array(${validIdsCsv}, ','))
      union all
      select
        id, company_id, agent_id, runtime_mode, status, started_at, error_code, result_json, context_snapshot
      from ${heartbeatRuns}
      where company_id = ${companyId}::uuid
        and jsonb_typeof(context_snapshot->'wakeCommentIds') = 'array'
        and (context_snapshot->'wakeCommentIds') ?| string_to_array(${validIdsCsv}, ',')
    )
    select
      ${heartbeatRuns.contextSnapshot}->>'wakeCommentId' as "wakeCommentId",
      ${heartbeatRuns.contextSnapshot}->'wakeCommentIds' as "wakeCommentIds",
      ${heartbeatRuns.resultJson}->'steeredWakeReleases' as "givenBack"
    from candidate_runs as heartbeat_runs
    where ${heartbeatRuns.companyId} = ${companyId}::uuid
      and ${heartbeatRuns.agentId} = ${agentId}::uuid
      and ${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}
      and not (${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.startedAt} is null)
      and not coalesce(${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.resultJson}->'savedReceiptReturned' = 'true'::jsonb, false)
      and not coalesce(${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.errorCode} = 'workspace_busy'
        and ${heartbeatRuns.resultJson}#>>'{executionRecovery,kind}' = 'workspace_wait'
        and ${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb, false)
      and not coalesce(${agentDirectoryPreparationWaitPredicate()}, false)
      -- A run a manual Pause stopped before provider work sent no prompt: its input waits on the
      -- Pause's own handback receipt (native-predispatch-input.ts), which a Resume sends. Match the
      -- receipt by its identity, not its wait reason: a later admission may rewrite the reason.
      and not exists (select 1 from ${agentWakeupRequests} pause_handback
        where pause_handback.company_id = heartbeat_runs.company_id
          and pause_handback.idempotency_key = 'continuous-unanswered:' || heartbeat_runs.id::text
          and pause_handback.status = 'deferred_issue_execution'
          and coalesce(pause_handback.payload->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb)
  `);
  for (const row of previous) for (const id of [row.wakeCommentId, ...(Array.isArray(row.wakeCommentIds) ? row.wakeCommentIds : [])]) {
    // A message the run's end gave back to its wake was not delivered by this run.
    if (typeof id === "string" && !row.givenBack?.[id]) valid.delete(id);
  }
  if (valid.size === 0) return [];
  const firstTurn = await firstTurnDeliveredCommentIds(db, { companyId, issueId, agentId, commentIds: [...valid] });
  const historyRead = await historyReadDeliveredCommentIds(db, { companyId, issueId, agentId,
    commentIds: [...valid].filter(id => !firstTurn.has(id)) });
  return commentIds.filter(id => valid.has(id) && !firstTurn.has(id) && !historyRead.has(id));
}

/**
 * Per-comment consumption (work-intent outbox, invariant 4). A succeeded run
 * of the wake's agent that started after the comment's latest revision
 * consumed it when it received the comment as its own wake input, or when it
 * was a retry of an interrupted turn whose task history included the comment
 * (the retry re-reads the whole thread). Task history alone does not consume
 * a message saved for its own turn. A run that was already running does not
 * count through those branches: its context can be refreshed after the fact,
 * and an edit made after it started is still unread. Its sourced `userMessage`
 * item for a steered comment is a separate receiver receipt. Every path that
 * replays a saved message reads this before delivering it.
 *
 * A run that took the message into its first provider turn
 * (`firstTurnQueuedInput`, sealed by that run before `turn.start`) consumed
 * it once the provider accepted that turn. A chat completion report must also
 * publish its final reply before it can retire the message when the run ends.
 * Before acceptance the receipt proves nothing and the message stays queued.
 */
export async function deliveredQueuedCommentIds(tx: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; commentIds: string[];
}): Promise<Set<string>> {
  if (input.commentIds.length === 0) return new Set();
  const { companyId, issueId } = input;
  const rows = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    inArray(issueComments.id, input.commentIds),
    sql`(exists (select 1 from ${heartbeatRuns} delivered_run
      where delivered_run.company_id = ${companyId} and delivered_run.agent_id = ${input.agentId}
        and delivered_run.status = 'succeeded'
        and ${canDeliverOutsideOpeningSql(sql`delivered_run.context_snapshot`)}
        and not coalesce(delivered_run.result_json->'steeredWakeReleases' ? ${issueComments.id}::text, false)
        and (delivered_run.native_issue_id = ${issueId} or delivered_run.context_snapshot->>'issueId' = ${issueId})
        and delivered_run.started_at > ${issueComments.createdAt}
        and delivered_run.started_at >= ${issueComments.updatedAt}
        and ${swarmRunDeliversOnlyItsRequest(sql`delivered_run`)}
        and (coalesce(delivered_run.context_snapshot->'wakeCommentIds', '[]'::jsonb) ? ${issueComments.id}::text
          or (delivered_run.retry_of_run_id is not null
            /* An older worker may have opened the retry before the new author's wake arrived.
               Seeing that message in history did not give it a turn for its author. */
            and (${issueComments.createdAt} < delivered_run.created_at or ${issueComments.authorUserId} is null
              or delivered_run.responsible_user_id = ${issueComments.authorUserId})
            and jsonb_path_exists(delivered_run.context_snapshot, '$.executionContinuation.messages[*] ? (@.id == $id)',
            jsonb_build_object('id', ${issueComments.id}::text))
            /* A native turn bounds its history and keeps the complete envelope
               on the run. Only a message its sent prompt delivered whole counts. */
            and (jsonb_typeof(delivered_run.runner_profile_json->'nativeDeliveredContinuationMessages') is distinct from 'object'
              or delivered_run.runner_profile_json->'nativeDeliveredContinuationMessages' ? ${issueComments.id}::text
              /* A failed resume submits the bootstrap envelope instead of the compact delta. */
              or (delivered_run.runner_profile_json->'nativeBootstrapDeliveredContinuationMessages' ? ${issueComments.id}::text
                and exists (select 1 from ${heartbeatRunEvents} submitted
                  where submitted.company_id = ${companyId} and submitted.run_id = delivered_run.id
                    and submitted.event_type = 'turn.submitted'
                    and position('"schema":"paperclip.native-continuation.v1"' in left(coalesce(submitted.payload #>> '{prpEvent,payload,text}', ''), 200)) = 0
                    /* Recovery turns replace the task prompt with short instructions; only a
                       turn that carries the continuation section delivered the bootstrap history. */
                    and position('## Current request and continuation context' in coalesce(submitted.payload #>> '{prpEvent,payload,text}', '')) > 0)))
          or jsonb_path_exists(delivered_run.context_snapshot, '$.paperclipWake.messages[*] ? (@.id == $id)',
            jsonb_build_object('id', ${issueComments.id}::text)))))
    or ${deliveredDuringTurnSql(companyId, issueId, input.agentId)}
    or ${steeredInputDeliveredSql(companyId, issueId, input.agentId)}
    or ${replacedSwarmRequestSql(companyId)})`,
  ));
  return new Set(rows.map(row => row.id));
}

/**
 * A trusted /swarm run (services/antigravity-swarm.ts) sends the provider only
 * its recorded request comment. Other comments merged into its wake stay
 * undelivered and wait for an ordinary run.
 */
function swarmRunDeliversOnlyItsRequest(run: SQL) {
  return sql`(${run}.context_snapshot->>'antigravitySwarmCommentId' is null
    or ${run}.context_snapshot->>'antigravitySwarmCommentId' = ${issueComments.id}::text)`;
}

/**
 * SQL: the comment row `comment` (an `issue_comments` reference or alias) is a
 * signed-in user's recorded /swarm request on its task: the user wrote it and
 * the server recorded the request for that user (services/antigravity-swarm.ts).
 */
export function recordedSwarmRequestSql(companyId: string, comment: SQL) {
  return sql`(${comment}.author_user_id is not null and ${comment}.author_agent_id is null
    and exists (select 1 from ${activityLog} swarm_record
      where swarm_record.company_id = ${companyId} and swarm_record.entity_type = 'issue'
        and swarm_record.action = ${ANTIGRAVITY_SWARM_REQUESTED_ACTION}
        and swarm_record.entity_id = ${comment}.issue_id::text and swarm_record.actor_type = 'user'
        and swarm_record.actor_id = ${comment}.author_user_id
        and swarm_record.details->>'commentId' = ${comment}.id::text))`;
}

/**
 * A later user /swarm replaces an earlier one: once a newer recorded request
 * exists on the task, the earlier request is handled. It never runs, neither
 * as a swarm nor as ordinary work, and no backstop replays it.
 */
function replacedSwarmRequestSql(companyId: string) {
  const newer = sql.raw("newer_swarm_request");
  return sql`(${recordedSwarmRequestSql(companyId, sql`${issueComments}`)}
    and exists (select 1 from ${issueComments} ${newer}
      where ${newer}.company_id = ${companyId} and ${newer}.issue_id = ${issueComments.issueId}
        and ${newer}.deleted_at is null
        and (${newer}.created_at, ${newer}.id) > (${issueComments.createdAt}, ${issueComments.id})
        and ${recordedSwarmRequestSql(companyId, newer)}))`;
}

export async function steeredInputDeliveryRecords(tx: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; commentIds: string[]; conversationSessionGeneration?: number | null;
  commentCondition?: SQL;
  /** Fork: the only runs that can have taken these messages, when the caller knows them. No other run's context is opened. */
  runIds?: string[];
}): Promise<Array<{ id: string; runId: string; turnId: string | null }>> {
  if (input.commentIds.length === 0) return [];
  return tx.select({ id: issueComments.id, runId: heartbeatRuns.id,
    turnId: sql<string | null>`${heartbeatRunEvents.payload}->'prpEvent'->>'turnId'` })
    .from(heartbeatRuns).innerJoin(heartbeatRunEvents, and(
      eq(heartbeatRunEvents.companyId, heartbeatRuns.companyId), eq(heartbeatRunEvents.runId, heartbeatRuns.id),
    )).innerJoin(issueComments, and(
      eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
      inArray(issueComments.id, input.commentIds), eq(issueComments.authorType, "user"),
      isNotNull(issueComments.authorUserId), sql`${issueComments.authorAgentId} is null`,
      isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt),
      isNull(issueComments.conversationSessionGeneration), sql`btrim(${issueComments.body}) <> '/new'`, input.commentCondition,
    )).where(and(
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      input.runIds ? sql`${heartbeatRuns.id} = any(${sql.param(input.runIds)}::uuid[])` : undefined, // Fork
      sql`((${heartbeatRuns.nativeIssueId} = ${input.issueId}) or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId})`,
      eq(heartbeatRuns.status, "succeeded"),
      canDeliverSteerSql({ id: sql`${heartbeatRuns.id}`, companyId: sql`${heartbeatRuns.companyId}`, agentId: sql`${heartbeatRuns.agentId}`,
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot}`, resultJson: sql`${heartbeatRuns.resultJson}` },
        sql`${input.issueId}::uuid`, sql`${issueComments.id}::text`),
      // A message the run's end released back to its wake was not delivered by this run.
      sql`not coalesce(${heartbeatRuns.resultJson}->'steeredWakeReleases' ? ${issueComments.id}::text, false)`,
      sql`${heartbeatRuns.finishedAt} >= date_trunc('milliseconds', ${issueComments.updatedAt})`,
      input.conversationSessionGeneration != null
        ? sql`${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration' = to_jsonb(${input.conversationSessionGeneration}::integer)` : undefined,
      eq(heartbeatRunEvents.eventType, "item.started"), isNotNull(heartbeatRunEvents.sourceEventId),
      sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'kind' = 'userMessage'`,
      sql`${heartbeatRunEvents.payload}->'prpEvent'->>'itemId' like '%:input:' || ${issueComments.id}::text`,
      sql`${heartbeatRunEvents.createdAt} >= date_trunc('milliseconds', ${issueComments.updatedAt})`,
    )).orderBy(issueComments.id, heartbeatRunEvents.createdAt, heartbeatRuns.id);
}

/** A completion report's reply belongs to its opening: a history citation can't take its place if the task
 * reopens and publication is refused. A steer counts only as canDeliverSteerSql says. */
function canDeliverOutsideOpeningSql(contextSnapshot: SQL) {
  return sql`(${contextSnapshot}->>'wakeReason' is distinct from 'chat_task_completed')`;
}

/** A message steered into a report run is delivered only once a saved reply names it: its own continuous reply,
 * or the one final that answers it together with the report. Entering the turn alone proves nothing there. */
function canDeliverSteerSql(run: { id: SQL; companyId: SQL; agentId: SQL; contextSnapshot: SQL; resultJson: SQL }, issueId: SQL, commentId: SQL) {
  return sql`(${canDeliverOutsideOpeningSql(run.contextSnapshot)}
    or exists (select 1 from jsonb_each(case when jsonb_typeof(${run.resultJson}->'continuousReplies') = 'object'
        then ${run.resultJson}->'continuousReplies' else '{}'::jsonb end) own_reply
      where own_reply.value->'questionCommentIds' ? ${commentId})
    or ${steeredReplyCoversSql({ companyId: run.companyId, issueId, runId: run.id, agentId: run.agentId, commentId,
      ackAt: sql`(${run.resultJson}->'queuedSteeringAcknowledgements'->(${commentId})->>'acknowledgedAt')::timestamptz` })})`;
}

/** Runner can synthesize a successful result even for a silent provider. Its proposal cites
 * provider:<id>:agent-message regardless of whether that message exists. Require the actual
 * assistant item in that case. A separate authored semantic result can itself supply the answer.
 * Use the same evidence for both the queued wake and the chat's outstanding question. */
export function authoredReportReplySql(run: { id: SQL; companyId: SQL; agentId: SQL; status: SQL; resultJson: SQL },
  reply: { id: SQL; body: SQL }) {
  const payload = sql`authored.payload #> '{prpEvent,payload}'`;
  const chosen = sql`${run.resultJson}->'presentationDecision'`;
  return sql`exists (select 1 from ${heartbeatRunEvents} authored
    where authored.company_id = ${run.companyId} and authored.run_id = ${run.id} and authored.agent_id = ${run.agentId}
      and ((authored.event_type = 'item.completed'
        and ${payload}->>'kind' in ('agentMessage', 'assistant_message')
        and ${payload}->>'channel' in ('final', 'unknown')
        and (btrim(${payload}->>'text') = btrim(${reply.body})
          or (${chosen}->>'chosenSource' = 'final_agent_message' and ${chosen}->>'commentId' = ${reply.id}::text
            and ${chosen}->>'sourceEventId' = authored.source_event_id)))
      or (authored.event_type = 'run.result.accepted' and ${run.status} = 'succeeded'
        and ${payload}#>>'{result,schema}' = 'paperclip.run_result.v1'
        and btrim(${payload}#>>'{result,summary}') = btrim(${reply.body})
        and jsonb_typeof(${payload}#>'{result,evidence}') = 'array'
        and not jsonb_path_exists(${payload}, '$.result.evidence[*].ref ? (@ like_regex "^provider:.*:agent-message$")'))))`;
}

function steeredInputDeliveredSql(companyId: string, issueId: string, agentId: string) {
  return sql`exists (select 1 from ${heartbeatRuns} steered_run
    join ${heartbeatRunEvents} entered on entered.company_id = steered_run.company_id and entered.run_id = steered_run.id
    where steered_run.company_id = ${companyId} and steered_run.agent_id = ${agentId}
      and (steered_run.native_issue_id = ${issueId} or steered_run.context_snapshot->>'issueId' = ${issueId})
      and steered_run.status = 'succeeded' and ${canDeliverSteerSql({ id: sql`steered_run.id`, companyId: sql`steered_run.company_id`,
        agentId: sql`steered_run.agent_id`, contextSnapshot: sql`steered_run.context_snapshot`, resultJson: sql`steered_run.result_json` },
        sql`${issueId}::uuid`, sql`${issueComments.id}::text`)}
      /* A message the run entered but never answered keeps a REPLY obligation distinct from delivery: its wake was released at the run's end (steered-wake-release.ts), so the run's
         receipt of it is not a delivery, and the released wake must survive every delivered filter. */
      and not coalesce(steered_run.result_json->'steeredWakeReleases' ? ${issueComments.id}::text, false)
      and steered_run.finished_at >= date_trunc('milliseconds', ${issueComments.updatedAt})
      and entered.event_type = 'item.started' and entered.source_event_id is not null
      and entered.payload->'prpEvent'->'payload'->>'kind' = 'userMessage'
      and entered.payload->'prpEvent'->>'itemId' like '%:input:' || ${issueComments.id}::text
      and entered.created_at >= date_trunc('milliseconds', ${issueComments.updatedAt}))`;
}

export const TASK_HISTORY_READ_EVENT = "task_history.read";

export async function recordTaskHistoryRead(db: Db, input: {
  companyId: string; agentId: string; runId: string; comments: ReadonlyArray<{ id: string; updatedAt: Date }>;
}): Promise<void> {
  if (input.comments.length === 0) return;
  await appendHeartbeatRunEvent(db, { companyId: input.companyId, runId: input.runId, agentId: input.agentId,
    eventType: TASK_HISTORY_READ_EVENT, stream: "system", level: "info",
    payload: { comments: Object.fromEntries(input.comments.map(comment => [comment.id, comment.updatedAt.toISOString()])) } });
}

const FULL_CONTEXT_PROGRESS_EVENT = "task_context.full_read_progress";

/** Saves how far a run has read its full context in order, so a restart can continue it. */
export async function recordFullContextProgress(db: Db, input: {
  companyId: string; agentId: string; runId: string; contextDigest: string; nextOffset: number;
}): Promise<void> {
  await appendHeartbeatRunEvent(db, { companyId: input.companyId, runId: input.runId, agentId: input.agentId,
    eventType: FULL_CONTEXT_PROGRESS_EVENT, stream: "system", level: "info",
    payload: { contextDigest: input.contextDigest, nextOffset: input.nextOffset } });
}

/** The next unread offset a run reached for this context digest, or null. */
export async function readFullContextProgress(db: Pick<Db, "select">, input: {
  companyId: string; runId: string; contextDigest: string;
}): Promise<number | null> {
  const [row] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
      eq(heartbeatRunEvents.eventType, FULL_CONTEXT_PROGRESS_EVENT),
      sql`${heartbeatRunEvents.payload}->>'contextDigest' = ${input.contextDigest}`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const nextOffset = row?.payload?.nextOffset;
  return typeof nextOffset === "number" && Number.isSafeInteger(nextOffset) ? nextOffset : null;
}

export async function taskHistoryReadsForRun(db: Pick<Db, "select">, input: { companyId: string; runId: string }): Promise<Array<{
  commentId: string; readAt: Date; revision: Date;
}>> {
  const rows = await db.select({ readAt: heartbeatRunEvents.createdAt, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRunEvents.runId, input.runId), eq(heartbeatRunEvents.eventType, TASK_HISTORY_READ_EVENT)))
    .orderBy(heartbeatRunEvents.seq);
  const latest = new Map<string, { commentId: string; readAt: Date; revision: Date }>();
  for (const row of rows) {
    const comments = row.payload?.comments;
    if (!comments || typeof comments !== "object" || Array.isArray(comments)) continue;
    for (const [commentId, value] of Object.entries(comments as Record<string, unknown>)) {
      const revision = typeof value === "string" ? new Date(value) : null;
      if (revision && !Number.isNaN(revision.getTime())) latest.set(commentId, { commentId, readAt: row.readAt, revision });
    }
  }
  return [...latest.values()];
}

export async function historyReadDeliveredCommentIds(tx: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; commentIds: string[];
}): Promise<Set<string>> {
  if (input.commentIds.length === 0) return new Set();
  const rows = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
    inArray(issueComments.id, input.commentIds), historyReadDeliveredSql(input.companyId, input.issueId, input.agentId)));
  return new Set(rows.map(row => row.id));
}

export const COMMENT_EVIDENCE_REF_PREFIX = "comment:";

/** A person's comment arrived after `startedAt`: it was created then, or the person edited its text then (a
 * saved message's edit; a metadata change is not new input). The same rule decides what a turn is told
 * arrived during it (commentsArrivedDuringRun), so what it is asked to cite and what a citation credits match. */
function arrivedAfterSql(companyId: string | SQLWrapper, startedAt: SQLWrapper) {
  return sql`(${issueComments.createdAt} > ${startedAt}
    or exists (select 1 from ${activityLog} edited where edited.company_id = ${companyId}
      and edited.entity_id = ${issueComments.issueId}::text and edited.action = 'issue.queued_comment_edited'
      and edited.details->>'commentId' = ${issueComments.id}::text and edited.created_at > ${startedAt}
      -- The current revision itself is newer than the start: only a text change writes it (a save that keeps
      -- the text leaves the revision as it was).
      and ${issueComments.updatedAt} > ${startedAt}))`;
}

/** Current revision received without a steer: accepted opening input, or a history read backed by a citation. */
export function deliveredDuringTurnSql(companyId: string, issueId: string, agentId: string) {
  return sql`(${firstTurnDeliveredSql(companyId, issueId, agentId)} or ${historyReadDeliveredSql(companyId, issueId, agentId)})`;
}

/** The run's accepted result cited the comment as evidence. Only a person's comment that arrived while the
 * run was working counts: the run found it in its task history and handled it there. A request the run
 * started with, or one saved before it, is answered by a reply, never by being cited. */
function acceptedResultCitesCommentSql(companyId: string | SQLWrapper, runId: SQLWrapper) {
  return sql`exists (select 1 from ${heartbeatRunEvents} handled
        where handled.company_id = ${companyId} and handled.run_id = ${runId}
          and handled.event_type = 'run.result.accepted'
          and exists (select 1 from ${heartbeatRuns} citing_run where citing_run.company_id = ${companyId}
            and citing_run.id = ${runId} and citing_run.started_at is not null
            and ${canDeliverOutsideOpeningSql(sql`citing_run.context_snapshot`)}
            and ${arrivedAfterSql(companyId, sql`citing_run.started_at`)})
          and (jsonb_path_exists(handled.payload, '$.prpEvent.payload.result.evidence[*].ref ? (@ starts with $ref)',
              jsonb_build_object('ref', ${COMMENT_EVIDENCE_REF_PREFIX} || ${issueComments.id}::text))
            or jsonb_path_exists(handled.payload, '$.prpEvent.payload.result.completionClaim.criteria[*].evidenceRefs[*] ? (@ starts with $ref)',
              jsonb_build_object('ref', ${COMMENT_EVIDENCE_REF_PREFIX} || ${issueComments.id}::text))))`;
}

function taskHistoryReadRevisionSql(companyId: string | SQLWrapper, runId: SQLWrapper) {
  return sql`history_read.company_id = ${companyId} and history_read.run_id = ${runId}
    and history_read.event_type = ${TASK_HISTORY_READ_EVENT}
    and (history_read.payload->'comments'->>${issueComments.id}::text)::timestamptz
      >= date_trunc('milliseconds', ${issueComments.updatedAt})`;
}

/** The same run read the current comment revision and its accepted result cited it. */
export function readAndCitedCommentSql(run: Pick<typeof heartbeatRuns, "id" | "companyId" | "finishedAt">) {
  return sql`(${run.finishedAt} >= date_trunc('milliseconds', ${issueComments.updatedAt})
    and exists (select 1 from ${heartbeatRunEvents} history_read
      where ${taskHistoryReadRevisionSql(run.companyId, run.id)})
    and ${acceptedResultCitesCommentSql(run.companyId, run.id)})`;
}

function historyReadDeliveredSql(companyId: string, issueId: string, agentId: string) {
  const handled = acceptedResultCitesCommentSql(companyId, sql`reading_run.id`);
  return sql`(${historyReadSql(companyId, agentId, sql`reading_run.native_issue_id = ${issueId}`, sql`and reading_run.status = 'succeeded' and ${handled}`)}
    or ${historyReadSql(companyId, agentId, sql`reading_run.context_snapshot->>'issueId' = ${issueId}`, sql`and reading_run.status = 'succeeded' and ${handled}`)})`;
}

function historyReadSql(companyId: string, agentId: string, binding: SQL, condition: SQL) {
  return sql`exists (select 1 from ${heartbeatRuns} reading_run
      cross join lateral (select 1 from ${heartbeatRunEvents} history_read
        where ${taskHistoryReadRevisionSql(companyId, sql`reading_run.id`)}
        limit 1) read_revision
      where reading_run.company_id = ${companyId} and ${binding}
        and reading_run.agent_id = ${agentId} ${condition}
        and reading_run.finished_at >= date_trunc('milliseconds', ${issueComments.updatedAt}) offset 0)`;
}

export async function readByEarlierTurnCommentIds(tx: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; commentIds: string[]; currentRunId?: string | null;
  retainedGeneration?: { nativeSessionId: string | null; providerSessionId: string | null };
}): Promise<Set<string>> {
  if (input.commentIds.length === 0) return new Set();
  const generation = input.retainedGeneration;
  if (generation && (!generation.nativeSessionId || !generation.providerSessionId)) return new Set();
  const { companyId, issueId, agentId } = input;
  const notCurrent = input.currentRunId ? sql`and reading_run.id <> ${input.currentRunId}` : sql``;
  // A run can replace its provider session after reading. Use the generation
  // at the read event, not the run's last provider generation. A missing
  // event provider ID cannot match any retained provider (SQL NULL fails closed).
  const generationCondition = generation ? sql`and coalesce(reading_run.native_session_id::text,
      reading_run.runner_profile_json->'sessionCheckpoint'->>'sessionId') = ${generation.nativeSessionId}
      and (select generation_event.payload->'prpEvent'->'payload'->>'providerSessionId'
        from ${heartbeatRunEvents} generation_event
        where generation_event.run_id = reading_run.id and generation_event.company_id = ${companyId}
          and generation_event.event_type in ('session.started', 'session.resumed', 'session.reconciled')
          and generation_event.seq <= history_read.seq
        order by generation_event.seq desc limit 1) = ${generation.providerSessionId}` : sql``;
  // The task's runs and what each of them read are looked up once, then the
  // messages are held against that. Asking per message walked every run of the
  // task for each one. A read counts up to the revision it returned, and only
  // once its run has ended after that revision, so the earlier of the two times
  // is how far a message is known. Only the asked ids are cast to a time.
  // Runs that ended before the oldest asked message stay closed: mostly the
  // question is about one new message of a task with many runs.
  const askedIds = sql`string_to_array(${input.commentIds.join(",")}, ',')`;
  const taskRun = (binding: SQL) => sql`select task_run.id from ${heartbeatRuns} task_run
    where task_run.company_id = ${companyId} and task_run.agent_id = ${agentId} and ${binding}`;
  const known = sql`(
    with task_runs as materialized (
      ${taskRun(sql`task_run.native_issue_id = ${issueId}`)}
      union ${taskRun(sql`task_run.context_snapshot->>'issueId' = ${issueId}`)}
    ), history_reads as materialized (
      select reading_run.finished_at, history_read.comments
      from task_runs cross join lateral (select * from ${heartbeatRuns} own_run where own_run.id = task_runs.id offset 0) reading_run
      cross join lateral (select read_event.seq, read_event.payload->'comments' as comments from ${heartbeatRunEvents} read_event
        where read_event.company_id = ${companyId} and read_event.run_id = reading_run.id
          and read_event.event_type = ${TASK_HISTORY_READ_EVENT} offset 0) history_read
      where reading_run.finished_at >= (select min(date_trunc('milliseconds', asked.updated_at)) from ${issueComments} asked
        where asked.company_id = ${companyId} and asked.issue_id = ${issueId} and asked.id = any(${askedIds}::uuid[]))
        ${notCurrent} ${generationCondition}
    )
    select entry.key as comment_id, max(least(entry.value::timestamptz, history_reads.finished_at)) as known_until
    from history_reads cross join lateral jsonb_each_text(case when jsonb_typeof(history_reads.comments) = 'object'
      then history_reads.comments else '{}'::jsonb end) entry
    where entry.value is not null and entry.key = any(${askedIds})
    group by entry.key) known`;
  const rows = await tx.select({ id: issueComments.id }).from(issueComments)
    .innerJoin(known, sql`${issueComments.id} = known.comment_id::uuid`)
    .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      sql`known.known_until >= date_trunc('milliseconds', ${issueComments.updatedAt})`));
  return new Set(rows.map(row => row.id));
}

export async function commentsArrivedDuringRun(db: Pick<Db, "select">, input: {
  companyId: string; runId: string; agentId: string;
  comments: ReadonlyArray<{ id: string; authorAgentId: string | null; createdAt: Date; updatedAt: Date }>;
}): Promise<string[]> {
  if (input.comments.length === 0) return [];
  const [run] = await db.select({ startedAt: heartbeatRuns.startedAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const startedAt = run?.startedAt;
  if (!startedAt) return [];
  // Created after the turn started, or its text edited after then (arrivedAfterSql): a metadata change is not new input.
  const others = input.comments.filter(comment => comment.authorAgentId !== input.agentId);
  // An edit counts only when the revision this read returned is itself newer than the start, so a later edit
  // committed after the read never makes an earlier text look new, and a save that kept the text counts for nothing.
  const recent = others.filter(comment => comment.updatedAt.getTime() > startedAt.getTime());
  const edited = new Set(recent.length === 0 ? [] : (await db.select({ details: activityLog.details }).from(activityLog).where(and(
    eq(activityLog.companyId, input.companyId), eq(activityLog.action, "issue.queued_comment_edited"),
    sql`${activityLog.createdAt} > ${startedAt.toISOString()}::timestamptz`,
    inArray(sql`${activityLog.details}->>'commentId'`, recent.map(comment => comment.id)))))
    .map(row => String((row.details as Record<string, unknown> | null)?.commentId)));
  return others.filter(comment => comment.createdAt.getTime() > startedAt.getTime()
    || (comment.updatedAt.getTime() > startedAt.getTime() && edited.has(comment.id))).map(comment => comment.id);
}

export function taskHistoryHandlingGuidance(commentIds: readonly string[]) {
  return commentIds.length === 0 ? {} : {
    arrivedDuringThisTurn: commentIds.map(id => `${COMMENT_EVIDENCE_REF_PREFIX}${id}`),
    handling: "These comments arrived while this turn was running. For each one this turn applies, include its ref in the evidence of paperclip_finish or paperclip_block. Paperclip delivers any comment that is not cited to you again in a new turn after this one.",
  };
}

/** A report turn's own records that name a message its first turn took, whether or not it also reported the task: a
 * reply saved for that message, or the one reply that a later joined message asked to cover it too. The report can
 * still be owed then, and only the report is to be tried again. */
export function reportRunNamesSql(run: { id: SQL; companyId: SQL; agentId: SQL; status: SQL; resultJson: SQL; issueId: SQL }, commentId: SQL) {
  return sql`(${run.status} = 'succeeded' and (exists (select 1 from jsonb_each(case when jsonb_typeof(${run.resultJson}->'continuousReplies') = 'object'
        then ${run.resultJson}->'continuousReplies' else '{}'::jsonb end) own_reply
      where own_reply.value->'questionCommentIds' ? ${commentId}::text)
    or exists (select 1 from jsonb_each(case when jsonb_typeof(${run.resultJson}->'queuedSteeringAcknowledgements') = 'object'
        then ${run.resultJson}->'queuedSteeringAcknowledgements' else '{}'::jsonb end) joined
      where joined.value->>'status' = 'acknowledged' and joined.value->>'combinedOpeningId' = ${commentId}::text
        and ${steeredReplyCoversSql({ companyId: run.companyId, issueId: run.issueId, runId: run.id, agentId: run.agentId,
          commentId: sql`joined.key`, ackAt: sql`(joined.value->>'acknowledgedAt')::timestamptz` })})))`;
}

/**
 * A chat's report run (chat_task_completed) can take the person's waiting
 * message into its first turn (first-turn-queued-input.ts). Unlike a task
 * run's, its turn delivers that message only while the run lives or once the
 * run's answer was saved: a handoff card bound to that exact input, or the reply its completion delivery recorded
 * (chat-completion-delivery.ts acknowledgeChatCompletionReply), posted by the
 * run in the same chat and session after it took the message. That reply
 * answers the run's opening; a message steered in later is named by a reply of
 * its own, or by that same one (canDeliverSteerSql).
 * A progress note (report_progress) and a failed run's result summary are
 * never an answer (conversation-owed-input.ts). A report run that fails, or
 * ends with its final reply refused (a superseded report saves none), leaves
 * the message undelivered, so the release drain gives its waiting wake a run
 * of its own instead of cancelling it. The wake is consumed by that run, so
 * the message is released once. Every other run keeps the receipt's meaning.
 */
export function firstTurnJoinAnsweredSql(run: { id: SQL; companyId: SQL; agentId: SQL; contextSnapshot: SQL; finishedAt: SQL;
  resultJson: SQL; status: SQL; nativeIssueId: SQL }, commentId: SQL) {
  return sql`(${run.contextSnapshot}->>'wakeReason' is distinct from 'chat_task_completed'
    or ${run.finishedAt} is null
    or ${reportRunNamesSql({ ...run, issueId: sql`coalesce(${run.nativeIssueId}::text, ${run.contextSnapshot}->>'issueId')::uuid` }, commentId)}
    or (${run.status} = 'succeeded' and exists (select 1 from ${issueThreadInteractions} card
      join ${issues} chat on chat.company_id = card.company_id and chat.id = card.issue_id
      where card.company_id = ${run.companyId} and card.source_run_id = ${run.id}
        and card.created_by_agent_id = ${run.agentId} and card.source_comment_id = ${commentId}
        and card.issue_id::text = coalesce(${run.nativeIssueId}::text, ${run.contextSnapshot}->>'issueId')
        and chat.conversation_session_generation::text = ${run.contextSnapshot}->>'conversationSessionGeneration'
        -- A live provider question has policy 'none': the person's answer resumes this
        -- same turn, which still owes its reply. Only a handoff can stand in for that reply.
        and card.continuation_policy in ('wake_assignee', 'wake_assignee_on_accept')
        and ((card.kind = 'ask_user_questions' and card.status in ('pending', 'answered'))
          or (card.kind in ('request_confirmation', 'request_checkbox_confirmation')
            and card.status in ('pending', 'accepted', 'rejected')))
        and card.created_at >= (${run.contextSnapshot}->'firstTurnQueuedInput'->>'claimedAt')::timestamptz))
    or exists (select 1 from ${chatCompletionDeliveries} answered
      join ${issueComments} report_reply on report_reply.company_id = answered.company_id
        and report_reply.id = answered.response_comment_id
      join ${issues} chat on chat.company_id = report_reply.company_id and chat.id = report_reply.issue_id
      where answered.company_id = ${run.companyId} and answered.target_run_id = ${run.id} and answered.status = 'delivered'
        and report_reply.created_by_run_id = ${run.id} and report_reply.author_agent_id = ${run.agentId}
        and report_reply.deleted_at is null
        and report_reply.issue_id::text = coalesce(${run.nativeIssueId}::text, ${run.contextSnapshot}->>'issueId')
        and chat.conversation_session_generation::text
          = coalesce(${run.contextSnapshot}->>'conversationSessionGeneration', chat.conversation_session_generation::text)
        and report_reply.created_at >= (${run.contextSnapshot}->'firstTurnQueuedInput'->>'claimedAt')::timestamptz
        and btrim(report_reply.body) <> ''
        and coalesce(report_reply.client_request_id, '') not like ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}
        and ${authoredReportReplySql(run, { id: sql`report_reply.id`, body: sql`report_reply.body` })}
        and report_reply.body <> 'Run completed. Agent did not post a summary comment this run (transcript withheld — see run log).'
        and not coalesce(${run.status} = 'failed'
          and ${run.resultJson}#>>'{presentationDecision,chosenSource}' = 'semantic_result_summary'
          and ${run.resultJson}#>>'{presentationDecision,commentId}' = report_reply.id::text, false)
        and not exists (select 1 from jsonb_each(case when jsonb_typeof(${run.resultJson}->'semanticToolReceipts') = 'object'
            then ${run.resultJson}->'semanticToolReceipts' else '{}'::jsonb end) progress
          where progress.value->>'operationId' = 'report_progress'
            and progress.value#>>'{result,commentId}' = report_reply.id::text)))`;
}

/**
 * The comment row was taken into an accepted first provider turn of a run of
 * this agent on this task, and not edited after that run sealed its input.
 */
function firstTurnDeliveredSql(companyId: string, issueId: string, agentId: string) {
  // Fork: a run that ended before the comment's last change cannot have taken it (claimedAt is asked for below), so its
  // end decides first and its saved context and result, often hundreds of KB, stay closed. Whatever takes a finished run up
  // again clears its end, so a saved end lies before the run's claim only by the difference of two servers' clocks. Two
  // hours is far beyond that. An end still earlier would have the message delivered a second time, never dropped.
  // "offset 0" keeps this a check per comment. Without it the planner joins, and reads every run's JSON before the end.
  return sql`exists (select 1 from ${heartbeatRuns} first_turn_run
      where first_turn_run.company_id = ${companyId} and first_turn_run.agent_id = ${agentId}
        and (first_turn_run.finished_at is null or first_turn_run.finished_at >= ${issueComments.updatedAt} - ${RUN_END_CLOCK_DIFFERENCE})
        and (first_turn_run.native_issue_id = ${issueId} or first_turn_run.context_snapshot->>'issueId' = ${issueId})
        and not coalesce(first_turn_run.result_json->'steeredWakeReleases' ? ${issueComments.id}::text, false)
        and first_turn_run.context_snapshot->'firstTurnQueuedInput'->>'schema' = 'paperclip.first-turn-queued-input.v1'
        and first_turn_run.context_snapshot->'firstTurnQueuedInput'->>'runId' = first_turn_run.id::text
        and first_turn_run.context_snapshot->'firstTurnQueuedInput'->'commentIds' ? ${issueComments.id}::text
        and (first_turn_run.context_snapshot->'firstTurnQueuedInput'->>'claimedAt')::timestamptz >= date_trunc('milliseconds', ${issueComments.updatedAt})
        and exists (select 1 from ${heartbeatRunEvents} accepted
          where accepted.company_id = ${companyId} and accepted.run_id = first_turn_run.id
            and accepted.event_type in ('turn.accepted', 'turn.started'))
        and ${firstTurnJoinAnsweredSql({ id: sql`first_turn_run.id`, companyId: sql`first_turn_run.company_id`,
          agentId: sql`first_turn_run.agent_id`, contextSnapshot: sql`first_turn_run.context_snapshot`,
          finishedAt: sql`first_turn_run.finished_at`, resultJson: sql`first_turn_run.result_json`,
          status: sql`first_turn_run.status`, nativeIssueId: sql`first_turn_run.native_issue_id` }, sql`${issueComments.id}`)} offset 0)`;
}

/**
 * The comment ids a run's own first-turn receipt sealed, once that run's
 * provider accepted the turn. A receipt alone proves nothing: the run may
 * have failed before acceptance, and a retry copies its predecessor's
 * receipt. A message edited after the seal is still undelivered. Same
 * evidence as `firstTurnDeliveredSql`.
 */
export function acceptedFirstTurnCommentIdsSql(run: { id: typeof heartbeatRuns.id; companyId: typeof heartbeatRuns.companyId;
  agentId: typeof heartbeatRuns.agentId; contextSnapshot: typeof heartbeatRuns.contextSnapshot; finishedAt: typeof heartbeatRuns.finishedAt;
  resultJson: typeof heartbeatRuns.resultJson; status: typeof heartbeatRuns.status; nativeIssueId: typeof heartbeatRuns.nativeIssueId }) {
  return sql<string[] | null>`case
    when ${run.contextSnapshot} #>> '{firstTurnQueuedInput,schema}' = 'paperclip.first-turn-queued-input.v1'
      and ${run.contextSnapshot} #>> '{firstTurnQueuedInput,runId}' = ${run.id}::text
      and ${run.contextSnapshot} #>> '{firstTurnQueuedInput,claimedAt}' is not null
      and jsonb_typeof(${run.contextSnapshot} #> '{firstTurnQueuedInput,commentIds}') = 'array'
      and exists (select 1 from ${heartbeatRunEvents} accepted
        where accepted.company_id = ${run.companyId} and accepted.run_id = ${run.id}
          and accepted.event_type in ('turn.accepted', 'turn.started'))
    then (select jsonb_agg(sealed_comment.id::text order by sealed.position)
      from (select case when raw.id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
          then raw.id::uuid end as id, raw.position
        from jsonb_array_elements_text(${run.contextSnapshot} #> '{firstTurnQueuedInput,commentIds}')
          with ordinality as raw(id, position)) sealed
      join ${issueComments} sealed_comment on sealed_comment.id = sealed.id
        and sealed_comment.company_id = ${run.companyId}
      where (${run.contextSnapshot} #>> '{firstTurnQueuedInput,claimedAt}')::timestamptz
        >= date_trunc('milliseconds', sealed_comment.updated_at)
        and ${firstTurnJoinAnsweredSql({ id: sql`${run.id}`, companyId: sql`${run.companyId}`, agentId: sql`${run.agentId}`,
          contextSnapshot: sql`${run.contextSnapshot}`, finishedAt: sql`${run.finishedAt}`, resultJson: sql`${run.resultJson}`,
          status: sql`${run.status}`, nativeIssueId: sql`${run.nativeIssueId}` }, sql`sealed_comment.id`)}) end`;
}

/** Ids that an accepted first provider turn already received (see `deliveredQueuedCommentIds`). */
export async function firstTurnDeliveredCommentIds(tx: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; commentIds: string[];
}): Promise<Set<string>> {
  if (input.commentIds.length === 0) return new Set();
  const rows = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
    inArray(issueComments.id, input.commentIds), firstTurnDeliveredSql(input.companyId, input.issueId, input.agentId)));
  return new Set(rows.map(row => row.id));
}

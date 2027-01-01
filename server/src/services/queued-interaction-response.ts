import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions, runIdentityContexts, type Db } from "@paperclipai/db";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { queuedCommentIdsFromWakePayload, wakeNeedsOwnTurn } from "../lib/queued-comment-context.js";
import { deriveCommentId } from "../modules/run-dispatch/index.js";
import { currentConversationCommentCondition } from "./agent-conversations.js";
import { projectHumanInteractionResponse } from "./execution-continuation.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { firstTurnClaimedCommentIds } from "./native-runtime/first-turn-queued-input.js";
import type { IssueComment, IssueQueuedCommentEntry } from "@paperclipai/shared";
import { withoutMarks } from "./question-answer-mark.fork.js";
import { PROSE_BESIDE_CARD_REPLY_KEY_PREFIX } from "./chat-prose-beside-card.js";
import { toldToLeaveAnswer } from "./answers-not-brought.fork.js";

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** The exact resolved response returned to a live assignee run by its tools. */
export const INTERACTION_RESPONSE_READ_EVENT = "interaction.response_read";

export async function recordInteractionResponseRead(db: Db, input: {
  companyId: string; agentId: string; runId: string;
  issue: { id: string; companyId: string; assigneeAgentId: string | null };
  interactions: Array<{ id: string; status: string; resultSha256: string; resolvedAt?: Date | string | null }>;
}) {
  if (input.issue.companyId !== input.companyId || input.issue.assigneeAgentId !== input.agentId) return;
  const resolved = input.interactions.filter(row => ["accepted", "answered", "rejected"].includes(row.status) && row.resolvedAt);
  if (!resolved.length) return;
  // One API result has one receipt boundary: an append failure must not
  // leave any of its unseen answers marked as read.
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [run] = await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.status, "running"),
    ));
    if (record(run?.context).issueId !== input.issue.id) return;
    const previous = await tx.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
      eq(heartbeatRunEvents.eventType, INTERACTION_RESPONSE_READ_EVENT),
    ));
    const seen = new Map<string, unknown[]>();
    for (const event of previous) {
      const id = String(record(event.payload).interactionId);
      seen.set(id, [...(seen.get(id) ?? []), event.payload]);
    }
    for (const row of resolved) {
      const payload = { issueId: input.issue.id, interactionId: row.id, status: row.status,
        resolvedAt: new Date(row.resolvedAt!).toISOString(), resultSha256: row.resultSha256 };
      if (seen.get(row.id)?.some(previous => isDeepStrictEqual(previous, payload))) continue;
      await appendHeartbeatRunEvent(tx, { companyId: input.companyId, agentId: input.agentId, runId: input.runId,
        eventType: INTERACTION_RESPONSE_READ_EVENT, stream: "system", level: "info", payload });
    }
  });
}

/** Ours: the digest a read receipt names an answer's stored revision by (its result, as Postgres writes the JSON). */
export function resultRevisionSql(result: SQL) {
  return sql<string>`encode(sha256(convert_to(coalesce(${result}, 'null'::jsonb)::text, 'UTF8')), 'hex')`;
}

/** Interaction receipts keep their typed payload; they never become editable comments. */
export function queuedInteractionId(payload: unknown): string | null {
  const p = record(payload);
  return p.mutation === "interaction" && typeof p.interactionId === "string"
    && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(p.interactionId)
    && ["accepted", "answered", "rejected"].includes(String(p.interactionStatus))
    && p.externalChatContinuation !== true
    ? p.interactionId : null;
}

/**
 * A governed tool action resolves as approve = run: by the time a receipt for
 * it waits behind another turn, the tool already ran or was declined, and the
 * approval card shows that outcome. The receipt only hands the recorded result
 * to the agent. It still counts as owed input for delivery and recovery, but it
 * is not a message the person can send, steer or interrupt with, so the
 * composer queue never lists it. The saved interaction decides this, because a
 * recovered wake does not carry the tool action fields of the original one.
 */
export function isToolActionConfirmation(interaction: { kind: string; payload?: unknown }): boolean {
  const toolAction = record(record(interaction.payload).toolAction);
  return interaction.kind === "request_confirmation" && Object.keys(toolAction).length > 0;
}

export function discardableQueuedInteractionUserId(interaction: {
  kind: string; status: string; resolvedByUserId?: string | null; resolvedByAgentId?: string | null;
}): string | null {
  return interaction.kind === "connection_intent" && interaction.status === "rejected"
    && !interaction.resolvedByAgentId ? interaction.resolvedByUserId ?? null : null;
}

/**
 * One readable line for a queued response. The steering body also carries the
 * typed JSON receipt for the agent; people only ever see this line.
 */
export function queuedInteractionSummary(interaction: {
  kind: string; status: string; title?: string | null; payload?: unknown;
}): string {
  const p = record(interaction.payload);
  if (interaction.kind === "connection_intent") {
    const service = typeof p.serviceName === "string" && p.serviceName.trim() ? p.serviceName.trim() : null;
    const subject = service ? `${service} connection` : interaction.title ?? "Connection request";
    return interaction.status === "rejected" ? `Declined: ${subject}` : `Connected: ${subject}`;
  }
  const label = interaction.status === "accepted" ? "Accepted" : interaction.status === "rejected" ? "Rejected" : "Answered";
  const subject = interaction.title ?? (typeof p.prompt === "string" ? p.prompt : null) ?? "Questions";
  return `${label}: ${subject}`;
}

// Table-qualified on purpose: Drizzle select-list columns would otherwise
// bind to the subquery's own row. Delivery does not require completing a task:
// a successful live run can consume the answer and leave more work to do.
// A silent/tool-only success is not acknowledgment: require a durable reply
// by that run on this task after the exact response read.
// A person's comment cannot stand in for the run's own reply.
// Ours: the run that asked never counts. It goes on after its question, and a look at its cards says nothing about whether it has taken the answer up:
// its next words may be about something else. The answer has a turn of its own, which is told that this one may have used it already.
// Nor does one that was told to leave the answer to the next turn: counted here, nobody would act on it.
// A connection request stays as it is: what comes back there isn't an answer in words, and its turn has always gone on.
function consumedInteractionResponseExists(companyId: string, issueId: string, runId?: string, agentId?: string) {
  // Keep the assignee join outside the issue lookup. Otherwise PostgreSQL
  // can unpack every context in a busy agent's history to find this task.
  return sql<boolean>`EXISTS (SELECT 1 FROM heartbeat_run_events response_read
    JOIN (
      SELECT id, company_id, agent_id, started_at, finished_at FROM heartbeat_runs
      WHERE company_id = ${companyId} AND context_snapshot->>'issueId' = ${issueId}
        AND status = 'succeeded' AND started_at IS NOT NULL
        ${runId ? sql`AND id = ${runId}` : sql``}
      OFFSET 0
    ) consuming_run ON consuming_run.id = response_read.run_id
      AND consuming_run.company_id = response_read.company_id AND consuming_run.agent_id = response_read.agent_id
    JOIN issues consumed_task ON consumed_task.id = ${issueId} AND consumed_task.company_id = response_read.company_id
    WHERE response_read.company_id = ${companyId}
      AND response_read.event_type = ${INTERACTION_RESPONSE_READ_EVENT}
      AND response_read.payload->>'issueId' = ${issueId}
      -- Reading and acknowledging a plan decision cannot do the work. Only its implementation turn delivers it.
      AND NOT (issue_thread_interactions.kind = 'request_confirmation' AND issue_thread_interactions.status = 'accepted'
        AND issue_thread_interactions.payload @> '{"target":{"type":"issue_document","key":"plan"}}'::jsonb)
      AND response_read.payload->>'interactionId' = issue_thread_interactions.id::text
      AND response_read.payload->>'status' = issue_thread_interactions.status
      AND (response_read.payload->>'resolvedAt')::timestamptz = issue_thread_interactions.resolved_at
      AND (response_read.payload->>'resultSha256' = ${resultRevisionSql(sql`issue_thread_interactions.result`)}
        OR response_read.payload->'result' = COALESCE(issue_thread_interactions.result, 'null'::jsonb))
      AND consuming_run.agent_id = consumed_task.assignee_agent_id
      AND (issue_thread_interactions.kind = 'connection_intent' OR consuming_run.id IS DISTINCT FROM issue_thread_interactions.source_run_id)
      AND NOT ${toldToLeaveAnswer(companyId, sql`consuming_run.id`, sql`issue_thread_interactions.resolved_at`)}
      AND response_read.created_at >= issue_thread_interactions.resolved_at
      AND response_read.created_at >= consuming_run.started_at
      AND consuming_run.finished_at >= date_trunc('milliseconds', response_read.created_at)
      AND EXISTS (SELECT 1 FROM issue_comments response_reply
        WHERE response_reply.company_id = response_read.company_id AND response_reply.issue_id = ${issueId}
          AND response_reply.created_by_run_id = consuming_run.id AND response_reply.author_agent_id = consuming_run.agent_id
          AND response_reply.author_user_id IS NULL
          AND response_reply.author_type IS DISTINCT FROM 'user'
          AND response_reply.deleted_at IS NULL AND length(btrim(response_reply.body)) > 0
          AND response_reply.created_at >= response_read.created_at
          -- Prose shown beside a card is display only: it is no reply to the answer.
          AND coalesce(response_reply.client_request_id, '') NOT LIKE ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}
          -- A saved native final replies only if that final was written after the read.
          -- A final written before the read and saved after it does not answer.
          AND (coalesce(response_reply.client_request_id, '') NOT LIKE 'native-final:%' OR EXISTS (
            SELECT 1 FROM heartbeat_run_events reply_final
            WHERE reply_final.company_id = response_read.company_id AND reply_final.run_id = consuming_run.id
              AND reply_final.event_type = 'item.completed' AND reply_final.seq > response_read.seq
              AND response_reply.client_request_id = 'native-final:' || consuming_run.id::text || ':'
                || coalesce(reply_final.payload #>> '{prpEvent,itemId}', reply_final.payload #>> '{prpEvent,payload,itemId}'))))
      ${agentId ? sql`AND consuming_run.agent_id = ${agentId}` : sql``})`;
}

type InteractionRow = typeof issueThreadInteractions.$inferSelect;
type QuestionSteerScope = { payload: unknown; runId: string; agentId: string; parkedSource?: { wakeId: string; commentId: string } };

async function hasSucceededQuestionSteer(db: Pick<Db, "select">, interaction: InteractionRow, scope?: QuestionSteerScope): Promise<boolean> {
  const { id, companyId, issueId, createdByAgentId: agentId, updatedAt } = interaction;
  if (!agentId || interaction.kind !== "ask_user_questions" || (scope && scope.agentId !== agentId)) return false;
  const answer = projectHumanInteractionResponse(interaction);
  if (!answer) return false;
  const payload = record(scope?.payload), context = record(payload._paperclipWakeContext), source = scope?.parkedSource;
  const supplied = record(record(payload.queuedSteeringReservations)[id]);
  if (scope && (typeof supplied.queueId !== "string" || supplied.targetRunId !== scope.runId)) return false;
  const only = (value: unknown, entry: string) => value == null || (Array.isArray(value) && value.every(item => item === entry));
  if (source && (interaction.sourceCommentId !== source.commentId || context.interactionId !== id || payload.queuedCommentInterrupt ||
    context.source !== "issue.interaction.respond" || context.wakeReason !== "issue_commented" || context.wakeReasons !== undefined ||
    !only(context.interactionIds, id) || !only(payload.wakeCommentIds, source.commentId) || !only(context.wakeCommentIds, source.commentId) ||
    [payload.commentId, payload.wakeCommentId, context.sourceCommentId, context.commentId, context.wakeCommentId]
      .some(value => value != null && value !== source.commentId))) return false;
  const revision = updatedAt.toISOString();
  const digest = createHash("sha256").update(queuedInteractionSteeringBody(interaction)).digest("hex");

  const reservation = sql`${agentWakeupRequests.payload}->'queuedSteeringReservations'->${id}::text`;
  const turn = sql`(${reservation})->>'expectedTurnId'`;
  const event = sql`${heartbeatRunEvents.payload}->'prpEvent'`;
  // Compare exact UTF-8 bytes via the verified reservation digest, never bind the answer text.
  const text = sql`${event}->'payload'->>'text'`;
  const [receipt] = await db.select({ id: heartbeatRunEvents.id }).from(agentWakeupRequests)
    .innerJoin(issues, and(eq(issues.id, issueId), eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "succeeded"),
      sql`${heartbeatRuns.id}::text = (${reservation})->>'targetRunId'`, scope?.runId ? eq(heartbeatRuns.id, scope.runId) : undefined))
    .innerJoin(heartbeatRunEvents, and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.agentId, agentId),
      eq(heartbeatRunEvents.runId, heartbeatRuns.id), eq(heartbeatRunEvents.eventType, "item.started"),
      sql`${heartbeatRunEvents.sourceEventId} is not null and ${heartbeatRunEvents.sourceSeq} is not null
        and ${heartbeatRunEvents.sourceInstanceId} = ${heartbeatRuns.runnerInstanceId}::text
        and ${event}->>'sourceKind' = 'runner' and ${event}->>'runId' = ${heartbeatRuns.id}::text
        and ${event}->>'normalizedSessionId' = ${heartbeatRuns.nativeSessionId}::text
        and ${event}->'payload'->>'kind' = 'userMessage'
        and (coalesce(${text}, '') collate "C" = ''
          or encode(sha256(convert_to(${text}, 'UTF8')), 'hex') collate "C" = (${reservation})->>'messageDigest')
        and ${event}->>'turnId' = ${turn} and ${event}->>'itemId' = (${turn}) || ':input:' || ${id}::text
        and ${heartbeatRunEvents.createdAt} >= ${heartbeatRuns.startedAt}
        and ${heartbeatRunEvents.createdAt} >= date_trunc('milliseconds', ${revision}::timestamptz)
        and ${heartbeatRuns.finishedAt} >= date_trunc('milliseconds', ${heartbeatRunEvents.createdAt})`))
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${id}`), sql`${agentWakeupRequests.idempotencyKey} like 'question-response:%'`,
      eq(agentWakeupRequests.source, "automation"),
      eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, answer.resolvedByUserId),
      sql`${agentWakeupRequests.payload} @> ${JSON.stringify({ issueId, mutation: "interaction", interactionId: id,
        interactionStatus: "answered" })}::jsonb
        and ${agentWakeupRequests.payload}->'externalChatContinuation' is distinct from 'true'::jsonb`,
      sql`(${reservation})->>'queueId' = ${agentWakeupRequests.id}::text
        and (${reservation})->>'messageDigest' = ${digest} and (${reservation})->>'commentUpdatedAt' = ${revision}
        and jsonb_typeof((${reservation})->'expectedTurnId') = 'string' and length(btrim(${turn})) > 0`,
      scope ? sql`${reservation} = ${JSON.stringify(supplied)}::jsonb` : undefined,
      source ? sql`${agentWakeupRequests.id} = ${source.wakeId} and ${agentWakeupRequests.coalescedCount} = 0
        and ${agentWakeupRequests.status} = 'deferred_issue_execution' and ${agentWakeupRequests.runId} is null
        and jsonb_typeof(${event}->'payload'->'text') = 'string'
        and ${issues.conversationAgentId} = ${agentId} and ${issues.conversationUserId} = ${answer.resolvedByUserId}
        and ${heartbeatRuns.responsibleUserId} = ${issues.conversationUserId}
        and ${heartbeatRuns.contextSnapshot}->'conversationSessionGeneration' = to_jsonb(${issues.conversationSessionGeneration})
        and not coalesce(${heartbeatRuns.resultJson} ?| array['personStop', 'personStopHeld', 'executionCancellation'], false)
        and exists (select 1 from ${agentWakeupRequests} parked
          join ${heartbeatRuns} failed on failed.id::text = parked.payload->>'preDispatchSourceRunId'
            and failed.company_id = parked.company_id and failed.agent_id = parked.agent_id and failed.status = 'failed'
            and coalesce(failed.native_issue_id::text, failed.issue_id::text, failed.context_snapshot->>'issueId') = ${issueId}
          join ${issueComments} on ${issueComments.id} = ${source.commentId} and ${issueComments.companyId} = parked.company_id
            and ${issueComments.issueId} = ${issueId} and ${issueComments.authorUserId} = ${issues.conversationUserId}
            and ${issueComments.authorType} = 'user' and ${issueComments.authorAgentId} is null and ${issueComments.createdByRunId} is null
            and ${issueComments.deletedAt} is null and ${issueComments.conversationSessionGeneration} is null
            and btrim(${issueComments.body}) <> '/new' and ${currentConversationCommentCondition()}
          where parked.company_id = ${companyId} and parked.agent_id = ${agentId} and parked.status = 'deferred_issue_execution'
            and parked.run_id is null and parked.payload->>'issueId' = ${issueId} and parked.payload->'preDispatchInputOnly' = 'true'::jsonb
            and parked.idempotency_key = 'continuous-unanswered:' || (parked.payload->>'preDispatchSourceRunId')
            and parked.payload#>'{_paperclipWakeContext,conversationSessionGeneration}' = to_jsonb(${issues.conversationSessionGeneration})
            and parked.payload#>'{_paperclipWakeContext,wakeCommentIds}' @> jsonb_build_array(${source.commentId}::text))` : undefined,
    )).limit(1);
  return Boolean(receipt);
}

export async function hasConsumedInteractionResponse(db: Pick<Db, "select">, input: QuestionSteerScope & {
  companyId: string; issueId: string;
}) {
  const id = queuedInteractionId(input.payload);
  if (!id) return false;
  const { companyId, issueId, runId, agentId } = input;
  const [row] = await db.select({ interaction: issueThreadInteractions,
    readByTool: consumedInteractionResponseExists(companyId, issueId, runId, agentId),
  }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
    eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.status, String(record(input.payload).interactionStatus)),
  )).limit(1);
  if (input.parkedSource) return !!row && hasSucceededQuestionSteer(db, row.interaction, input);
  if (!row || row.readByTool) return Boolean(row);
  const { interaction } = row;
  if (await hasSucceededQuestionSteer(db, interaction, input)) return true;
  if (interaction.kind !== "ask_user_questions" || interaction.createdByAgentId !== agentId || !interaction.sourceRunId) return false;
  const answer = projectHumanInteractionResponse(interaction);
  if (!answer) return false;

  const [candidate] = await db.select({ run: heartbeatRuns, wake: agentWakeupRequests.payload }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.id, issueId), eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId)))
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.reason, "issue_status_changed"),
      eq(agentWakeupRequests.requestedByActorType, "system"), sql`${agentWakeupRequests.idempotencyKey} like 'native-status:%:continuation'`,
      sql`${agentWakeupRequests.requestedByActorId} = 'native-status-wake-dispatch:' || (${heartbeatRuns.contextSnapshot}->>'nativeStatusWakeIntentId')`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.status, "succeeded"), eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.retryOfRunId, interaction.sourceRunId),
      sql`${heartbeatRuns.contextSnapshot} @> ${JSON.stringify({ issueId, statusDecisionSource: "native_status_decision" })}::jsonb`)).limit(1);
  if (!candidate || interaction.sourceRunId === runId) return false;
  const { run, wake: wakePayload } = candidate;
  const context = record(run.contextSnapshot), wake = record(context.paperclipWake), taken = record(context.parkedInputTaken);
  if (!run.startedAt || !run.finishedAt || deriveCommentId(context, wakePayload) || wake.agentMessage
    || wake.latestCommentId || (Array.isArray(wake.comments) && wake.comments.length) || queuedCommentIdsFromWakePayload(wakePayload).length
    || (Array.isArray(context.carriedQuestionCommentIds) && context.carriedQuestionCommentIds.length)
    || (taken.runId === runId && Array.isArray(taken.commentIds) && taken.commentIds.length)
    || firstTurnClaimedCommentIds({ id: run.id, contextSnapshot: context }).size) return false;
  const profile = record(run.runnerProfileJson), witness = record(profile.nativeOpeningHumanResponses);
  const revision = nativeSha256(answer);
  if (record(witness.bootstrap)[id] !== revision && record(witness.resume)[id] !== revision) return false;

  const [reply] = await db.select({ id: issueComments.id, at: issueComments.createdAt, deletedAt: issueComments.deletedAt }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    eq(issueComments.createdByRunId, runId), eq(issueComments.authorAgentId, agentId),
    sql`${issueComments.authorUserId} is null and ${issueComments.authorType} is distinct from 'user' and length(btrim(${issueComments.body})) > 0`,
    // Prose shown beside a card is display only: it is no reply to the answer.
    sql`coalesce(${issueComments.clientRequestId}, '') not like ${PROSE_BESIDE_CARD_REPLY_KEY_PREFIX + '%'}`,
  )).orderBy(issueComments.createdAt).limit(1);
  if (!reply || reply.deletedAt || !run.runnerInstanceId || !run.nativeSessionId) return false;
  const field = (path: string) => sql<string | null>`${heartbeatRunEvents.payload} #>> ${`{prpEvent,${path}}`}::text[]`;
  const events = await db.select({ id: heartbeatRunEvents.id, type: heartbeatRunEvents.eventType, at: heartbeatRunEvents.createdAt,
    sourced: sql<boolean>`${heartbeatRunEvents.sourceEventId} is not null`, source: heartbeatRunEvents.sourceInstanceId,
    sourceSeq: heartbeatRunEvents.sourceSeq, runId: field("runId"), kind: field("sourceKind"), session: field("normalizedSessionId"),
    turn: field("turnId"), item: field("itemId"), itemKind: field("payload,kind"), payloadTurn: field("payload,turnId"),
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.agentId, agentId))).orderBy(heartbeatRunEvents.sourceSeq, heartbeatRunEvents.seq);
  const replyAt = reply.at.getTime();
  const beforeReply = (row: { at: Date }) => row.at.getTime() < replyAt;
  const own = events.filter(row => row.sourced && row.source === run.runnerInstanceId && row.sourceSeq != null
    && row.kind === "runner" && row.runId === runId && row.session === run.nativeSessionId);
  const terminal = ["turn.completed", "turn.failed", "turn.interrupted", "turn.cancelled"];
  const isLifecycle = (row: { type: string }) => ["turn.submitted", "turn.started", "turn.accepted", ...terminal].includes(row.type);
  const lifecycle = own.filter(isLifecycle);
  const [submitted] = lifecycle;
  if (submitted?.type !== "turn.submitted" || !beforeReply(submitted) || submitted.at < run.startedAt
    || submitted.at < interaction.resolvedAt!) return false;
  let accepted: (typeof events)[number] | undefined, openingItems: (typeof events)[number][] = [];
  if (submitted.turn != null) {
    const next = lifecycle[1]?.type === "turn.started" ? lifecycle[2] : lifecycle[1];
    if (next?.type === "turn.accepted" && next.turn === submitted.turn) accepted = next;
  } else {
    let started = false, chain: string | null = null;
    for (const [index, row] of own.filter(row => row.sourceSeq! > submitted.sourceSeq!).slice(0, 16).entries()) {
      chain ??= row.turn;
      if (row.sourceSeq !== submitted.sourceSeq! + index + 1 || !beforeReply(row) || !chain || row.turn !== chain) return false;
      const ofOpening = row.item === `${chain}:input:opening` && row.itemKind === "userMessage";
      if (row.type === "turn.started" && !started) started = true;
      else if (row.type === "turn.accepted" && !accepted) accepted = row;
      else if (row.type === "item.started" && ofOpening && started && !openingItems.length) openingItems = [row];
      else if (row.type === "item.completed" && ofOpening && openingItems.length === 1) openingItems.push(row);
      else if (row.type !== "provider.notice.recorded") return false;
      if (accepted && openingItems.length === 2) break;
    }
    if (openingItems.length !== 2) return false;
  }
  const turn = accepted?.turn;
  if (!accepted || !turn || accepted.payloadTurn !== turn || !beforeReply(accepted) || accepted.at > run.finishedAt
    || events.some(row => row.sourced && !(row.at.getTime() > replyAt) && row !== submitted && isLifecycle(row)
      && (row.type === "turn.submitted" || row.turn !== turn))
    || own.find(row => row.turn === turn && terminal.includes(row.type))?.type !== "turn.completed") return false;
  const [submittedRow] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
    .where(eq(heartbeatRunEvents.id, submitted.id)).limit(1);
  const submission = record(record(submittedRow?.payload).prpEvent);

  const text = record(submission.payload).text;
  if (typeof text !== "string") return false;
  let opening: Record<string, unknown>;
  try { opening = record(JSON.parse(text)); } catch { return false; }
  const execution = record(profile.nativeExecutionInput);
  const resumed = opening.schema === "paperclip.native-continuation.v1";
  const responses = record(resumed ? witness.resume : witness.bootstrap);
  if (responses[id] !== revision) return false;
  if (resumed) {
    if (typeof execution.continuationPrompt !== "string" || opening.events !== execution.continuationPrompt) return false;
  } else {
    const prepared = record(execution.task).prompt, actual = record(opening.task).prompt;
    if (opening.schema !== "paperclip.native-model-envelope.v3" || typeof prepared !== "string"
      || (actual !== prepared && !(typeof execution.initialCommunicationGuidance === "string"
        && execution.initialCommunicationGuidance && actual === `${execution.initialCommunicationGuidance}\n\n${prepared}`))) return false;
  }

  const result = record(run.resultJson);
  const possiblyBeforeReply = (at: unknown) => !(typeof at === "string" && Date.parse(at) > reply.at.getTime());
  if (Object.values(record(result.queuedSteeringAcknowledgements)).some(value => possiblyBeforeReply(record(value).acknowledgedAt))
    || (Array.isArray(result.automaticSteeringSends) && result.automaticSteeringSends.some(send =>
      record(send).state !== "rejected" && possiblyBeforeReply(record(send).recordedAt)))
    || (Array.isArray(result.nativeSteeringCommands) && result.nativeSteeringCommands.some(command =>
      record(command).reserved === true && ["pending", "acknowledged"].includes(String(record(command).state))))) return false;
  if (events.some(row => !(row.at.getTime() > replyAt) && !openingItems.includes(row)
    && (row.itemKind === "userMessage" || (row.type === "item.completed" && row.itemKind === "steering_acknowledgement")))) return false;
  const [steering] = await db.select({ id: runIdentityContexts.id }).from(runIdentityContexts).where(and(
    eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.cause, "steering"),
    sql`${runIdentityContexts.createdAt} <= (select reply.created_at from ${issueComments} reply where reply.id = ${reply.id})`,
  )).limit(1);
  if (steering) return false;

  const otherIds = Object.keys(responses).filter(other => other !== id);
  if (!otherIds.length) return true;
  const competing = await db.select({ interaction: issueThreadInteractions }).from(issueThreadInteractions)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]),
      sql`${agentWakeupRequests.payload} @> jsonb_build_object('issueId', ${issueId}::text, 'mutation', 'interaction',
        'interactionId', ${issueThreadInteractions.id}::text, 'interactionStatus', ${issueThreadInteractions.status})`))
    .where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
      inArray(issueThreadInteractions.id, otherIds), sql`NOT ${deliveredInteractionRunExists(companyId, issueId)}`));
  return !competing.some(({ interaction: other }) => {
    const projected = projectHumanInteractionResponse(other);
    return projected !== null && responses[other.id] === nativeSha256(projected);
  });
}

/** Pending card-creation wakes and failed/cancelled starts do not count. */
function deliveredInteractionRunExists(companyId: string, issueId: string) {
  return sql<boolean>`(${consumedInteractionResponseExists(companyId, issueId)} OR EXISTS (SELECT 1 FROM heartbeat_runs delivered_run
    WHERE delivered_run.company_id = ${companyId}
      AND delivered_run.context_snapshot->>'issueId' = ${issueId}
      AND delivered_run.context_snapshot->>'interactionId' = issue_thread_interactions.id::text
      AND delivered_run.context_snapshot->>'interactionStatus' = issue_thread_interactions.status
      AND delivered_run.started_at IS NOT NULL
      AND delivered_run.status IN ('running', 'succeeded')))`;
}

/**
 * The explicit steering message for a resolved interaction. It preserves the
 * question labels, selected options, custom answers, approval target and exact
 * revision. (Ours: not the server's own marks. The page is given this text with its queue.)
 */
export function queuedInteractionSteeringBody(interaction: {
  id: string; kind: string; status: string; title?: string | null; payload?: unknown; result?: unknown;
}): string {
  return `${queuedInteractionSummary(interaction)}\n\n${JSON.stringify({
    interactionId: interaction.id, kind: interaction.kind, status: interaction.status,
    payload: withoutMarks(interaction.payload), result: record(interaction.result),
  }, null, 2)}`;
}

export type QueuedInteractionResponse = NonNullable<Awaited<ReturnType<typeof readQueuedInteractionResponse>>>;

/** A stored human answer can reach its assignee while dependency work stays blocked. */
export async function isVerifiedDependencyInteractionResponse(db: Pick<Db, "select">, input: {
  companyId: string; issueId: string; agentId: string; context: unknown;
}): Promise<boolean> {
  const id = queuedInteractionId(input.context);
  if (!id) return false;
  const context = record(input.context);
  const [interaction] = await db.select({ status: issueThreadInteractions.status, kind: issueThreadInteractions.kind,
    resolvedByUserId: issueThreadInteractions.resolvedByUserId, resolvedAt: issueThreadInteractions.resolvedAt })
    .from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.companyId, input.companyId),
      eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.createdByAgentId, input.agentId),
    )).limit(1);
  return Boolean(interaction?.resolvedByUserId && interaction.resolvedAt
    && interaction.status === context.interactionStatus
    && (context.interactionKind === undefined || interaction.kind === context.interactionKind));
}

export async function readQueuedInteractionResponse(db: Db, companyId: string, issueId: string, payload: unknown) {
  const id = queuedInteractionId(payload);
  if (!id) return null;
  const [row] = await db.select({
    interaction: issueThreadInteractions,
    delivered: deliveredInteractionRunExists(companyId, issueId),
  }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.companyId, companyId),
    eq(issueThreadInteractions.issueId, issueId),
    inArray(issueThreadInteractions.status, ["accepted", "answered", "rejected"]),
  ));
  const interaction = row?.interaction;
  if (!interaction || interaction.status !== record(payload).interactionStatus || row.delivered) return null;
  if (await hasSucceededQuestionSteer(db, interaction)) return null;
  const heading = queuedInteractionSummary(interaction);
  const body = queuedInteractionSteeringBody(interaction);
  const comment: IssueComment = {
    id: interaction.id, companyId, issueId, authorType: interaction.resolvedByUserId ? "user" : "agent",
    authorUserId: interaction.resolvedByUserId, authorAgentId: interaction.resolvedByAgentId,
    body, presentation: null, metadata: null,
    createdAt: interaction.resolvedAt ?? interaction.updatedAt, updatedAt: interaction.updatedAt,
  };
  const source: NonNullable<IssueQueuedCommentEntry["source"]> = {
    kind: "interaction", interactionId: interaction.id, interactionKind: interaction.kind,
    requiresFreshSession: wakeNeedsOwnTurn(record(payload)._paperclipWakeContext),
    summary: heading,
  };
  return { comment, source, toolActionOutcome: isToolActionConfirmation(interaction),
    discardableByUserId: discardableQueuedInteractionUserId(interaction) };
}

export function queuedInteractionEntry(
  response: QueuedInteractionResponse,
  actor: { actorType: "agent" | "user"; actorId: string },
): IssueQueuedCommentEntry | null {
  if (response.toolActionOutcome) return null;
  const canDiscard = actor.actorType === "user" && Boolean(response.discardableByUserId)
    && actor.actorId === response.discardableByUserId;
  return { comment: response.comment, source: response.source, position: 0, canEdit: false, canDiscard };
}

/** A saved answer is a live continuation, even though its card is no longer pending. */
export async function hasQueuedInteractionResponse(db: Db, companyId: string, issueId: string, agentId?: string | null) {
  if (!agentId) return false;
  const [row] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
    .innerJoin(issueThreadInteractions, and(
      eq(issueThreadInteractions.companyId, agentWakeupRequests.companyId),
      sql`${issueThreadInteractions.id}::text = ${agentWakeupRequests.payload}->>'interactionId'`,
      eq(issueThreadInteractions.issueId, issueId),
      inArray(issueThreadInteractions.status, ["accepted", "answered", "rejected"]),
    )).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
      inArray(agentWakeupRequests.status, ["deferred_issue_execution", "queued"]),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
      sql`NOT ${deliveredInteractionRunExists(companyId, issueId)}`,
    )).limit(1);
  return Boolean(row);
}

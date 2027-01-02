import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues, issueThreadInteractions, runIdentityContexts, type Db } from "@paperclipai/db";
import { confirmedNativePersonStopSql } from "./stopped-accepted-confirmation.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { AUTOMATIC_CONTINUATION_WAKE_REASONS } from "./continuation-cause.js";
import { deriveCommentId } from "../modules/run-dispatch/index.js";
import { currentConversationCommentCondition } from "./agent-conversations.js";
import { projectHumanInteractionResponse } from "./execution-continuation.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { firstTurnClaimedCommentIds } from "./native-runtime/first-turn-queued-input.js";
import { requestCheckboxConfirmationResultSchema, requestConfirmationResultSchema, type IssueComment, type IssueQueuedCommentEntry } from "@paperclipai/shared";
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

/** Why a waiting yes was called off: the person set the task to Done, which can be a slip, or to Cancelled, or began a new conversation. */
export const CLOSED_BY_PERSON = "Task closed by the person";
export const CANCELLED_BY_PERSON = "Task cancelled by the person";
export const NEW_CONVERSATION = "The person began a new conversation";
/** Why a yes's own start doesn't go: the Plan has changed, or the person who gave the yes has pressed Stop or written since. */
const OLDER_PLAN = "The Plan has a newer revision than the one that was approved; the new one needs a new approval";
// True as well when a turn had begun the work before a Stop.
const OLDER_PLAN_LINE = "Your yes was to an older version of the Plan. The new version needs a new yes.";
const OTHERS_RETRY_LINE = "Your yes didn't go along with another person's Retry. Write here what should still be done.";
const OVERTAKEN_LINE = "Your yes waits: someone has written or pressed Stop since. Write here if it should still be done.";
const STOPPED_BY_GIVER = "The person pressed Stop after this approval; it waits for that person's next step";
const WRITTEN_OVER = "The person wrote after this approval, and a turn has answered; it waits for that person's next step";

// Only a person's wake-bearing confirmation delegates work. Tool reviews
// already executed; questions, declines and passive decisions keep their receipts.
export const wakeBearingConfirmation = sql`(issue_thread_interactions.status = 'accepted'
  AND issue_thread_interactions.kind IN ('request_confirmation', 'request_checkbox_confirmation')
  AND issue_thread_interactions.continuation_policy IN ('wake_assignee', 'wake_assignee_on_accept')
  AND issue_thread_interactions.resolved_by_user_id IS NOT NULL
  AND issue_thread_interactions.resolved_by_agent_id IS NULL
  AND issue_thread_interactions.resolved_by_run_id IS NULL
  AND issue_thread_interactions.payload->'toolAction' IS NULL)`;

// A cancelled, consumed receipt is final, including one settled before the
// distinction between a list read and delivery. Recovery must not reissue it.
export function settledConfirmation(companyId: string, issueId: string) {
  return sql<boolean>`(${wakeBearingConfirmation} AND EXISTS (SELECT 1 FROM agent_wakeup_requests settled
    WHERE settled.company_id = ${companyId} AND settled.payload->>'issueId' = ${issueId}
      AND settled.payload->>'interactionId' = issue_thread_interactions.id::text
      AND settled.payload->>'interactionStatus' = 'accepted' AND settled.payload->>'mutation' = 'interaction'
      AND settled.status = 'cancelled' AND settled.error IN ('Interaction response consumed by the successful live run', ${CLOSED_BY_PERSON}, ${CANCELLED_BY_PERSON}, ${NEW_CONVERSATION})
      AND settled.finished_at >= issue_thread_interactions.resolved_at))`;
}

/** The person sent the card into this turn while it was at work (Steer). That cancels the card's start in the same save. CASE, so that a run's whole
 * result is only read for a recent card with such a start. */
const steeredInto = (run: SQL) => sql`(CASE WHEN issue_thread_interactions.resolved_at > now() - interval '7 days' AND coalesce(${run}.finished_at, now()) >= issue_thread_interactions.resolved_at
  AND EXISTS (SELECT 1 FROM agent_wakeup_requests steered WHERE steered.company_id = issue_thread_interactions.company_id AND steered.payload->>'issueId' = issue_thread_interactions.issue_id::text
    AND steered.payload->>'interactionId' = issue_thread_interactions.id::text AND steered.status = 'cancelled')
  THEN coalesce(${run}.result_json->'queuedSteeringAcknowledgements' ? issue_thread_interactions.id::text, false) ELSE false END)`;
// Never NULL: most runs name no card, and NOT of an unknown would drop them.
const namesCard = (run: SQL) => sql`(coalesce(${run}.context_snapshot->>'interactionId' = issue_thread_interactions.id::text, false)
  OR coalesce(${run}.context_snapshot->'interactionIds' ? issue_thread_interactions.id::text, false) OR ${steeredInto(run)})`;
/** A Retry. The queue gives the saved request another reason when it starts it, so the order in it counts as well. */
const isRetry = (wake: SQL) => sql`(${wake}.reason = 'task_retry' OR ${wake}.payload->'taskRetry' IS NOT NULL)`;
/** When the person who gave the yes last ordered it again by Retry. What came before that, a Stop or a stopped turn, no longer counts against it. */
const orderedAgain = (companyId: string, issueId: string) => sql`agent_wakeup_requests pressed
  JOIN heartbeat_runs again ON again.wakeup_request_id = pressed.id AND again.company_id = pressed.company_id
  WHERE pressed.company_id = ${companyId} AND pressed.payload->>'issueId' = ${issueId} AND ${isRetry(sql`pressed`)} AND pressed.requested_by_actor_type = 'user'
    AND pressed.requested_by_actor_id = issue_thread_interactions.resolved_by_user_id AND pressed.requested_at > issue_thread_interactions.resolved_at AND ${namesCard(sql`again`)}`;
const orderedAgainAt = (companyId: string, issueId: string) => sql`(SELECT max(again.created_at) FROM ${orderedAgain(companyId, issueId)})`;

/** A run has brought the card, a turn has used it up, or the person has called it off: by a Stop of a run that brought it, by Cancelled or by
 * `/new`, whose new conversation has nothing to do with what came before. Closing the task as Done is no such word. */
export function confirmationHadItsTurn(companyId: string, issueId: string, exceptRunId?: string) {
  return sql<boolean>`(${wakeBearingConfirmation} AND (${boundInteractionRunExists(companyId, issueId, undefined, exceptRunId, orderedAgainAt(companyId, issueId))}
    OR ${consumedInteractionResponseExists(companyId, issueId)} AND ${orderedAgainAt(companyId, issueId)} IS NULL
    OR EXISTS (SELECT 1 FROM agent_wakeup_requests settled WHERE settled.company_id = ${companyId} AND settled.payload->>'issueId' = ${issueId}
      AND settled.payload->>'interactionId' = issue_thread_interactions.id::text AND (settled.payload->'calledOffByPerson' = 'true'::jsonb
        OR settled.status = 'cancelled' AND settled.error IN ('Interaction response consumed by the successful live run', ${NEW_CONVERSATION})))
    OR EXISTS (SELECT 1 FROM heartbeat_runs stopped WHERE stopped.company_id = ${companyId} AND stopped.context_snapshot->>'issueId' = ${issueId}
      AND ${namesCard(sql`stopped`)} AND stopped.result_json->'personStop' IS NOT NULL
      AND stopped.created_at >= coalesce(${orderedAgainAt(companyId, issueId)}, stopped.created_at) ${exceptRunId ? sql`AND stopped.id <> ${exceptRunId}` : sql``})
    OR EXISTS (SELECT 1 FROM issues chat JOIN issue_comments boundary ON boundary.id = chat.conversation_boundary_comment_id AND boundary.company_id = chat.company_id
      WHERE chat.id = ${issueId} AND chat.company_id = ${companyId} AND boundary.created_at > issue_thread_interactions.resolved_at)))`;
}

const ownStart = (companyId: string, issueId: string) => sql`own_start.company_id = ${companyId} AND own_start.payload->>'issueId' = ${issueId}
  AND own_start.payload->>'mutation' = 'interaction' AND own_start.payload->>'interactionId' = issue_thread_interactions.id::text
  AND own_start.payload->>'interactionStatus' = 'accepted'`;
/** The start failed or was cancelled, whatever cancelled it, or it fell away by itself in the agent's line when the task was Done. Whether a turn
 * has had the yes, or a person has called it off, is asked before (`confirmationHadItsTurn`). */
const startFell = sql`(own_start.status IN ('failed', 'cancelled') OR own_turn.status IN ('failed', 'timed_out', 'interrupted', 'cancelled')
  OR own_start.status = 'skipped' AND (own_turn.error_code = 'issue_terminal_status' AND own_start.error LIKE '%terminal status (done)%'
    OR own_turn.error_code = 'confirmation_start_ended'))`;
/** A card's start fell, or the turn of its person's Retry. `heard`: with a turn after it that left no record of cards (an earlier version's, or another adapter's) and so has
 * heard of every one. Every other turn says on its context what it did about them (`confirmationTurns`). */
export function confirmationStartFell(companyId: string, issueId: string, heard: boolean) {
  return sql<boolean>`(${heard ? sql`` : sql`EXISTS (SELECT 1 FROM ${orderedAgain(companyId, issueId)} AND again.status IN ('failed', 'timed_out', 'interrupted', 'cancelled')) OR `}EXISTS (SELECT 1 FROM agent_wakeup_requests own_start LEFT JOIN heartbeat_runs own_turn
      ON own_turn.id = own_start.run_id AND own_turn.company_id = own_start.company_id
    WHERE ${ownStart(companyId, issueId)} AND ${startFell} AND ${heard ? sql`` : sql`NOT`} EXISTS (SELECT 1 FROM heartbeat_runs later
      WHERE later.company_id = ${companyId} AND later.context_snapshot->>'issueId' = ${issueId} AND later.status = 'succeeded'
        AND (later.agent_id = own_start.agent_id OR later.agent_id = (SELECT assignee_agent_id FROM issues WHERE id = ${issueId} AND company_id = ${companyId}))
        AND later.context_snapshot->'confirmationTurns'->'past' IS NULL AND later.context_snapshot->>'contextCompactionRequestId' IS NULL
        AND later.context_snapshot->>'goalControlRequestId' IS NULL AND later.context_snapshot->'resumeSessionGoalHeartbeat' IS DISTINCT FROM 'true'::jsonb
        AND later.started_at >= coalesce(own_start.finished_at, own_turn.finished_at, own_start.updated_at))))`;
}
/** The task's mode when the card was asked. */
export const confirmationAskedIn = sql<string | null>`(SELECT asking.context_snapshot->'paperclipIssue'->>'workMode' FROM heartbeat_runs asking
  WHERE asking.id = issue_thread_interactions.source_run_id AND asking.company_id = issue_thread_interactions.company_id)`;
/** Whom the card's own turn works for: the person in whose turn it was asked (run-identity.ts). That needn't be the one who accepted it. */
export const confirmationWorksFor = sql<string | null>`coalesce((SELECT asked.responsible_user_id FROM run_identity_contexts asked
  WHERE asked.id = issue_thread_interactions.source_identity_context_id AND asked.company_id = issue_thread_interactions.company_id AND asked.status = 'accepted'),
  issue_thread_interactions.resolved_by_user_id)`;

/** May a turn in this mode carry the card out? Ask mode may not do work that was ordered outside it. Planning takes the decisions that it
 * asked for itself, but an approved Plan, or work ordered before, belongs to the card's own turn. */
function modeCarries(mode: string, askedIn: string | null, card: Pick<InteractionRow, "payload">) {
  const target = record(record(card.payload).target);
  return mode === "ask" ? askedIn === "ask" : mode !== "planning" || askedIn !== "standard" && !(target.type === "issue_document" && target.key === "plan");
}

/** The yes was to a revision of the task's Plan that isn't the newest any more. The new one needs a new yes. */
export const confirmationOfOlderPlan = sql<boolean>`(issue_thread_interactions.payload#>>'{target,type}' = 'issue_document'
  AND issue_thread_interactions.payload#>>'{target,key}' = 'plan' AND EXISTS (SELECT 1 FROM issue_documents kept JOIN documents plan ON plan.id = kept.document_id AND plan.company_id = kept.company_id
    WHERE kept.company_id = issue_thread_interactions.company_id AND kept.issue_id = issue_thread_interactions.issue_id AND kept.key = 'plan'
      AND plan.latest_revision_id::text IS DISTINCT FROM issue_thread_interactions.payload#>>'{target,revisionId}'))`;
/** No other turn takes a yes along after this time. */
export const confirmationIsOld = sql<boolean>`(issue_thread_interactions.resolved_at < now() - interval '7 days')`;

const fromPerson = sql`said.author_user_id IS NOT NULL AND coalesce(said.author_type, 'user') = 'user' AND said.author_agent_id IS NULL
  AND said.derived_author_agent_id IS NULL AND said.created_by_run_id IS NULL AND said.deleted_at IS NULL`;
/** The press counts, not the end of the stopped turn: a yes can come in between. "Send now" ends a turn as well, but it's no Stop. */
const lastStopAt = (companyId: string, issueId: string) => sql`(SELECT max(coalesce((stopped.result_json#>>'{personStop,lastPressedAt}')::timestamptz,
    (stopped.result_json#>>'{personStop,requestedAt}')::timestamptz, (stopped.result_json#>>'{cancellation,recordedAt}')::timestamptz, stopped.finished_at))
  FROM heartbeat_runs stopped WHERE stopped.company_id = ${companyId} AND stopped.context_snapshot->>'issueId' = ${issueId}
    AND (stopped.result_json->'personStop' IS NOT NULL OR stopped.result_json->>'cancelledByActorType' IN ('user', 'board'))
    AND stopped.result_json#>>'{cancellation,source}' IS DISTINCT FROM 'queued_message')`;
/** The person who gave the yes pressed Stop on a turn of the task after it. As with an answer to a question, that holds it until this person's next
 * step (holdStoppedAnswers), and another person's Stop doesn't. */
export function confirmationStoppedByGiver(companyId: string, issueId: string) {
  const giver = sql`issue_thread_interactions.resolved_by_user_id`;
  return sql<boolean>`EXISTS (SELECT 1 FROM heartbeat_runs stopped WHERE stopped.company_id = ${companyId} AND stopped.context_snapshot->>'issueId' = ${issueId}
    AND stopped.result_json#>>'{cancellation,source}' IS DISTINCT FROM 'queued_message' AND greatest(
      (stopped.result_json#>>ARRAY['personStop', 'byUser', ${giver}])::timestamptz,
      CASE WHEN stopped.result_json#>>'{personStop,lastUserId}' = ${giver} THEN (stopped.result_json#>>'{personStop,lastPressedAt}')::timestamptz END,
      CASE WHEN stopped.result_json#>>'{personStop,userId}' = ${giver} THEN (stopped.result_json#>>'{personStop,requestedAt}')::timestamptz END,
      CASE WHEN stopped.result_json->>'cancelledByUserId' = ${giver} THEN coalesce((stopped.result_json#>>'{cancellation,recordedAt}')::timestamptz, stopped.finished_at) END
    ) > issue_thread_interactions.resolved_at)`;
}
/** The run was given the message: it opened with it, or the message went into its turn. */
const gotMessage = (run: SQL) => sql`(coalesce(${run}.context_snapshot->>'wakeCommentId' = said.id::text, false) OR coalesce(${run}.context_snapshot->'wakeCommentIds' ? said.id::text, false)
  OR coalesce(${run}.context_snapshot#>'{firstTurnQueuedInput,commentIds}' ? said.id::text, false) OR coalesce(${run}.result_json->'queuedSteeringAcknowledgements' ? said.id::text, false))`;
/** What the person who gave this yes wrote after it, and what only a turn that failed was given. The yes's own start takes it along: without it, that
 * turn would act on the yes without its person's last word. */
export async function laterWordsOwed(db: Pick<Db, "select">, input: { companyId: string; issueId: string; interactionId: string }): Promise<string[]> {
  const { companyId, issueId, interactionId } = input;
  const rows = await db.select({ id: sql<string>`said.id::text` }).from(issueThreadInteractions).innerJoin(sql`issue_comments said`, sql`said.company_id = ${companyId} AND said.issue_id = ${issueId}
    AND ${fromPerson} AND said.author_user_id = issue_thread_interactions.resolved_by_user_id AND said.created_at > issue_thread_interactions.resolved_at`).where(and(
    eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId), sql`issue_thread_interactions.id::text = ${interactionId}`, wakeBearingConfirmation,
    sql`EXISTS (SELECT 1 FROM heartbeat_runs fell WHERE fell.company_id = ${companyId} AND fell.context_snapshot->>'issueId' = ${issueId} AND fell.status IN ('failed', 'timed_out', 'interrupted') AND ${gotMessage(sql`fell`)})`,
    sql`NOT EXISTS (SELECT 1 FROM heartbeat_runs taken WHERE taken.company_id = ${companyId} AND taken.context_snapshot->>'issueId' = ${issueId} AND taken.status IN ('queued', 'running', 'scheduled_retry', 'succeeded') AND ${gotMessage(sql`taken`)})`,
  )).orderBy(sql`said.created_at`);
  return rows.map(row => row.id);
}
/** The person who gave the yes has written since. `waits`: that message still waits for its turn, which takes the yes along. `heard`: a turn that got
 * the message, but not the yes, has ended well. So it can have changed or replaced the work already, and the yes may not come after it by itself. */
export function confirmationWrittenOver(companyId: string, issueId: string, how: "waits" | "heard") {
  return sql<boolean>`EXISTS (SELECT 1 FROM issue_comments said WHERE said.company_id = ${companyId} AND said.issue_id = ${issueId} AND ${fromPerson}
    AND said.author_user_id = issue_thread_interactions.resolved_by_user_id AND said.created_at > issue_thread_interactions.resolved_at AND ${how === "waits"
      ? sql`EXISTS (SELECT 1 FROM agent_wakeup_requests waiting WHERE waiting.company_id = ${companyId} AND waiting.status = 'deferred_issue_execution' AND waiting.run_id IS NULL
          AND waiting.payload->>'issueId' = ${issueId} AND waiting.payload->'preDispatchInputOnly' IS DISTINCT FROM 'true'::jsonb
          AND (waiting.payload->>'commentId' = said.id::text OR coalesce(waiting.payload->'wakeCommentIds' ? said.id::text, false)
            OR coalesce(waiting.payload#>'{_paperclipWakeContext,wakeCommentIds}' ? said.id::text, false)))`
      : sql`EXISTS (SELECT 1 FROM heartbeat_runs hearing WHERE hearing.company_id = ${companyId} AND hearing.context_snapshot->>'issueId' = ${issueId} AND hearing.status = 'succeeded'
          AND hearing.finished_at > said.created_at AND ${gotMessage(sql`hearing`)} AND NOT ${namesCard(sql`hearing`)})`})`;
}

/** When a person last wrote on the task, stopped a turn of it or closed it. What the giver of the yes wrote into a turn that had this yes doesn't
 * count: that turn went on with both, and the one that repeats it is told that the message has the last word. */
const lastWordAt = (companyId: string, issueId: string) => sql`greatest(
  (SELECT max(said.created_at) FROM issue_comments said WHERE said.company_id = ${companyId} AND said.issue_id = ${issueId} AND ${fromPerson}
    AND said.created_at > issue_thread_interactions.resolved_at AND NOT (said.author_user_id = issue_thread_interactions.resolved_by_user_id AND EXISTS (SELECT 1 FROM heartbeat_runs heard WHERE heard.company_id = ${companyId}
      AND heard.context_snapshot->>'issueId' = ${issueId} AND heard.created_at >= issue_thread_interactions.resolved_at AND ${namesCard(sql`heard`)} AND ${gotMessage(sql`heard`)}))),
  ${lastStopAt(companyId, issueId)},
  (SELECT max((closed.payload->>'closedByPersonAt')::timestamptz) FROM agent_wakeup_requests closed
    WHERE closed.company_id = ${companyId} AND closed.payload->>'issueId' = ${issueId} AND closed.payload->>'closedByPersonAt' IS NOT NULL))`;
/** Since the last turn that had this yes, or since the yes if none had it, a person has said something. Then the server doesn't start it by
 * itself again: that person's words may be against it, and a yes that is left alone can be given again. */
export function confirmationOvertaken(companyId: string, issueId: string, runId?: string) {
  return sql<boolean>`coalesce(${lastWordAt(companyId, issueId)} > greatest(issue_thread_interactions.resolved_at, (SELECT max(had.created_at) FROM heartbeat_runs had
    WHERE had.company_id = ${companyId} AND had.context_snapshot->>'issueId' = ${issueId} AND ${namesCard(sql`had`)} ${runId ? sql`AND had.id <> ${runId}` : sql``})), false)`;
}
/** What an opening run is told about each accepted confirmation of its task. A card in none of the lists is given as any other decision. */
export type ConfirmationTurns = {
  /** This run was started for it, or an earlier attempt of this run had it. */
  own: string[];
  /** This run takes it along: the person who gave it has written since, or the server repeats its start, which fell. */
  bring: string[];
  /** Its own start still waits. */
  later: string[];
  /** Its own start fell, and this run may not carry it out. It stays until the person who gave it writes. */
  held: string[];
  /** It has had its turn, a person has called it off, its Plan has a newer revision, or it's too old. */
  past: string[];
  /** The messages that people wrote after a yes this run carries out. They have the last word. */
  after: string[];
  /** This run was given it, but it doesn't count any more, so the run goes on without it. An earlier turn of the same conversation can have begun the work. */
  ended?: string[];
};

/**
 * Each run records its answer on its context, and a card it takes along on `interactionIds`. A yes that isn't this run's own comes along
 * - with the next step of the person who gave it, a message written after it or a Retry, whether its own start fell or still waits: a message can
 *   change or end the work, and has to be read together with the yes, before any turn of the yes's own;
 * - with the server's own repeat of the start that fell, while nobody has said anything since.
 * Nothing else sets it off: no other person's message, no agent's, and no other automatic turn. After seven days nothing takes it along. `personId`
 * is whom the run works for (null: it carries out none).
 */
export async function confirmationTurns(db: Db, input: { companyId: string; issueId: string; runId: string; personId: string | null;
  mode: string; commentIds?: readonly string[]; repeatsRunId?: string | null; startedFor?: string | null; ownIds: readonly string[] }): Promise<ConfirmationTurns> {
  const { companyId, issueId, runId, personId } = input;
  const turns: ConfirmationTurns = { own: [], bring: [], later: [], held: [], past: [], after: [] };
  const turnIs = (statuses: SQL) => sql<boolean>`EXISTS (SELECT 1 FROM heartbeat_runs own_turn WHERE own_turn.company_id = ${companyId} AND own_turn.status IN ${statuses}
    AND own_turn.context_snapshot->>'issueId' = ${issueId} AND own_turn.id <> ${runId} AND ${namesCard(sql`own_turn`)})`;
  const live = sql<boolean>`(EXISTS (SELECT 1 FROM agent_wakeup_requests own_start
      WHERE ${ownStart(companyId, issueId)} AND own_start.status IN ('deferred_issue_execution', 'queued') AND own_start.run_id IS NULL
        AND own_start.agent_id = (SELECT assignee_agent_id FROM issues WHERE id = ${issueId} AND company_id = ${companyId}))
    OR ${turnIs(sql`('queued', 'running', 'scheduled_retry')`)})`;
  const word = personId && input.commentIds?.length ? sql<boolean>`EXISTS (SELECT 1 FROM issue_comments said
    WHERE said.company_id = ${companyId} AND said.issue_id = ${issueId} AND said.id IN ${input.commentIds} AND said.author_user_id = ${personId} AND ${fromPerson}
      AND said.created_at > issue_thread_interactions.resolved_at)` : sql<boolean>`false`;
  const retry = await retryOf(db, companyId, issueId, runId);
  const repeatsRunId = input.repeatsRunId ?? (retry?.byServer ? retry.sourceRunId : null);
  // A failed turn's own repeat can fail before it has its cards. So look at the turns before it, too. The server's sweeps name the turn that they
  // continue in different fields.
  const repeated = personId && repeatsRunId ? sql<boolean>`EXISTS (WITH RECURSIVE tried AS (
      SELECT run.id, run.retry_of_run_id, run.context_snapshot, run.finished_at, run.result_json, 1 AS n FROM heartbeat_runs run WHERE run.id::text = ${repeatsRunId} AND run.company_id = ${companyId}
      UNION ALL SELECT run.id, run.retry_of_run_id, run.context_snapshot, run.finished_at, run.result_json, tried.n + 1 FROM heartbeat_runs run JOIN tried ON run.company_id = ${companyId} AND tried.n < 8
        AND run.id::text = coalesce(tried.retry_of_run_id::text, tried.context_snapshot->>'retryOfRunId', tried.context_snapshot#>>'{nativeStatusRetry,sourceRunId}',
          CASE WHEN tried.context_snapshot->>'wakeReason' IN ${[...AUTOMATIC_CONTINUATION_WAKE_REASONS]} THEN tried.context_snapshot->>'previousRunId' END))
    SELECT 1 FROM tried WHERE ${namesCard(sql`tried`)}) AND NOT ${confirmationOvertaken(companyId, issueId, runId)}` : sql<boolean>`false`;
  const cards = await db.select({ card: issueThreadInteractions, live, running: turnIs(sql`('running')`), word, repeated, overtaken: retry?.byServer ? confirmationOvertaken(companyId, issueId, runId) : sql<boolean>`false`, past: confirmationHadItsTurn(companyId, issueId),
    gone: sql<boolean>`(${confirmationOfOlderPlan} OR ${confirmationIsOld} AND NOT ${live})`, old: confirmationIsOld, older: confirmationOfOlderPlan,
    fell: confirmationStartFell(companyId, issueId, false), heard: confirmationStartFell(companyId, issueId, true), askedIn: confirmationAskedIn, worksFor: confirmationWorksFor,
  }).from(issueThreadInteractions).where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
    wakeBearingConfirmation)).orderBy(issueThreadInteractions.resolvedAt, issueThreadInteractions.id);
  const carried: Date[] = [];
  for (const { card, ...row } of cards) {
    const retried = !!retry?.presses.some(press => press.by === card.resolvedByUserId && !!card.resolvedAt && press.at > card.resolvedAt);
    const othersRetry = !!retry && !retry.byServer && !retried;
    const take = (list: "own" | "bring") => { turns[list].push(card.id); if (card.resolvedAt) carried.push(card.resolvedAt); };
    // A repeat or a Retry copies the card from the turn it repeats. Time has passed since, so it's asked again; only the yes's own start may be older.
    if (input.ownIds.includes(card.id) && (row.older || othersRetry || row.old && card.id !== input.startedFor)) {
      turns.past.push(card.id);
      (turns.ended ??= []).push(card.id);
      if (row.older || othersRetry) await tellConfirmationEnded(db, { companyId, issueId, interactionId: card.id, line: row.older ? OLDER_PLAN_LINE : OTHERS_RETRY_LINE });
    } else if (input.ownIds.includes(card.id) && retry?.byServer && row.overtaken && !retried && !row.word) {
      // The server's own Retry is a repeat like the others: it has the yes only while nobody has said anything since.
      turns.held.push(card.id);
      await tellConfirmationEnded(db, { companyId, issueId, interactionId: card.id, line: OVERTAKEN_LINE });
    } else if (input.ownIds.includes(card.id)) take("own");
    else if (row.past || row.gone || row.heard && !row.fell) turns.past.push(card.id);
    else if (!row.live && !row.fell) continue;
    else if (!row.old && ((row.word || retried) && card.resolvedByUserId === personId && !row.running
      || !row.live && row.repeated && [card.resolvedByUserId, row.worksFor].includes(personId))
      && confirmationIsReadable(card) && modeCarries(input.mode, row.askedIn, card)) take("bring");
    else turns[row.live ? "later" : "held"].push(card.id);
  }
  if (carried.length) turns.after = (await db.select({ id: sql<string>`said.id::text` }).from(sql`issue_comments said`).where(sql`said.company_id = ${companyId}
    AND said.issue_id = ${issueId} AND ${fromPerson} AND said.created_at > ${new Date(Math.min(...carried.map(Number))).toISOString()}::timestamptz`)
    .orderBy(sql`said.created_at DESC`).limit(12)).map(row => row.id).reverse();
  return turns;
}

/** The Retry that this run answers, if so. After a restart, a provider's limit or a raised budget the server orders it by itself, in a person's
 * name: that's a repeat, no press. A person's press can join a Retry that waits already. */
async function retryOf(db: Db, companyId: string, issueId: string, runId: string) {
  const [started] = await db.select({ id: agentWakeupRequests.id, key: agentWakeupRequests.idempotencyKey }).from(heartbeatRuns)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId), eq(agentWakeupRequests.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), isRetry(sql`agent_wakeup_requests`), eq(agentWakeupRequests.requestedByActorType, "user")));
  if (!started) return null;
  // The queue starts a Retry by a second request that names the first one. Only the first says who ordered it, and for which turn.
  const orderedBy = started.key?.match(/^task-retry-dispatch:([0-9a-f-]{36})$/)?.[1] ?? started.id;
  const retry = agentWakeupRequests, intent = (field: string) => sql<string | null>`${retry.payload}#>>ARRAY['taskRetry', ${field}]`;
  const orders = await db.select({ id: retry.id, by: retry.requestedByActorId, at: retry.requestedAt, sourceRunId: intent("sourceRunId"),
    byServer: sql<boolean>`(coalesce(${intent("initiatedBy")}, '') IN ('restart_recovery', 'provider_limit_reset')
      OR EXISTS (SELECT 1 FROM budget_resume_claims budget WHERE budget.company_id = ${companyId} AND budget.run_id::text = ${intent("sourceRunId")}
        AND ${retry.idempotencyKey} = 'task-retry:budget-resume:' || budget.run_id::text))`,
  }).from(retry).where(and(eq(retry.companyId, companyId), isRetry(sql`agent_wakeup_requests`), eq(retry.requestedByActorType, "user"), sql`${retry.payload}->>'issueId' = ${issueId}`,
    sql`(${retry.id} = ${orderedBy} OR ${retry.status} = 'coalesced' AND ${intent("canonicalIntentId")} = ${orderedBy})`));
  const first = orders.find(order => order.id === orderedBy);
  return { byServer: !!first?.byServer, sourceRunId: first?.sourceRunId ?? null, presses: orders.filter(order => !order.byServer) };
}

/** The turn that this one repeats by itself, if so. Another turn can name one before it, too, but it doesn't continue that one's order. */
export function repeatedRunId(context: Record<string, unknown>) {
  const named = [context.retryOfRunId, record(context.nativeStatusRetry).sourceRunId,
    (AUTOMATIC_CONTINUATION_WAKE_REASONS as readonly unknown[]).includes(context.wakeReason) ? context.previousRunId : null];
  return named.find((id): id is string => typeof id === "string" && id.length > 0) ?? null;
}

/** The list of cards drops a result that it can't read, and then the card can't be handed over to a turn either. */
export function confirmationIsReadable(card: Pick<InteractionRow, "kind" | "result">) {
  const result = (card.kind === "request_confirmation" ? requestConfirmationResultSchema : requestCheckboxConfirmationResultSchema).safeParse(card.result);
  return result.success && result.data.outcome === "accepted";
}

/** Why the yes's own start may not go any more, if so, and what the task tells the person. Asked of its waiting request (without a run) and at each
 * of its starts, also a repeated one, but not for one that a person orders by Retry. */
export async function confirmationStartEnded(db: Pick<Db, "select">, run: { id?: string; companyId: string }, context: Record<string, unknown>) {
  const { issueId, interactionId } = context;
  if (typeof issueId !== "string" || typeof interactionId !== "string" || context.interactionStatus !== "accepted"
    || !["issue.interaction.accept", "issue.interaction_continuation_recovery"].includes(String(context.source))) return null;
  const [card] = await db.select({ older: confirmationOfOlderPlan, past: confirmationHadItsTurn(run.companyId, issueId, run.id),
    stopped: confirmationStoppedByGiver(run.companyId, issueId), heard: confirmationWrittenOver(run.companyId, issueId, "heard"), waits: confirmationWrittenOver(run.companyId, issueId, "waits") }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, run.companyId), eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.id, interactionId), wakeBearingConfirmation));
  return card?.older ? { reason: OLDER_PLAN,
      line: OLDER_PLAN_LINE }
    : card?.past ? { reason: "Cancelled because the approved work has had its turn, or a person has called it off", line: null }
    : card?.waits ? { reason: "Cancelled because the person wrote after this approval; that message's turn takes it along", line: null }
    : card?.stopped ? { reason: STOPPED_BY_GIVER,
      line: "Your yes waits: you pressed Stop after it. Write here if it should go on." }
    : card?.heard ? { reason: WRITTEN_OVER,
      line: "Your yes waits: you have written something since. Write here if it should still be done." } : null;
}

/** One line on the task for a yes whose own start ended without a turn, so that it doesn't vanish without a word. */
export async function tellConfirmationEnded(tx: Db, input: { companyId: string; issueId: string; interactionId: string; line: string }) {
  const clientRequestId = `confirmation-ended:${input.interactionId}`;
  const [told] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), eq(issueComments.authorType, "system"), eq(issueComments.clientRequestId, clientRequestId))).limit(1);
  if (told) return;
  const { issueService } = await import("./issues.js");
  await issueService(tx).addComment(input.issueId, input.line, {}, { authorType: "system", clientRequestId }, tx);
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
      SELECT id, company_id, agent_id, started_at, finished_at, result_json, runtime_mode, status FROM heartbeat_runs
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
      AND response_read.payload->>'interactionId' = issue_thread_interactions.id::text
      AND response_read.payload->>'status' = issue_thread_interactions.status
      AND (response_read.payload->>'resolvedAt')::timestamptz = issue_thread_interactions.resolved_at
      AND (response_read.payload->>'resultSha256' = ${resultRevisionSql(sql`issue_thread_interactions.result`)}
        OR response_read.payload->'result' = COALESCE(issue_thread_interactions.result, 'null'::jsonb))
      AND consuming_run.agent_id = consumed_task.assignee_agent_id
      AND (issue_thread_interactions.kind = 'connection_intent' OR consuming_run.id IS DISTINCT FROM issue_thread_interactions.source_run_id)
      AND NOT ${toldToLeaveAnswer(companyId, sql`consuming_run.id`, sql`issue_thread_interactions.resolved_at`)}
      -- A list includes every resolved card. A reply can settle another turn's confirmation only at Stop. Not when a turn just finishes
      -- the task: nothing shows whether it did that work too. The card's own turn reads first and says so.
      AND (NOT ${wakeBearingConfirmation} OR ${confirmedNativePersonStopSql({ companyId: sql`consuming_run.company_id`, runId: sql`consuming_run.id`,
          status: sql`consuming_run.status`, runtimeMode: sql`consuming_run.runtime_mode`, resultJson: sql`consuming_run.result_json` })})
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
    consumed: sql<boolean>`${consumedInteractionResponseExists(companyId, issueId, runId, agentId)}
      OR (${wakeBearingConfirmation} AND ${boundInteractionRunExists(companyId, issueId, runId)})`,
  }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
    eq(issueThreadInteractions.id, id), eq(issueThreadInteractions.status, String(record(input.payload).interactionStatus)),
  )).limit(1);
  if (input.parkedSource) return !!row && hasSucceededQuestionSteer(db, row.interaction, input);
  if (!row || row.consumed) return Boolean(row);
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
  return sql<boolean>`(${consumedInteractionResponseExists(companyId, issueId)}
    OR ${settledConfirmation(companyId, issueId)} OR ${boundInteractionRunExists(companyId, issueId)})`;
}

function boundInteractionRunExists(companyId: string, issueId: string, runId?: string, exceptRunId?: string, since?: SQL) {
  return sql<boolean>`EXISTS (SELECT 1 FROM heartbeat_runs delivered_run
    WHERE delivered_run.company_id = ${companyId}
      AND delivered_run.context_snapshot->>'issueId' = ${issueId}
      ${runId ? sql`AND delivered_run.id = ${runId}` : sql``} ${exceptRunId ? sql`AND delivered_run.id <> ${exceptRunId}` : sql``}
      ${since ? sql`AND delivered_run.created_at >= coalesce(${since}, delivered_run.created_at)` : sql``}
      AND delivered_run.started_at IS NOT NULL
      AND delivered_run.status IN ('running', 'succeeded')
      AND ((delivered_run.context_snapshot->>'interactionId' = issue_thread_interactions.id::text
        AND delivered_run.context_snapshot->>'interactionStatus' = issue_thread_interactions.status)
        OR (${wakeBearingConfirmation} AND ${steeredInto(sql`delivered_run`)})
        -- Most runs name no interactionIds. NULL wouldn't end this AND, and Postgres would unpack every run's whole profile.
        OR (${wakeBearingConfirmation} AND coalesce(delivered_run.context_snapshot->'interactionIds' ? issue_thread_interactions.id::text, false)
          AND delivered_run.runner_profile_json#>'{nativeExecutionInput,interactionResponses}' @>
            jsonb_build_array(jsonb_build_object('interactionId', issue_thread_interactions.id::text,
              'response', jsonb_build_object('status', 'accepted'))))))`;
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
    requiresFreshSession: record(record(payload)._paperclipWakeContext).forceFreshSession === true,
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

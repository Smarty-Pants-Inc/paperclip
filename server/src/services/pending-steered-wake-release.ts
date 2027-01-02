import { companies, heartbeatRuns, type Db } from "@paperclipai/db";
import { and, eq, gte, sql } from "drizzle-orm";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";

// Neither the worker nor admission reads old results to find a note. They look only at turns that ended
// lately, by the index on (company, finish), and open the results of those few: a chat's, and those of a
// task with a message that has files.
const pending = sql`${heartbeatRuns.resultJson} ? 'steeredWakeReleasePending'`;
const chat = sql`${heartbeatRuns.contextSnapshot}->>'issueId'`;
const inChat = sql`${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' is not null`;
const joined = sql`${heartbeatRuns.resultJson} ? 'queuedSteeringAcknowledgements'`;
/** On a task a text that joined counts as read. A message with files is still owed until its files were copied
 * (steered-wake-release.ts, owedForItsFiles), whether it joined the turn at work or went in as the turn began. */
const tookFilesOnTask = sql`(${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' is null
  and exists (select 1 from issue_attachments file where file.company_id = ${heartbeatRuns.companyId}
    and file.issue_id = coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId}) and file.issue_comment_id is not null
    and (${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements' ? file.issue_comment_id::text
      or (${heartbeatRuns.contextSnapshot}#>>'{firstTurnQueuedInput,runId}' = ${heartbeatRuns.id}::text
        and ${heartbeatRuns.contextSnapshot}#>'{firstTurnQueuedInput,commentIds}' ? file.issue_comment_id::text))))`;
const ended = sql`${heartbeatRuns.finishedAt} is not null and ${heartbeatRuns.status} in ('succeeded','failed','cancelled','interrupted','timed_out')`;

type Turn = { companyId: string; runId: string };
/** The turn began with more than the one message that opened it: with what a card's answer carried into it, or with several at once and a card of its
 * own about them. Nobody else owns those, so its end has to settle them, also when nothing joined it since. A run that was stopped, paused or refused
 * before its turn began has heard nothing: its request still has them all. The recovery of a broken turn, and a Retry, name their messages as carried, too,
 * without a card: those have their own owner. */
export const beganWithMoreSql = sql`((${heartbeatRuns.contextSnapshot}->>'interactionId' is not null and ${heartbeatRuns.contextSnapshot}->'carriedQuestionCommentIds'->0 is not null
    or (${heartbeatRuns.contextSnapshot}->'wakeCommentIds'->1 is not null and exists (select 1 from issue_thread_interactions own_card
      where own_card.company_id = ${heartbeatRuns.companyId} and own_card.source_run_id = ${heartbeatRuns.id}
        and own_card.kind in ('ask_user_questions', 'request_confirmation', 'request_checkbox_confirmation'))))
  and exists (select 1 from heartbeat_run_events began where began.company_id = ${heartbeatRuns.companyId} and began.run_id = ${heartbeatRuns.id}
    and began.event_type in ('turn.accepted', 'turn.started')))`;
/** What the answer to a card carried into this turn. */
export const carriedByAnswer = (context: Record<string, unknown> | null | undefined) => context?.interactionId ? context.carriedQuestionCommentIds : null;
/** Whether that can be at all, from the context alone. */
export const beganWithMore = (context: Record<string, unknown> | null | undefined) =>
  [[carriedByAnswer(context), 0], [context?.wakeCommentIds, 1]].some(([ids, more]) => Array.isArray(ids) && ids.length > Number(more));
function needsNote(input: Turn & { lateStart?: boolean }) {
  return and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId), ended,
    sql`not coalesce(${pending}, false)`,
    input.lateStart
      ? sql`${chat} is not null and ${inChat} and ${beganWithMoreSql} and ${heartbeatRuns.resultJson}#>>'{personStop,requestedAt}' is null`
      : sql`${chat} is not null and ((${inChat} and (${joined} or ${beganWithMoreSql})) or ${tookFilesOnTask})`);
}

/** Whether the turn may owe a hand-back at its end: asked of the row just written, so that most ends make no query. */
export const mayOweSteeredRelease = (run: { resultJson?: unknown; contextSnapshot?: unknown }) =>
  Boolean((run.resultJson as Record<string, unknown> | null)?.queuedSteeringAcknowledgements
    || (run.contextSnapshot as Record<string, unknown> | null)?.firstTurnQueuedInput);

/** Commit with the terminal status. A cancelled wake is invisible to deferred receipt recovery,
 * even when it is the only message. */
export async function noteSteeredWakeRelease(tx: Pick<Db, "update">, input: Turn & { joined?: boolean; lateStart?: boolean }) {
  const written = await tx.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"steeredWakeReleasePending":true}'::jsonb`,
  }).where(needsNote(input)).returning({ id: heartbeatRuns.id });
  // A turn that two messages opened and that asked nothing owes nothing. Don't wake a pass for it, which would run beside a Stop of that turn.
  if (written.length || input.joined) await notifyDeferredExecutionWork(tx, { companyId: input.companyId, steeredRunId: input.runId });
}

/** An older server may have ended the turn without leaving a note. */
export async function ensureSteeredWakeRelease(db: Db, input: Turn) {
  const [missing] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(needsNote(input));
  if (missing) await db.transaction(tx => noteSteeredWakeRelease(tx, input));
}

/** Called under the issue lock, both for new input and for promotion. A broken release must not
 * close a chat or a task forever. Allow five minutes beyond the ten-minute save guard, measured from the
 * original finish, never from the last attempt. Expiry lets work pass; it does NOT erase the debt.
 * `settledRunId`: the caller has just handed this turn's messages back. A second pass may have written its note again since, but owes nothing more. */
export async function steeredReleaseHoldsChat(tx: Pick<Db, "select">, companyId: string, issueId: string, settledRunId?: string) {
  const [row] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(pending, ended, sql`${heartbeatRuns.id} in (
    select lately.id from (select r.id from heartbeat_runs r where r.company_id = ${companyId}::uuid and r.finished_at is not null
      and r.finished_at > now() - interval '15 minutes' and coalesce(r.native_issue_id, r.issue_id) = ${issueId}::uuid
      ${settledRunId ? sql`and r.id <> ${settledRunId}::uuid` : sql``} offset 0) lately)`)).limit(1);
  return Boolean(row);
}

/** A request hint concerns only its own chat. A full pass also finds turns with no deferred wake.
 * A pass looks back one hour, the one at a server's start six: a note that old is no longer worth a surprise. */
export function pendingSteeredWakeReleases(db: Db, scope?: { companyId?: string; requestId?: string; steeredRunId?: string }, cutoff?: Date | null) {
  return db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId }).from(heartbeatRuns)
    .innerJoin(companies, and(eq(companies.id, heartbeatRuns.companyId), eq(companies.status, "active")))
    .where(and(scope?.steeredRunId ? pending : undefined, ended,
      scope?.companyId ? eq(heartbeatRuns.companyId, scope.companyId) : undefined,
      scope?.steeredRunId ? eq(heartbeatRuns.id, scope.steeredRunId) : sql`${heartbeatRuns.id} in (
        select lately.id from (select r.id, r.result_json from companies c
          join heartbeat_runs r on r.company_id = c.id and r.finished_at is not null
            and r.finished_at > now() - ${scope?.companyId ? "1 hour" : "6 hours"}::interval
          join issues chat on chat.id = coalesce(r.native_issue_id, r.issue_id) and (chat.conversation_agent_id is not null
            or exists (select 1 from issue_attachments file where file.company_id = c.id and file.issue_id = chat.id and file.issue_comment_id is not null))
          where ${scope?.companyId ? sql`c.id = ${scope.companyId}::uuid` : sql`true`}
            ${scope?.requestId ? sql`and chat.id::text = (select w.payload->>'issueId' from agent_wakeup_requests w
              where w.id = ${scope.requestId}::uuid and w.company_id = c.id)` : sql``} offset 0) lately
        where lately.result_json ? 'steeredWakeReleasePending')`,
      cutoff ? gte(heartbeatRuns.createdAt, cutoff) : undefined));
}

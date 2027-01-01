import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, asc, eq, inArray, isNull, or, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { personMessageWakeRequestSql } from "./person-own-wake.js";
import { stopPress } from "./person-stop-clock.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { TASK_HISTORY_READ_EVENT } from "./queued-comment-delivery.js";

/** Seam 0233/0260: a turn-only Stop's outcome. Each press holds a claim in `pending` until it settles. A mark with no
 * `pending` is a confirmed Stop (or a bare mark written before claims existed): the person's move. An empty `pending`
 * is a mark kept only for returned input, not a Stop. */
export function personStopOutcome(result: unknown): "confirmed" | "pending" | null {
  const stop = (result as { personStop?: { pending?: unknown } } | null)?.personStop;
  if (!stop || typeof stop !== "object") return null;
  if (stop.pending === undefined) return "confirmed";
  return Array.isArray(stop.pending) && stop.pending.length ? "pending" : null;
}

/** Fork: whether a person's own confirmed Stop ended this turn, whatever word the run ended with: one whose computer is lost after the Stop
 * ends as failed. A computer that is already gone confirms no interrupt, so only a press that found no turn is left out, as the server's own
 * rule has it (`holdsStop` in native-person-stop-delivery.ts). Nor the Stop of a Pause, nor a press that came after the answer. */
export function personStopHolds(result: unknown): boolean {
  if (personStopOutcome(result) !== "confirmed") return false;
  const marks = result as Record<string, unknown> & { personStop: { afterResult?: unknown; interrupt?: { state?: unknown } } };
  if (marks.pauseTurnStop || marks.treeHoldTurnStop || marks.pauseStop) return false;
  const { afterResult, interrupt } = marks.personStop;
  return afterResult !== true && interrupt?.state !== "no_turn";
}

/** Fork: a turn that a person stopped can still end its run as failed, as when its computer is lost before the files are saved. */
const failedAfterTurn = ["failed", "timed_out", "interrupted"];

/** The task waits for the person whose Stop ended this run's turn, whether the run then ended well or failed. A cancelled run has evidence of its own. */
export function runWaitsForItsStopper(run: { status: string; resultJson?: unknown }): boolean {
  return run.status === "succeeded" ? personStopOutcome(run.resultJson) === "confirmed"
    : failedAfterTurn.includes(run.status) && personStopHolds(run.resultJson);
}

/** Fork: after the Stop that ended this failed run's turn a person has asked for something, and it still waits. Such a run releases nothing by
 * itself, so then recovery goes on with the task and takes that along. What had waited before the press stays, a yes that they stopped, too: it
 * comes with the next message. Not in the task's first turn: no conversation is saved yet, so a start would look for the lost computer and fall,
 * and their Retry after it. Retry of the stopped turn itself begins anew. */
export async function askedSinceStop(db: Pick<Db, "select">, input: { companyId: string; issueId: string; run: { status: string; resultJson?: unknown } }): Promise<boolean> {
  const press = stopPress(input.run.resultJson as Record<string, unknown> | null);
  if (!press || !Number.isFinite(Date.parse(press)) || !failedAfterTurn.includes(input.run.status) || !personStopHolds(input.run.resultJson)) return false;
  const after = (at: SQLWrapper) => sql<boolean>`${at} > ${press}::timestamptz`;
  const waiting = await db.select({ payload: agentWakeupRequests.payload, later: after(agentWakeupRequests.requestedAt) }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`, personMessageWakeRequestSql,
    sql`exists (select 1 from ${heartbeatRuns} earlier where earlier.company_id = ${input.companyId} and earlier.status = 'succeeded'
      and earlier.agent_id = ${agentWakeupRequests.agentId} and coalesce(earlier.native_issue_id, earlier.issue_id)::text = ${input.issueId})`));
  if (waiting.some(wake => wake.later)) return true;
  // A later message can have joined one that waited already.
  const ids = waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).filter(isUuidLike);
  return ids.length > 0 && (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    inArray(issueComments.id, ids), eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt), after(issueComments.createdAt))).limit(1)).length > 0;
}

/** A press on this run is still being settled: it is neither the person's move nor work for recovery yet. */
export function runStopIsSettling(run: { status: string; resultJson?: unknown }): boolean {
  return (run.status === "succeeded" || failedAfterTurn.includes(run.status)) && personStopOutcome(run.resultJson) === "pending";
}

/** What `personStopHolds` reads, for a reader that doesn't take the whole result. */
export const PERSON_STOP_KEYS = ["personStop", "pauseTurnStop", "treeHoldTurnStop", "pauseStop"] as const;

/** Seam 0260 for a decision made once, at run end. A confirmed Stop holds it for good. While a press is still settling,
 * the decision is recorded as owed on the mark and held; the Stop route decides it again if that press found no turn. */
export async function personStopHoldsRunEndRecovery(db: Db, run: { id: string; companyId: string }) {
  const mine = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId));
  const [owed] = await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,deferred}', 'true'::jsonb)` })
    .where(and(mine, sql`jsonb_array_length(coalesce(${heartbeatRuns.resultJson}#>'{personStop,pending}', '[]'::jsonb)) > 0`)).returning({ id: heartbeatRuns.id });
  if (owed) return true;
  const [ended] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(mine).limit(1);
  return personStopOutcome(ended?.resultJson) === "confirmed";
}

/** A failure may have read the run before Stop committed. Merge at UPDATE time;
 * the durable return receipt and startup fence belong to Stop, not that snapshot.
 * The receipts of what the run took in and answered stay as well: they are the only record that a message which joined
 * its turn, and so left the queue, is still owed (steered-wake-release.ts). Without them such a message is lost. */
export function preservePersonStopResultSql(incoming: SQL) {
  return sql`(coalesce(${incoming}, '{}'::jsonb) || (
    select coalesce(jsonb_object_agg(stop_field.key, stop_field.value), '{}'::jsonb)
    from jsonb_each(coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)) as stop_field(key, value)
    where stop_field.key in ('personStop', 'startupCancellation', 'queuedSteeringAcknowledgements', 'continuousReplies',
      'presentationDecision', 'semanticToolReceipts', 'cardHolds', 'cardHoldSettlements', 'steeredWakeReleases', 'fileReadNotices'${crossProcessWorkEnabled() ? sql.raw(", 'personStopPresses', 'personStopAttempts'") : sql``})
  ))`;
}

/** Only the Stop handlers own these fields. A cancellation can write a snapshot
 * from before another press, or before a missed press was withdrawn. */
export function keepCancellationPressSql(incoming: SQL) {
  const keys = sql`array['personStop', 'personStopHeld', 'personStopPresses', 'personStopAttempts', 'personStopReadmitted']`;
  return sql`((${incoming}) - ${keys}) || (
    select coalesce(jsonb_object_agg(field.key, field.value), '{}'::jsonb)
    from jsonb_each(case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object' then ${heartbeatRuns.resultJson} else '{}'::jsonb end) field
    where field.key = any(${keys}))`;
}

const TAKEN_BACK = "[Its sender stopped this ";
const TAKEN_BACK_UNREAD = `${TAKEN_BACK}before it was read. Don't do it unless they ask for it again, and tell them once that it wasn't done.] `;
const TAKEN_BACK_READ = `${TAKEN_BACK}after an earlier turn had read it. It's no longer a request unless they ask for it again.] `;
/** Fork: the current request when a person took back the only one there was. */
export const NO_REQUEST_LEFT = "No other message asks for anything. Unless the task itself does, ask the sender of the message that was stopped what they want.";

/** Fork: the messages that a Stop gave back to their sender (`personStop.returned`) and that nobody has asked for since, each
 * with the note that stands before its text wherever the next turn is told about it. Never a reason to leave one out: the
 * sender may not have it in their input box. A text changed after the Stop is a new request. So is one that a later start
 * carries, unless that start is the server's own repeat of the stopped one, and one whose start a person retries. Runs are
 * compared by their order in the database only, never by the time of the press, which another clock wrote. A Pause of the
 * task leaves the same receipt but takes nothing back (`treeHoldTurnStop`). */
export async function takenBackByStop(db: Pick<Db, "select">, { companyId, issueId }: { companyId: string; issueId: string }) {
  const notes = new Map<string, string>();
  const context = heartbeatRuns.contextSnapshot, result = heartbeatRuns.resultJson;
  const ofTask = and(eq(heartbeatRuns.companyId, companyId), or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId),
    sql`${context}->>'issueId' = ${issueId}`));
  const stops = await db.select({ id: heartbeatRuns.id,
    stop: sql<{ requestedAt?: string; returned: unknown[]; returnedSentAt?: Record<string, string> }>`${result}->'personStop'` }).from(heartbeatRuns)
    .where(and(ofTask, sql`${result}#>'{personStop,returned,0}' is not null`, sql`${result}->'treeHoldTurnStop' is null`))
    .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  const stopOf = new Map<string, { runId: string; at: number }>(); // The last Stop that returned a message decides.
  for (const { id: runId, stop } of stops) for (const id of stop.returned) if (typeof id === "string" && isUuidLike(id))
    stopOf.set(id, { runId, at: Math.max(Date.parse(stop.requestedAt ?? "") || 0, Date.parse(stop.returnedSentAt?.[id] ?? "") || 0) });
  if (!stopOf.size) return notes;
  const ids = (await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, [...stopOf.keys()]), isNull(issueComments.deletedAt))))
    .filter(({ id, updatedAt }) => updatedAt.getTime() <= stopOf.get(id)!.at).map(({ id }) => id);
  if (!ids.length) return notes;

  const runs = await db.select({ id: heartbeatRuns.id, retryOf: heartbeatRuns.retryOfRunId,
    began: sql<boolean>`(${heartbeatRuns.status} = 'succeeded' or exists (select 1 from ${heartbeatRunEvents} began where began.company_id = ${companyId}
      and began.run_id = "heartbeat_runs"."id" and began.event_type in ('turn.accepted', 'turn.started')))` })
    .from(heartbeatRuns).where(ofTask).orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  const place = new Map(runs.map((run, index) => [run.id, index]));
  // By the indexes on a wake's messages: a run's saved context can be large, and a task can have hundreds of runs.
  const list = sql`string_to_array(${ids.join(",")}, ',')`;
  const carriers = await db.select({ id: heartbeatRuns.id, first: sql<string | null>`${context}->>'wakeCommentId'`,
    all: sql<unknown>`${context}->'wakeCommentIds'` }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    or(sql`(${context}->>'wakeCommentId') = any(${list})`,
      sql`(jsonb_typeof(${context}->'wakeCommentIds') = 'array' and (${context}->'wakeCommentIds') ?| ${list})`)));
  const carried = new Map(carriers.map(run => [run.id, [run.first, ...Array.isArray(run.all) ? run.all : []]]));
  // A Retry that joined one the server had already begun has no run of its own.
  const retryWakes = await db.select({ id: agentWakeupRequests.id, runId: agentWakeupRequests.runId,
    source: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}'`, joined: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,canonicalIntentId}'`,
    byServer: sql<boolean>`${agentWakeupRequests.payload}#>'{taskRetry,initiatedBy}' is not null` }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      inArray(agentWakeupRequests.reason, ["task_retry", "retry_failed_run"]), eq(agentWakeupRequests.requestedByActorType, "user")));
  const retried = new Map(retryWakes.filter(wake => !wake.byServer).flatMap(wake => {
    const runId = wake.runId ?? retryWakes.find(other => other.id === wake.joined)?.runId;
    const source = wake.source ?? runs[place.get(runId ?? "") ?? -1]?.retryOf;
    return runId && source ? [[runId, source] as const] : [];
  }));
  /** A run and those before it that the server repeated by itself. */
  const repeats = (runId: string) => {
    const chain = new Set<string>();
    for (let id: string | null | undefined = runId; id && !chain.has(id); id = retried.has(id) ? null : runs[place.get(id) ?? -1]?.retryOf) chain.add(id);
    return chain;
  };

  const told = new Map<string, Set<string>>(); // For a stopped run: what the turns around it had been told.
  for (const id of ids) {
    const { runId } = stopOf.get(id)!, at = place.get(runId)!;
    const later = (other: string) => (place.get(other) ?? -1) > at;
    if ([...carried].some(([other, had]) => later(other) && had.includes(id) && !repeats(other).has(runId))) continue;
    if ([...retried].some(([other, source]) => {
      const chain = repeats(source);
      return other !== runId && (chain.has(runId) || later(other) && [...chain].some(run => carried.get(run)?.includes(id)));
    })) continue;
    if (!told.has(runId)) {
      // Each saved continuation holds the whole thread, so the nearest turns are enough. One that had the note wasn't asked to do it.
      const began = (part: typeof runs) => part.filter(run => run.began).map(run => run.id);
      const before = began(runs.slice(0, at + 1)).slice(-3), near = [...before, ...began(runs.slice(at + 1)).slice(0, 2)];
      // Look up history events once for the earlier turns. OFFSET 0 keeps the large messages projection
      // from being repeated for the array check and the expansion.
      const rows = near.length ? await db.select({ had: sql<string[]>`evidence.had` }).from(sql`(
        with history_reads as materialized (
          select run_id, payload from ${heartbeatRunEvents} where company_id = ${companyId} and event_type = ${TASK_HISTORY_READ_EVENT}
            and run_id = any(string_to_array(${before.join(",")}, ',')::uuid[])
        )
        select array(
          select message->>'id' from jsonb_array_elements(case when jsonb_typeof(saved.messages) = 'array'
            then saved.messages else '[]'::jsonb end) message
            where message->>'id' = any(${list}) and not starts_with(coalesce(message->>'body', ''), ${TAKEN_BACK})
          union select jsonb_object_keys(history.payload->'comments') from history_reads history where history.run_id = ${heartbeatRuns.id}
          union select jsonb_object_keys(case when jsonb_typeof(${result}->'queuedSteeringAcknowledgements') = 'object' and ${heartbeatRuns.id} <> ${runId}
            then ${result}->'queuedSteeringAcknowledgements' else '{}'::jsonb end)) as had
        from ${heartbeatRuns} cross join lateral (select ${context}#>'{executionContinuation,messages}' as messages offset 0) saved
        where ${inArray(heartbeatRuns.id, near)}
      ) evidence`) : [];
      told.set(runId, new Set(rows.flatMap(row => row.had)));
    }
    const read = told.get(runId)!.has(id) || [...carried].some(([run, had]) => had.includes(id) && runs[place.get(run) ?? -1]?.began);
    notes.set(id, read ? TAKEN_BACK_READ : TAKEN_BACK_UNREAD);
  }
  return notes;
}

import { heartbeatRuns, type Db, agentWakeupRequests, heartbeatRunEvents, issueComments } from "@paperclipai/db";
import { and, eq, sql, type SQL, type SQLWrapper, asc, inArray, isNull, or } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { TASK_HISTORY_READ_EVENT } from "./queued-comment-delivery.js";
import { hasNativePreDispatchFailureRecord } from "./heartbeat/run-failure-cause.js";

/** Seam 0233/0260: a turn-only Stop's outcome. Each press holds a claim in `pending` until it settles. A mark with no
 * `pending` is a confirmed Stop (or a bare mark written before claims existed): the person's move. An empty `pending`
 * is a mark kept only for returned input, not a Stop. */
export function personStopOutcome(result: unknown): "confirmed" | "pending" | null {
  const stop = (result as { personStop?: { pending?: unknown } } | null)?.personStop;
  if (!stop || typeof stop !== "object" || Array.isArray(stop)) return null;
  if (stop.pending === undefined) return "confirmed";
  return Array.isArray(stop.pending) && stop.pending.length ? "pending" : null;
}

/** Fork: a person's own Stop ended this run's turn and was confirmed. A Pause writes the same mark beside its own; its work goes on at the Resume. */
export function personStoppedTurn(result: unknown): boolean {
  const marks = (result ?? {}) as Record<string, unknown>;
  return personStopOutcome(result) === "confirmed" && !marks.pauseTurnStop && !marks.treeHoldTurnStop && !marks.pauseStop;
}

/** How a start ends that the server tries again by itself: it failed, or a server that shut down interrupted it. */
const failedStartStatuses = ["failed", "interrupted"];

/** Fork: the server's own record that this start ended before its turn began. */
export function startFailedBeforeTurn(run: { status: string; resultJson?: unknown }): boolean {
  const recovery = (run.resultJson as { executionRecovery?: { kind?: unknown; providerWorkStarted?: unknown } } | null)?.executionRecovery;
  return failedStartStatuses.includes(run.status) && (recovery?.kind === "bootstrap" && recovery.providerWorkStarted === false
    || hasNativePreDispatchFailureRecord(run.resultJson));
}

/** SQL twin of `startFailedBeforeTurn`. */
export function startFailedBeforeTurnSql(alias: string): SQL {
  const result = sql.raw(`${alias}.result_json`);
  return sql`(${sql.raw(`${alias}.status`)} in ('failed', 'interrupted') and (${result}#>>'{executionRecovery,kind}' = 'bootstrap'
    and ${result}#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb
    or ${result}#>'{nativePreDispatchFailure}' @> '{"version":1,"providerWorkStarted":false}'::jsonb))`;
}

/** Fork: a person's Stop on a run whose start failed. What it ends is the next try, so the task waits for the person: nothing starts
 * it and nothing reports a failure, until a Retry or a new message. A press still being settled counts too, as that start took no turn.
 * `beforeTurn` stands on the mark itself, for a reader that has only the mark. */
export function stoppedFailedStart(run: { status: string; resultJson?: unknown } | null | undefined): boolean {
  if (!run || !failedStartStatuses.includes(run.status) || personStopOutcome(run.resultJson) === null) return false;
  return (run.resultJson as { personStop?: { beforeTurn?: unknown } }).personStop?.beforeTurn === true || startFailedBeforeTurn(run);
}

/** Stop follows only the server's own direct successors. The scheduler copies the parent's
 * wake reason and can renew its explicit authorization. Conversely a manual Retry or a
 * message delivering a pending continuation can have a retry link. Use this run's own
 * dispatch and receipt, as in fresh-issue-run.ts, not the failure recovery policy.
 * Retry now writes to this receipt too; the context alone is inherited by later tries. */
export const automaticStartRetrySql = () => sql<boolean>`(heartbeat_runs.retry_of_run_id is not null
  and heartbeat_runs.invocation_source = 'automation' and heartbeat_runs.trigger_detail = 'system'
  and exists (select 1 from ${agentWakeupRequests} origin
    where origin.company_id = heartbeat_runs.company_id and origin.id = heartbeat_runs.wakeup_request_id
      and origin.requested_by_actor_type = 'system'
      and (heartbeat_runs.context_snapshot->>'retryNowRequestedByActorType' is distinct from 'user'
        or origin.payload->>'retryNowRequestedAt' is null))
  -- The task and run-detail routes can attach a new click to an existing run.
  -- Only that run changes hands, never the next try after another failure.
  and not exists (select 1 from ${agentWakeupRequests} click
    where click.company_id = heartbeat_runs.company_id and click.run_id = heartbeat_runs.id
      and click.status = 'coalesced' and click.requested_by_actor_type = 'user'
      and (click.payload->>'runDetailRetryOfRunId' = heartbeat_runs.retry_of_run_id::text
        or (click.reason = 'task_retry' and click.payload#>>'{taskRetry,sourceRunId}' = heartbeat_runs.id::text
          and coalesce(click.payload#>>'{taskRetry,initiatedBy}', 'person_comment') = 'person_comment'
          and click.idempotency_key is distinct from 'task-retry:budget-resume:' || heartbeat_runs.id::text))))`;

/** Fork: what a person's Stop writes on a failed start. A server that shares the work keeps each press and each interrupted turn too. */
const startStopKeys = ["personStop", "startupCancellation", "cancelledByActorType", "cancelledByUserId", "personStopPresses", "personStopAttempts"];

/** Fork: a failed start's saved result without the Stop that a person pressed before its turn, for a check that lists every key of a
 * start that did no work. The Stop is no work: `beforeTurn` is written under the run's lock, and only when nothing had begun. A Stop of
 * a turn, any interrupted turn and a press that is still being settled stay in, so such a run does not pass. */
export function resultBesidesStartStop(result: Record<string, unknown> | null | undefined): Record<string, unknown> {
  const besides = { ...result }, { personStopAttempts: interrupted = [] } = besides;
  if (personStopOutcome(besides) === "confirmed" && (besides.personStop as { beforeTurn?: unknown }).beforeTurn === true
      && Array.isArray(interrupted) && !interrupted.length)
    for (const key of startStopKeys) delete besides[key];
  return besides;
}

/** SQL twin of `resultBesidesStartStop`. */
export const resultBesidesStartStopSql = (result: SQLWrapper) => sql`case when ${result}#>'{personStop,beforeTurn}' = 'true'::jsonb
  and ${result}#>'{personStop,pending}' is null and coalesce(${result}->'personStopAttempts', '[]'::jsonb) = '[]'::jsonb
  then ${result} - ${sql.raw(`array['${startStopKeys.join("', '")}']`)} else ${result} end`;

/** SQL twin of stoppedFailedStart for the failure list and count. Absent pending means
 * confirmed; only a nonempty array means pending. An empty array only keeps returned input. */
export const stoppedFailedStartSql = (runId: SQLWrapper) => sql<boolean>`exists (select 1 from ${heartbeatRuns} stopped
  where stopped.id = ${runId} and stopped.status in ('failed', 'interrupted')
    and jsonb_typeof(stopped.result_json->'personStop') = 'object'
    and (stopped.result_json #> '{personStop,pending}' is null
      or (jsonb_typeof(stopped.result_json #> '{personStop,pending}') = 'array'
        and stopped.result_json #> '{personStop,pending,0}' is not null))
    and (stopped.result_json #> '{personStop,beforeTurn}' = 'true'::jsonb or ${startFailedBeforeTurnSql("stopped")}))`;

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

/** What only a person's Stop writes on a run: the mark, a held press, the routed presses and attempts, the messages it
 * admitted again, and the Stop of a failed Retry. */
const personStopKeys = sql.raw(`array['personStop', 'personStopHeld', 'personStopPresses', 'personStopAttempts',
  'personStopReadmitted', 'retirementRetryStop']`);
const startupKey = sql.raw("'startupCancellation'");
/** What the run took in and answered: the only record that a message which joined its turn, and so left the queue, is still owed
 * (steered-wake-release.ts). Without it such a message is lost. */
const inputReceiptKeys = sql.raw(`array['queuedSteeringAcknowledgements', 'continuousReplies', 'presentationDecision', 'semanticToolReceipts',
  'cardHolds', 'cardHoldSettlements', 'steeredWakeReleases', 'fileReadNotices']`);
/** A stored result can also be a JSON null; only an object has keys to merge. */
const objectSql = (value: SQL) => sql`(select case when jsonb_typeof(result.value) = 'object' then result.value else '{}'::jsonb end
  from (select ${value} as value) result)`;

/** A run's end builds its result from an earlier read of the run. A Stop can be stored, or a missed press taken back,
 * between that read and the write. Merge at UPDATE time: the stored row alone decides whether these keys are there.
 * What it took in and answered stays as it is stored, too.
 * The startup fence is stored the same way, but the end of a cancelled run can complete it (a delivered budget Stop). */
export function preservePersonStopResultSql(status: string, incoming: SQL) {
  const stored = objectSql(sql`${heartbeatRuns.resultJson}`), cancelled = status === "cancelled" || status === "interrupted";
  const keys = cancelled ? personStopKeys : sql`(${personStopKeys} || ${startupKey}::text)`;
  const fence = cancelled ? sql`case when ${stored} ? ${startupKey}
    then jsonb_build_object(${startupKey}, ${stored}->${startupKey}) else '{}'::jsonb end || ` : sql``;
  return sql`(${fence}(${objectSql(incoming)} - ${keys}) || (
    select coalesce(jsonb_object_agg(stop_field.key, stop_field.value), '{}'::jsonb)
    from jsonb_each(${stored}) as stop_field(key, value)
    where stop_field.key = any(${keys}) or stop_field.key = any(${inputReceiptKeys})
  ))`;
}

const TAKEN_BACK = "[Its sender stopped this ";
const TAKEN_BACK_UNREAD = `${TAKEN_BACK}before it was read. Don't do it unless they ask for it again, and tell them once that it wasn't done.] `;
const TAKEN_BACK_READ = `${TAKEN_BACK}after an earlier turn had read it. It's no longer a request unless they ask for it again.] `;
/** Fork: whether a message as the agent is told it begins with one of these notes. */
export const saysTakenBack = (body: string) => body.startsWith(TAKEN_BACK);
/** Fork: the current request when a person took back the only one there was. */
export const NO_REQUEST_LEFT = "No other message asks for anything. Unless the task itself does, ask the sender of the message that was stopped what they want.";

/** Fork: the messages that a Stop gave back to their sender (`personStop.returned`) and that nobody has asked for since, each
 * with the note that stands before its text wherever the next turn is told about it. Never a reason to leave one out: the
 * sender may not have it in their input box. A text changed after the Stop is a new request. So is one that a later start
 * carries, unless that start is the server's own repeat of the stopped one, and one whose start its sender retries. Somebody
 * else's Retry asks for their own work again, not for what the sender took back: it counts as a repeat. Runs are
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
  const kept = (await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt, author: issueComments.authorUserId }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
    eq(issueComments.issueId, issueId), inArray(issueComments.id, [...stopOf.keys()]), isNull(issueComments.deletedAt))))
    .filter(({ id, updatedAt }) => updatedAt.getTime() <= stopOf.get(id)!.at);
  const ids = kept.map(({ id }) => id);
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
  const retryWakes = await db.select({ id: agentWakeupRequests.id, runId: agentWakeupRequests.runId, by: agentWakeupRequests.requestedByActorId,
    source: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}'`, joined: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,canonicalIntentId}'`,
    byServer: sql<boolean>`${agentWakeupRequests.payload}#>'{taskRetry,initiatedBy}' is not null` }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      inArray(agentWakeupRequests.reason, ["task_retry", "retry_failed_run"]), eq(agentWakeupRequests.requestedByActorType, "user")));
  const retried = new Map<string, { source: string; by: Set<string | null> }>();
  for (const wake of retryWakes) if (!wake.byServer) {
    const runId = wake.runId ?? retryWakes.find(other => other.id === wake.joined)?.runId;
    const source = wake.source ?? runs[place.get(runId ?? "") ?? -1]?.retryOf;
    if (runId && source) retried.set(runId, { source, by: new Set([...retried.get(runId)?.by ?? [], wake.by]) });
  }
  /** A run and those before it that were repeated without `author` asking for it: by the server, or by somebody else's Retry. */
  const repeats = (runId: string, author: string | null) => {
    const chain = new Set<string>();
    for (let id: string | null | undefined = runId; id && !chain.has(id);) {
      chain.add(id);
      const retry = retried.get(id);
      id = retry?.by.has(author) ? null : retry?.source ?? runs[place.get(id) ?? -1]?.retryOf;
    }
    return chain;
  };

  const told = new Map<string, Set<string>>(); // For a stopped run: what the turns around it had been told.
  for (const { id, author } of kept) {
    const { runId } = stopOf.get(id)!, at = place.get(runId)!;
    const later = (other: string) => (place.get(other) ?? -1) > at;
    if ([...carried].some(([other, had]) => later(other) && had.includes(id) && !repeats(other, author).has(runId))) continue;
    if ([...retried].some(([other, { source, by }]) => {
      if (!by.has(author)) return false;
      const chain = repeats(source, author);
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

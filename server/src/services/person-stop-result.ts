import { heartbeatRunEvents, heartbeatRuns, issueComments, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { and, asc, eq, inArray, isNull, or, sql, type SQL } from "drizzle-orm";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { readByEarlierTurnCommentIds } from "./queued-comment-delivery.js";

/** Seam 0233/0260: a turn-only Stop's outcome. Each press holds a claim in `pending` until it settles. A mark with no
 * `pending` is a confirmed Stop (or a bare mark written before claims existed): the person's move. An empty `pending`
 * is a mark kept only for returned input, not a Stop. */
export function personStopOutcome(result: unknown): "confirmed" | "pending" | null {
  const stop = (result as { personStop?: { pending?: unknown } } | null)?.personStop;
  if (!stop || typeof stop !== "object") return null;
  if (stop.pending === undefined) return "confirmed";
  return Array.isArray(stop.pending) && stop.pending.length ? "pending" : null;
}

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
 * the durable return receipt and startup fence belong to Stop, not that snapshot. */
export function preservePersonStopResultSql(incoming: SQL) {
  return sql`(coalesce(${incoming}, '{}'::jsonb) || (
    select coalesce(jsonb_object_agg(stop_field.key, stop_field.value), '{}'::jsonb)
    from jsonb_each(coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)) as stop_field(key, value)
    where stop_field.key in ('personStop', 'startupCancellation'${crossProcessWorkEnabled() ? sql.raw(", 'personStopPresses', 'personStopAttempts'") : sql``})
  ))`;
}

/** Fork: stands before a taken-back message that stays in the account because an earlier turn had read it. */
export const TAKEN_BACK_NOTE = "[Taken back by its sender with Stop: no longer a request] ";

/** Fork: the messages of a task that a Stop gave back to their sender (`personStop.returned`) and that nobody has asked for
 * since. They stay in the thread, but no turn may be told to do them. `unread`: no turn ever had them. `read`: one did and
 * may have acted on them. In doubt a message counts as not taken back: a text changed after the Stop is new, and a start
 * made after the Stop brings a message back when it carries it or is the person's Retry of the stopped start. A Pause of the task
 * ends a turn by the same road and leaves the same receipt, but it takes nothing back: such a run (`treeHoldTurnStop`) doesn't count. */
export async function takenBackByStop(db: Pick<Db, "select">, { companyId, issueId, agentId }: { companyId: string; issueId: string; agentId: string }) {
  const unread = new Set<string>(), read = new Set<string>();
  const context = heartbeatRuns.contextSnapshot, result = heartbeatRuns.resultJson;
  const ofTask = and(eq(heartbeatRuns.companyId, companyId), or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId),
    sql`${context}->>'issueId' = ${issueId}`));
  const stops = await db.select({ id: heartbeatRuns.id,
    stop: sql<{ requestedAt?: string; returned: unknown[]; returnedSentAt?: Record<string, string> }>`${result}->'personStop'` }).from(heartbeatRuns)
    .where(and(ofTask, sql`${result}#>'{personStop,returned,0}' is not null`,
      sql`${result}->'treeHoldTurnStop' is null`)).orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  const stopOf = new Map<string, { stoppedId: string; at: number }>(); // The last Stop that returned a message decides.
  for (const { id: stoppedId, stop } of stops) for (const id of stop.returned) if (typeof id === "string" && isUuidLike(id))
    stopOf.set(id, { stoppedId, at: Math.max(Date.parse(stop.requestedAt ?? ""), Date.parse(stop.returnedSentAt?.[id] ?? "") || 0) });
  const messages = stopOf.size ? await db.select({ id: issueComments.id, updatedAt: issueComments.updatedAt }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, [...stopOf.keys()]), isNull(issueComments.deletedAt))) : [];
  const returned = messages.filter(({ id, updatedAt }) => updatedAt.getTime() <= stopOf.get(id)!.at).map(({ id }) => id);
  if (!returned.length) return { unread, read };
  const runs = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt,
    carried: sql<unknown[]>`jsonb_build_array(${context}->'wakeCommentId') || coalesce(${context}->'wakeCommentIds', '[]'::jsonb)
      || case when ${context}#>>'{firstTurnQueuedInput,runId}' = ${heartbeatRuns.id}::text then coalesce(${context}#>'{firstTurnQueuedInput,commentIds}', '[]'::jsonb)
        else '[]'::jsonb end`,
    steered: sql<Record<string, unknown> | null>`${result}->'queuedSteeringAcknowledgements'`,
    retried: sql<string | null>`case when ${context}->>'taskRetryRequestId' is not null then ${context}->>'previousRunId'
      when ${context}->>'wakeReason' = 'retry_failed_run' then ${heartbeatRuns.retryOfRunId}::text end`,
    turnBegan: sql<boolean>`exists (select 1 from ${heartbeatRunEvents} began where began.company_id = ${companyId}
      and began.run_id = "heartbeat_runs"."id" and began.event_type in ('turn.accepted', 'turn.started'))` }).from(heartbeatRuns).where(ofTask);
  const history = await readByEarlierTurnCommentIds(db, { companyId, issueId, agentId, commentIds: returned });
  for (const id of returned) {
    const { stoppedId, at } = stopOf.get(id)!;
    if (runs.some(run => run.id !== stoppedId && run.createdAt.getTime() > at && (run.carried.includes(id) || run.retried === stoppedId))) continue;
    // What was steered into the stopped turn itself came back unread.
    const had = runs.some(run => run.turnBegan && (run.carried.includes(id) || run.id !== stoppedId && Object.hasOwn(run.steered ?? {}, id)));
    (had || history.has(id) ? read : unread).add(id);
  }
  return { unread, read };
}

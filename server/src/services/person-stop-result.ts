import { heartbeatRuns, type Db } from "@paperclipai/db";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { INTERRUPT_RESULT_KEYS } from "./operator-interrupt.js";

/** Seam 0233/0260: a turn-only Stop's outcome. Each press holds a claim in `pending` until it settles. A mark with no
 * `pending` is a confirmed Stop (or a bare mark written before claims existed): the person's move. An empty `pending`
 * is a mark kept only for returned input, not a Stop. An Interrupt's mark is no Stop either: its queue goes on, so nothing waits for a person. */
export function personStopOutcome(result: unknown): "confirmed" | "pending" | null {
  const stop = (result as { personStop?: { pending?: unknown; sendsQueue?: unknown } } | null)?.personStop;
  if (!stop || typeof stop !== "object") return null;
  if (stop.pending === undefined) return stop.sendsQueue === undefined ? "confirmed" : null;
  return Array.isArray(stop.pending) && stop.pending.length ? "pending" : null;
}

/** Fork: a person's own Stop ended this run's turn and was confirmed. A Pause writes the same mark beside its own; its work goes on at the Resume. */
export function personStoppedTurn(result: unknown): boolean {
  const marks = (result ?? {}) as Record<string, unknown>;
  return personStopOutcome(result) === "confirmed" && !marks.pauseTurnStop && !marks.treeHoldTurnStop && !marks.pauseStop;
}

/** Whether a person ended this turn, by a Stop or by an Interrupt that sends their queue. Either way the server does not carry on with the work by itself.
 * An Interrupt that found the turn already over left no mark, only the fields that name its queue. A cancelled run is judged by its cancellation. */
export function turnEndedByPerson(result: unknown): boolean {
  const run = result as { personStop?: { sendsQueue?: unknown }; queuedCommentInterruptQueueId?: unknown; cancelledByActorType?: unknown } | null;
  return personStopOutcome(result) !== null || run?.personStop?.sendsQueue !== undefined
    || run?.queuedCommentInterruptQueueId != null && run.cancelledByActorType == null;
}

/** Seam 0260 for a decision made once, at run end. A confirmed Stop holds it for good. While a press is still settling,
 * the decision is recorded as owed on the mark and held; the Stop route decides it again if that press found no turn. */
export async function personStopHoldsRunEndRecovery(db: Db, run: { id: string; companyId: string }) {
  const mine = and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId));
  const [owed] = await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{personStop,deferred}', 'true'::jsonb)` })
    .where(and(mine, sql`jsonb_array_length(coalesce(${heartbeatRuns.resultJson}#>'{personStop,pending}', '[]'::jsonb)) > 0`)).returning({ id: heartbeatRuns.id });
  if (owed) return true;
  const [ended] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(mine).limit(1);
  return turnEndedByPerson(ended?.resultJson);
}

/** What only a person's Stop writes on a run: the mark, a held press, the routed presses and attempts, the messages it
 * admitted again, and the Stop of a failed Retry. */
const personStopKeys = sql.raw(`array['personStop', 'personStopHeld', 'personStopPresses', 'personStopAttempts',
  'personStopReadmitted', 'retirementRetryStop']`);
const startupKey = sql.raw("'startupCancellation'");
export const interruptKeys = sql.raw(`array[${INTERRUPT_RESULT_KEYS.map(key => `'${key}'`).join(", ")}]::text[]`);
/** A stored result can also be a JSON null; only an object has keys to merge. */
const objectSql = (value: SQL) => sql`(select case when jsonb_typeof(result.value) = 'object' then result.value else '{}'::jsonb end
  from (select ${value} as value) result)`;

/** A run's end builds its result from an earlier read of the run. A Stop can be stored, or a missed press taken back,
 * between that read and the write. Merge at UPDATE time: the stored row alone decides whether these keys are there.
 * The startup fence is stored the same way, but the end of a cancelled run can complete it (a delivered budget Stop). */
export function preservePersonStopResultSql(status: string, incoming: SQL) {
  const stored = objectSql(sql`${heartbeatRuns.resultJson}`), cancelled = status === "cancelled" || status === "interrupted";
  // What an Interrupt wrote is kept the same way, and stays away once a later Stop has taken it back. A cancel brings its own.
  const keys = cancelled ? personStopKeys : sql`(${personStopKeys} || ${startupKey}::text
    || case when ${stored} ?| array['personStop', 'interruptionSource'] then ${interruptKeys} else array[]::text[] end)`;
  const fence = cancelled ? sql`case when ${stored} ? ${startupKey}
    then jsonb_build_object(${startupKey}, ${stored}->${startupKey}) else '{}'::jsonb end || ` : sql``;
  return sql`(${fence}(${objectSql(incoming)} - ${keys}) || (
    select coalesce(jsonb_object_agg(stop_field.key, stop_field.value), '{}'::jsonb)
    from jsonb_each(${stored}) as stop_field(key, value)
    where stop_field.key = any(${keys})
  ))`;
}

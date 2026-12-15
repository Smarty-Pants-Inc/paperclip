import { heartbeatRuns, type Db } from "@paperclipai/db";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { crossProcessWorkEnabled } from "./cross-process-work.js";
import { readRunCancellation } from "./run-cancellation.js";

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

/**
 * ONE reading of "a person stopped this run", for every path that could start the work again (the same-run resume lane, a recorded
 * continuation's record, delivery and admission, a bounded retry). It is any of: a turn-only Stop that is confirmed or still settling
 * (personStop), a Stop held with no live turn (personStopHeld), a Stop of a run that never started (startupCancellation), a retirement-retry
 * Stop, a cancellation a person or an agent asked for, a person's cancel of the run (cancelledByActorType user), or an operator interrupt.
 * A system cancellation, a provider failure or a lost box is none of these.
 */
export function runStoppedByPerson(run: { resultJson: Record<string, unknown> | null | undefined }): boolean {
  const result = run.resultJson ?? null;
  if (!result) return false;
  const cancellation = readRunCancellation(result);
  return personStopOutcome(result) !== null || result.personStopHeld != null || result.startupCancellation != null ||
    result.retirementRetryStop != null || result.operatorInterrupted === true || result.cancelledByActorType === "user" ||
    (cancellation !== null && (cancellation.initiator.type === "user" || cancellation.initiator.type === "agent"));
}

/** The same reading in SQL, for a task's runs: any run of this issue that a person stopped at or after `since`. */
export async function personStoppedIssueSince(db: Db, input: { companyId: string; issueId: string; since: Date }): Promise<{ id: string } | null> {
  const result = heartbeatRuns.resultJson;
  const [stopped] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId}, nullif(${heartbeatRuns.contextSnapshot}->>'issueId', '')::uuid) = ${input.issueId}`,
    sql`${heartbeatRuns.updatedAt} >= ${input.since}`,
    sql`((${result} ? 'personStop' and (${result}#>'{personStop,pending}' is null or jsonb_array_length(coalesce(${result}#>'{personStop,pending}', '[]'::jsonb)) > 0))
      or ${result} ? 'personStopHeld' or ${result} ? 'startupCancellation' or ${result} ? 'retirementRetryStop'
      or ${result}->>'operatorInterrupted' = 'true' or ${result}->>'cancelledByActorType' = 'user'
      or ${result}#>>'{cancellation,initiator,type}' in ('user', 'agent'))`,
  )).limit(1);
  return stopped ?? null;
}

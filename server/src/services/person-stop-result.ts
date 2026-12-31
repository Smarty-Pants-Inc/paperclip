import { heartbeatRuns, type Db } from "@paperclipai/db";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { crossProcessWorkEnabled } from "./cross-process-work.js";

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

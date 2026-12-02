import { heartbeatRuns } from "@paperclipai/db";
import { sql, type SQL } from "drizzle-orm";

/** A failure may have read the run before Stop committed. Merge at UPDATE time;
 * the durable return receipt and startup fence belong to Stop, not that snapshot.
 * Delivery receipts written during the run survive a stale failure snapshot. */
export function preservePersonStopResultSql(incoming: SQL) {
  return sql`((
    select coalesce(jsonb_object_agg(delivery_field.key, delivery_field.value), '{}'::jsonb)
    from jsonb_each(coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)) as delivery_field(key, value)
    where delivery_field.key in ('continuousReplies', 'queuedSteeringAcknowledgements', 'continuedSessionInput', 'continuousUnansweredWakeId')
      and not (coalesce(${incoming}, '{}'::jsonb) ? delivery_field.key)
  ) || coalesce(${incoming}, '{}'::jsonb) || (
    select coalesce(jsonb_object_agg(stop_field.key, stop_field.value), '{}'::jsonb)
    from jsonb_each(coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)) as stop_field(key, value)
    where stop_field.key in ('personStop', 'startupCancellation')
  ))`;
}

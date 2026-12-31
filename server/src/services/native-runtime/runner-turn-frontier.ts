import type { Db } from "@paperclipai/db";
import { heartbeatRunEvents } from "@paperclipai/db";
import { and, desc, eq, inArray, isNotNull, lt, sql } from "drizzle-orm";
import type { RunnerApplicationFrontier } from "../../vendor/paperclip-runner/index.js";

/**
 * Which of the given agent message items of one provider turn this run's transcript holds any completion
 * record for from its Runner: the item's completion, or a plan or memory citation its completion derives.
 */
export async function recordedRunnerTurnItemIds(db: Db, binding: { companyId: string; runId: string },
  providerTurnId: string, itemIds: readonly string[]) {
  if (itemIds.length === 0) return [];
  const itemId = sql<string | null>`coalesce(${heartbeatRunEvents.payload} #>> '{prpEvent,payload,messageItemId}',
    ${heartbeatRunEvents.payload} #>> '{prpEvent,itemId}')`;
  const rows = await db.selectDistinct({ itemId }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, binding.companyId),
    eq(heartbeatRunEvents.runId, binding.runId),
    inArray(heartbeatRunEvents.eventType, ["item.completed", "plan.proposed", "memory.citation.referenced"]),
    sql`${heartbeatRunEvents.payload} #>> '{prpEvent,sourceKind}' = 'runner'`,
    sql`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}' = ${providerTurnId}`,
    inArray(itemId, [...itemIds]),
  ));
  return rows.flatMap(row => row.itemId ? [row.itemId] : []);
}

/**
 * How far this run's transcript has applied its Runner's events: the newest of its events from this
 * driver source that names the Runner event it was mapped from, and the canonical events the transcript
 * holds for that same Runner event. Reads newest first along heartbeat_run_events_run_source_seq_uq and
 * stops at the first older Runner event, so a reattach reads one or two short pages however long the run.
 * Source sequence 0 means the transcript applied no Runner event; null, that it cannot tell (a transcript
 * written before its rows named their Runner events, or one too long to read back).
 */
export async function runnerApplicationFrontier(db: Db, binding: { companyId: string; runId: string },
  sourceInstanceId: string): Promise<RunnerApplicationFrontier | null> {
  const PAGE = 64, UNNAMED_LIMIT = 512;
  let frontier: RunnerApplicationFrontier | null = null;
  let before: number | null = null, unnamed = 0, unnamedTurnStart = false;
  for (;;) {
    const rows = await db.select({
      sourceSeq: heartbeatRunEvents.sourceSeq,
      sourceEventId: heartbeatRunEvents.sourceEventId,
      emittedAt: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,emittedAt}'`,
      eventType: heartbeatRunEvents.eventType,
      turnId: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,turnId}'`,
      itemId: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,itemId}'`,
      deliveryEventId: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,runnerDelivery,sourceEventId}'`,
      deliverySeq: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,runnerDelivery,sourceSeq}'`,
      ordinal: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,runnerDelivery,ordinal}'`,
    }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, binding.companyId),
      eq(heartbeatRunEvents.runId, binding.runId),
      eq(heartbeatRunEvents.sourceInstanceId, sourceInstanceId),
      isNotNull(heartbeatRunEvents.sourceSeq),
      before === null ? undefined : lt(heartbeatRunEvents.sourceSeq, before),
    )).orderBy(desc(heartbeatRunEvents.sourceSeq)).limit(PAGE);
    for (const row of rows) {
      const deliverySeq = Number(row.deliverySeq);
      if (!row.deliveryEventId || !Number.isSafeInteger(deliverySeq) || deliverySeq < 1) {
        if (frontier === null && ++unnamed > UNNAMED_LIMIT) return null;
        if (row.eventType === "turn.started") unnamedTurnStart = true;
        continue;
      }
      if (frontier === null) frontier = { sourceEventId: row.deliveryEventId, sourceSeq: deliverySeq, committed: [] };
      else if (row.deliveryEventId !== frontier.sourceEventId) return frontier;
      // A checkpoint can trail the transcript. Preserve the driver's identity as well as
      // the Runner's so its existing append receipt can acknowledge the same end again.
      frontier.committed.push({ eventType: row.eventType, ordinal: Number(row.ordinal),
        ...(row.sourceSeq && row.sourceEventId && row.emittedAt ? { original: {
          sourceEventId: row.sourceEventId, sourceSeq: row.sourceSeq, emittedAt: row.emittedAt,
        } } : {}),
        ...(row.turnId ? { turnId: row.turnId } : {}), ...(row.itemId ? { itemId: row.itemId } : {}) });
    }
    // No row names a Runner event. If one still came from a Runner event (a
    // provider turn's start; the transcript was written before rows named
    // theirs), how far it got is unknown: resume after the ACK, as before.
    // Otherwise it applied none, and every retained Runner event is delivered
    // again.
    if (rows.length < PAGE) {
      return frontier ?? (unnamedTurnStart ? null : { sourceEventId: "", sourceSeq: 0, committed: [] });
    }
    before = rows.at(-1)!.sourceSeq!;
  }
}

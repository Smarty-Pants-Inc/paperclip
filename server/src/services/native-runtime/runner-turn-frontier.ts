import type { Db } from "@paperclipai/db";
import { heartbeatRunEvents } from "@paperclipai/db";
import { and, desc, eq, inArray, isNotNull, lt, sql } from "drizzle-orm";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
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

/**
 * Fork: the source event ids of the Runner's events after `afterSourceSeq` that this run's transcript names. Read newest first, as the
 * frontier is, down to the first that is not after it, so a reattach reads the few streamed events that no checkpoint kept. Of a
 * transcript that another Runner wrote, whose numbers say nothing here, it reads at most the newest `LIMIT` rows; none of its ids match.
 */
export async function appliedRunnerEventIds(db: Db, binding: { companyId: string; runId: string }, sourceInstanceId: string,
  afterSourceSeq: number): Promise<string[]> {
  const PAGE = 512, LIMIT = 8_192;
  const ids = new Set<string>();
  let before: number | null = null;
  for (let read = 0; read < LIMIT; read += PAGE) {
    const rows: { sourceSeq: number | null; eventId: string | null; deliverySeq: string | null }[] = await db.select({
      sourceSeq: heartbeatRunEvents.sourceSeq,
      eventId: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,runnerDelivery,sourceEventId}'`,
      deliverySeq: sql<string | null>`${heartbeatRunEvents.payload} #>> '{prpEvent,runnerDelivery,sourceSeq}'`,
    }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, binding.companyId),
      eq(heartbeatRunEvents.runId, binding.runId),
      eq(heartbeatRunEvents.sourceInstanceId, sourceInstanceId),
      isNotNull(heartbeatRunEvents.sourceSeq),
      before === null ? undefined : lt(heartbeatRunEvents.sourceSeq, before),
    )).orderBy(desc(heartbeatRunEvents.sourceSeq)).limit(PAGE);
    for (const row of rows) {
      if (!row.eventId || row.deliverySeq === null) continue;
      if (Number(row.deliverySeq) <= afterSourceSeq) return [...ids];
      ids.add(row.eventId);
    }
    if (rows.length < PAGE) break;
    before = rows.at(-1)!.sourceSeq!;
  }
  return [...ids];
}

/**
 * Fork: a run's record says itself which of its Runner's events are missing from it. A server that is lost while it goes on to the next
 * run can have taken in more of the old run than its journal holds, and the Runner keeps nothing that was acknowledged.
 */
export async function recordRunnerJournalGap(db: Db, binding: { companyId: string; runId: string; agentId: string }, sourceInstanceId: string,
  gap: { from: number; through: number }): Promise<void> {
  await appendHeartbeatRunEvent(db, { companyId: binding.companyId, runId: binding.runId, agentId: binding.agentId,
    eventType: "native.journal_gap", stream: "system", level: "warn",
    message: `This record holds nothing of what the Runner reported from ${gap.from} to ${gap.through}. A server was lost before it was written down.`,
    payload: { runnerInstanceId: sourceInstanceId, fromSourceSeq: gap.from, throughSourceSeq: gap.through } });
}

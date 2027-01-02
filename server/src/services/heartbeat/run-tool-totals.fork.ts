import { and, eq, sql } from "drizzle-orm";
import { heartbeatRunEvents, type Db } from "@paperclipai/db";
import { toolCallTotals, type ToolCallTotals } from "@paperclipai/shared/tool-call-totals";
import { logger } from "../../middleware/logger.js";

/**
 * How many tools a native run called before its answer, and how many bytes they sent back: what stands beside
 * "Worked for" in the Float look. Counted once, when the answer's place is decided, and saved with that decision, so a
 * page that opens later reads a number instead of the run's events. Null where there is nothing to say.
 */
export async function runToolTotals(db: Pick<Db, "transaction">, run: { companyId: string; runId: string; answerEventId?: string | null }): Promise<ToolCallTotals | null> {
  const payload = sql`${heartbeatRunEvents.payload} #> '{prpEvent,payload}'`;
  try {
    // A step of its own inside the caller's transaction: if it fails, only it is undone.
    const rows = await db.transaction((tx) => tx.select({
      eventType: heartbeatRunEvents.eventType,
      id: sql<string | null>`coalesce(${payload} ->> 'executionId', ${payload} #>> '{item,id}')`,
      name: sql<string | null>`left(coalesce(${payload} ->> 'name', ${payload} #>> '{item,name}'), 160)`,
      namespace: sql<string | null>`left(${payload} ->> 'namespace', 160)`,
      outputBytes: sql<number | null>`case when jsonb_typeof(${payload} -> 'outputBytes') = 'number' then (${payload} ->> 'outputBytes')::float8 end`,
    }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId),
      eq(heartbeatRunEvents.runId, run.runId),
      sql`(${heartbeatRunEvents.eventType} in ('tool.execution.started', 'tool.execution.completed')
        or (${heartbeatRunEvents.eventType} = 'item.started' and lower(replace(${payload} #>> '{item,type}', '_', '')) = 'tooluse'))`,
      run.answerEventId ? sql`${heartbeatRunEvents.seq} < coalesce((select answer.seq from ${heartbeatRunEvents} answer
        where answer.run_id = ${run.runId} and answer.source_event_id = ${run.answerEventId}), 9223372036854775807)` : undefined,
    )).orderBy(heartbeatRunEvents.seq));
    const totals = toolCallTotals(rows.flatMap((row) => row.id ? [{ ...row, id: row.id }] : []));
    return totals.calls ? totals : null;
  } catch (err) {
    // Two numbers under an answer never hold up the answer itself.
    logger.warn({ err, runId: run.runId }, "counting a run's tool calls failed");
    return null;
  }
}

/** The same as a part of the result that is saved with the decision. */
export async function toolTotalsOf(db: Pick<Db, "transaction">, run: { companyId: string; id: string }, answerEventId: string | null | undefined): Promise<{ toolTotals?: ToolCallTotals }> {
  const toolTotals = await runToolTotals(db, { companyId: run.companyId, runId: run.id, answerEventId });
  return toolTotals ? { toolTotals } : {};
}

/** The page keeps an answer's end and its totals together: they belong to the run's last answer, and travel with its time. */
export function withToolTotals<T extends { emittedAt: string }>(completions: T[], toolTotals: unknown): (T & { toolTotals?: unknown })[] {
  if (!toolTotals || !completions.length) return completions;
  const last = completions.reduce((latest, one) => (Date.parse(one.emittedAt) > Date.parse(latest.emittedAt) ? one : latest));
  return completions.map((one) => (one === last ? { ...one, toolTotals } : one));
}

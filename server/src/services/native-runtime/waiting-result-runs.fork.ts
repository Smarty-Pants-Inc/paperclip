import { eq, inArray, sql } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

interface WaitingResult { runId: string; ended: AbortController }
const watches = new Map<Db, { waiting: Set<WaitingResult>; timer: ReturnType<typeof setInterval> }>();

/** Ends the results of runs that were stopped, no longer run, or no longer own their task. */
async function endStoppedRuns(db: Db, waiting: ReadonlySet<WaitingResult>): Promise<void> {
  const results = [...waiting];
  const rows = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, executionRunId: issues.executionRunId,
    // The receipts can be large and are not needed.
    resultJson: sql<Record<string, unknown> | null>`case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
      then ${heartbeatRuns.resultJson} - array['semanticToolReceipts', 'apiToolReceipts', 'scriptToolReceipts', 'bridgeToolReceipts', 'imageToolReceipts', 'instructionToolAttempts'] end` })
    .from(heartbeatRuns)
    .innerJoin(issues, eq(issues.id, heartbeatRuns.nativeIssueId))
    .where(inArray(heartbeatRuns.id, [...new Set(results.map((result) => result.runId))]));
  const running = new Set(rows.filter((row) => row.status === "running" && row.executionRunId === row.id && !nativeRunHasStopRequest(row.resultJson)).map((row) => row.id));
  for (const { runId, ended } of results) {
    if (!running.has(runId)) ended.abort(new Error("The run ended before its tool result was saved."));
  }
}

/**
 * Runs `work`, whose signal ends when the run is stopped or replaced. One timer per process, with one query for all
 * runs, looks once a second. A look that fails is repeated: whoever saves the result checks its run again.
 */
export async function whileRunContinues<T>(db: Db, runId: string, work: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const result: WaitingResult = { runId, ended: new AbortController() };
  let watch = watches.get(db);
  if (!watch) {
    const waiting = new Set<WaitingResult>();
    let looking = false;
    watch = { waiting, timer: setInterval(() => {
      if (looking) return;
      looking = true;
      void endStoppedRuns(db, waiting).catch(() => undefined).finally(() => { looking = false; });
    }, 1_000) };
    watches.set(db, watch);
  }
  watch.waiting.add(result);
  try {
    return await work(result.ended.signal);
  } finally {
    watch.waiting.delete(result);
    if (!watch.waiting.size) {
      clearInterval(watch.timer);
      watches.delete(db);
    }
  }
}

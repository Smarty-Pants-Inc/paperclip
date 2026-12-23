import { and, eq, or, sql } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

/** A run is known by its company and its own id together. */
interface CompanyRun { companyId: string; runId: string }
interface WaitingResult extends CompanyRun { ended: AbortController }
const keyOf = (run: CompanyRun) => `${run.companyId}/${run.runId}`;
const watches = new Map<Db, { waiting: Set<WaitingResult>; timer: ReturnType<typeof setInterval> }>();

/** Ends the results of runs that were stopped, no longer run, no longer own their task, or are not of the company that asks. */
async function endStoppedRuns(db: Db, waiting: ReadonlySet<WaitingResult>): Promise<void> {
  const results = [...waiting];
  if (!results.length) return;
  const runs = new Map(results.map((result) => [keyOf(result), result]));
  const rows = await db.select({ companyId: heartbeatRuns.companyId, runId: heartbeatRuns.id, status: heartbeatRuns.status, executionRunId: issues.executionRunId,
    // The receipts can be large and are not needed.
    resultJson: sql<Record<string, unknown> | null>`case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
      then ${heartbeatRuns.resultJson} - array['semanticToolReceipts', 'apiToolReceipts', 'scriptToolReceipts', 'bridgeToolReceipts', 'imageToolReceipts', 'instructionToolAttempts'] end` })
    .from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.id, heartbeatRuns.nativeIssueId), eq(issues.companyId, heartbeatRuns.companyId)))
    .where(or(...[...runs.values()].map((run) => and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId)))));
  const running = new Set(rows.filter((row) => row.status === "running" && row.executionRunId === row.runId && !nativeRunHasStopRequest(row.resultJson)).map(keyOf));
  for (const result of results) {
    if (!running.has(keyOf(result))) result.ended.abort(new Error("The run ended before its tool result was saved."));
  }
}

/**
 * Runs `work`, whose signal ends when the run is stopped or replaced. One timer for each database handle, of which a
 * server has one, looks once a second with one query for all runs. A look that fails is repeated: whoever saves the
 * result checks its run again.
 */
export async function whileRunContinues<T>(db: Db, run: CompanyRun, work: (signal: AbortSignal) => Promise<T>): Promise<T> {
  const result: WaitingResult = { companyId: run.companyId, runId: run.runId, ended: new AbortController() };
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

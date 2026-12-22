import { and, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { RunStartupStage } from "@paperclipai/shared";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";

/**
 * Fork: startup stages live in the memory of the server that starts the run. A page asks another server for its runs, which knows
 * none of them. For most stages that is a missing word; a wait for the save of the turn before can take minutes, so it is read
 * from the run's own event. Only for a run that is still being prepared: it has few events, and the page reads those of a native
 * run itself.
 */
export async function withSaveWaitStage<T extends { id: string; status?: string | null; startupStage: RunStartupStage | null; runtimeMode?: string | null }>(
  db: Db, companyId: string, runs: T[],
): Promise<T[]> {
  const unknown = runs.filter(run => run.status === "running" && run.startupStage === null && run.runtimeMode !== "native").map(run => run.id);
  if (!unknown.length) return runs;
  const rows = await db.selectDistinctOn([heartbeatRunEvents.runId], { runId: heartbeatRunEvents.runId, state: sql<string | null>`${heartbeatRunEvents.payload} ->> 'state'` })
    .from(heartbeatRunEvents).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId)).where(and(
      eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, unknown), eq(heartbeatRuns.executionStage, "preparing"),
      ne(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRunEvents.eventType, "native.runner_connection")))
    .orderBy(heartbeatRunEvents.runId, desc(heartbeatRunEvents.seq))
    // A word on the page. It never costs the page its answer.
    .catch(err => { logger.warn(boundedErrorFields(err), "could not read whether a run waits for a save"); return []; });
  const waiting = new Set(rows.filter(row => row.state === "saving_last_turn").map(row => row.runId));
  return waiting.size ? runs.map(run => waiting.has(run.id) ? { ...run, startupStage: "saving_last_turn" as const } : run) : runs;
}

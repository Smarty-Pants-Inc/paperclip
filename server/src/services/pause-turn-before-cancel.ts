import { and, eq, sql } from "drizzle-orm";
import { agents, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { AGENT_LIFECYCLE_STOP_REASON, AGENT_PAUSE_STOP_REASON } from "./governance-pause-stop.js";

// The lifecycle worker revisits a nonterminal run. End this grace period before
// the finalizer's first retry.
const ACCEPTED_RESULT_FINISH_MS = 30_000;

/** True defers cancellation while a recently accepted result finishes finalization. */
export async function deferManualPauseForAcceptedResult(db: Db, runId: string, reason: string): Promise<boolean> {
  if (reason !== AGENT_PAUSE_STOP_REASON && reason !== AGENT_LIFECYCLE_STOP_REASON) return false;
  const [row] = await db.select({ run: heartbeatRuns, agent: agents }).from(heartbeatRuns)
    .innerJoin(agents, and(eq(agents.id, heartbeatRuns.agentId), eq(agents.companyId, heartbeatRuns.companyId)))
    .where(eq(heartbeatRuns.id, runId));
  if (!row || row.run.status !== "running" || row.run.runtimeMode !== "native" ||
      parseObject(parseObject(row.run.runnerProfileJson?.nativeExecutionInput).provider).kind !== "pi_rpc" ||
      row.agent.lifecycleState !== "pausing") return false;
  // pauseCause survives Resume removing the holds while the pause is stopping.
  // Current holds also fence a budget/company hold added after that snapshot.
  const cause = row.agent.lifecycleOperation?.pauseCause;
  if (cause?.holds.length !== 1 || cause.holds[0] !== "manual" || cause.companyPauseReason !== null ||
      row.agent.lifecycleHolds.some(hold => hold !== "manual")) return false;
  const scope = and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, row.run.companyId));
  // Let a result accepted under 30 s ago finish, using its recorded acceptance time.
  const accepted = sql`coalesce(${nativeRunResults.createdAt}, (select min(${heartbeatRunEvents.createdAt})
    from ${heartbeatRunEvents} where ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
    and ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId} and ${heartbeatRunEvents.eventType} = 'run.result.accepted'))`;
  const [current] = await db.select({ status: heartbeatRuns.status, resultId: nativeRunFinalizations.resultId,
    phase: nativeRunFinalizations.phase,
    ageMs: sql<number | null>`(extract(epoch from (now() - ${accepted})) * 1000)::float8` }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .leftJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId),
      eq(nativeRunResults.companyId, heartbeatRuns.companyId))).where(scope);
  return current?.status === "running" && !!current.resultId && current.phase !== "committed" &&
    current.phase !== "terminal_failure" && current.ageMs !== null && current.ageMs < ACCEPTED_RESULT_FINISH_MS;
}

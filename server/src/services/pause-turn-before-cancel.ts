import { and, eq, sql } from "drizzle-orm";
import { agents, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { parseObject } from "../adapters/utils.js";
import { AGENT_LIFECYCLE_STOP_REASON, AGENT_PAUSE_STOP_REASON } from "./governance-pause-stop.js";
import { interruptNativeTurn } from "./native-runtime/native-session-executor.js";

// Extend 0233 for manual agent pauses, not person-Stop input/draft semantics.
// The existing lifecycle worker revisits a nonterminal run; no new poller.
const PAUSE_TURN_INTERRUPT_MS = 10_000; // interruptNativeTurn's existing default.
// A person's Stop finished 3.9-4.4 s after acceptance; this ends before the finalizer's first retry.
const ACCEPTED_RESULT_FINISH_MS = 30_000;

/** True defers run cancellation while the interrupted turn commits normally. */
export async function interruptManualPauseTurn(db: Db, runId: string, reason: string): Promise<boolean> {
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
  const requestedAt = new Date().toISOString();
  const pending = (value: unknown) => {
    const at = Date.parse(String(parseObject(value).requestedAt ?? ""));
    return Number.isFinite(at) && at <= Date.now() && Date.now() - at < PAUSE_TURN_INTERRUPT_MS;
  };
  const clear = (mark: unknown) => db.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) - 'pauseTurnStop'`,
  }).where(and(scope, sql`${heartbeatRuns.resultJson}->'pauseTurnStop' = ${JSON.stringify(mark)}::jsonb`));
  // Let a result accepted under 30 s ago finish, timed from the result row, never from the mark.
  const finishing = async () => {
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
  };
  if (row.run.resultJson?.pauseTurnStop) {
    if (pending(row.run.resultJson.pauseTurnStop)) return true;
    if (await finishing()) return true;
    await clear(row.run.resultJson.pauseTurnStop);
    return false;
  }
  // Claim once across the direct route and worker, without refreshing the grace.
  const [marked] = await db.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
      jsonb_build_object('pauseTurnStop', ${JSON.stringify({ requestedAt })}::jsonb)`,
  }).where(and(scope, eq(heartbeatRuns.status, "running"), sql`${heartbeatRuns.resultJson}->'pauseTurnStop' is null`))
    .returning({ id: heartbeatRuns.id });
  if (!marked) {
    const [current] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(scope);
    return pending(current?.result?.pauseTurnStop);
  }
  const outcome = await interruptNativeTurn({ runId, reason: "person_stop", timeoutMs: PAUSE_TURN_INTERRUPT_MS }).catch(() => null);
  if (outcome && outcome !== "no_turn") return true;
  // No live turn, rejected interrupt or timeout: the old run-cancel road, unless a result is finishing.
  await clear({ requestedAt });
  return finishing();
}

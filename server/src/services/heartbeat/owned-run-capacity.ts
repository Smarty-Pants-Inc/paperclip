import { and, count, eq, ne, or, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { processMayOwnRuns } from "../server-process-role.js";
import { memberOwnAgentSql } from "./run-slot-admission.js";

export function maxOwnedRunningRuns(): number | null {
  const raw = process.env.PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS;
  if (raw === undefined) return null;
  const max = Number(raw);
  if (!/^[1-9]\d*$/.test(raw) || !Number.isSafeInteger(max) || max > 2_147_483_647) {
    throw new Error("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS must be a positive integer or be left unset");
  }
  // A run refused for capacity waits for the queued-run dispatch worker, which only the scheduler registers.
  if (process.env.HEARTBEAT_SCHEDULER_ENABLED === "false" && processMayOwnRuns())
    throw new Error("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS requires the heartbeat scheduler; enable it or unset the limit.");
  return max;
}

/**
 * Number of running runs owned by one controller boot, using the same
 * ownership rules as processRunDispatch.atCapacity. `excludeRunId` omits a
 * claim's own run so a second ownership stamp of that same run does not count
 * it twice.
 */
export async function countOwnedRunningRuns(
  db: Pick<Db, "select">,
  controllerBootId: string,
  excludeRunId?: string,
): Promise<number> {
  const [row] = await db.select({ owned: count() }).from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(heartbeatRuns.runtimeMode, "native")))
    // A member's own agent's runs do not count toward the limit (memberOwnAgentSql).
    .where(and(sql`${heartbeatRuns.status} = 'running'`,
      sql`not ${memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId)}`,
      ...(excludeRunId ? [ne(heartbeatRuns.id, excludeRunId)] : []),
      or(
        and(eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.controllerBootId, controllerBootId)),
        and(eq(heartbeatRuns.runtimeMode, "native"), sql`coalesce(${nativeRunFinalizations.controllerBootId},
          ${heartbeatRuns.controllerProcess}->>'bootId') = ${controllerBootId}`),
      )));
  return Number(row?.owned ?? 0);
}

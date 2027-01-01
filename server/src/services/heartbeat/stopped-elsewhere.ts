import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { runningProcesses } from "../../adapters/index.js";
import { buildHeartbeatRunStatusLiveEventPayload } from "../heartbeat-run-status-payload.js";
import { legacyControllerBootId } from "../legacy-controller-lease.js";
import { publishLiveEvent } from "../live-events.js";
import { hasStoppedLocalProcessTree } from "./process-settlement.js";
import { terminateHeartbeatRunProcess } from "./run-control.js";

// A Stop or Pause taken by another server cancels the run there, but only the
// server that started a direct program holds it. It may never be told: no address
// between the servers, or a lost message. Its own lease renewal is then refused.

/** Ends the program this server still holds for a run that was cancelled. */
export async function endProgramStoppedElsewhere(db: Db, run: { id: string; companyId: string }, adapterType: string) {
  const running = runningProcesses.get(run.id);
  if (!running) return;
  const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
  if (current?.status !== "cancelled") return;
  await terminateHeartbeatRunProcess({
    pid: running.child.pid,
    processGroupId: running.processGroupId,
    // As for a Stop taken here: Codex ends its tool sessions on Ctrl-C.
    signal: adapterType === "codex_local" ? "SIGINT" : undefined,
    graceMs: Math.max(1, running.graceSec) * 1000,
  });
}

/**
 * Confirms a Stop or Pause once the server that ran the program sees that
 * neither it nor its process group is left. A Stop taken here is confirmed as it
 * is recorded. One taken elsewhere is not, even when the program did end.
 */
export async function confirmStoppedProgramEnded(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  if (run.status !== "cancelled" || run.controllerBootId !== legacyControllerBootId
    || !hasStoppedLocalProcessTree(run)) return run;
  const receipt = { state: "acknowledged", acknowledgedAt: new Date().toISOString(), proof: "owner_process_ended" };
  const [confirmed] = await db.update(heartbeatRuns).set({
    resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{executionCancellation}',
      coalesce(${heartbeatRuns.resultJson}->'executionCancellation', '{}'::jsonb) || ${JSON.stringify(receipt)}::jsonb)`,
    updatedAt: new Date(),
  }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.status, "cancelled"),
    // Only a run somebody asked to stop, and not one already confirmed.
    sql`${heartbeatRuns.resultJson} ? 'cancellation'`,
    sql`coalesce(${heartbeatRuns.resultJson}->'executionCancellation'->>'state', 'requested') = 'requested'`)).returning();
  if (!confirmed) return run;
  publishLiveEvent({ companyId: confirmed.companyId, type: "heartbeat.run.status",
    payload: buildHeartbeatRunStatusLiveEventPayload(confirmed) });
  return confirmed;
}

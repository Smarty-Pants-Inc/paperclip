import { nativeRunFinalizations, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "../controller-process-identity.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { readTaskDrain } from "../task-admission.js";
import { proveOwnerGone } from "../owner-proof.js";
import { nativeControllerOwnerStamp } from "./native-owner-stamps.js";
import { notifyNativeResultCommit } from "../native-result-commit-notifications.js";
import { notifyNativeWorkspaceFinalization, releaseNativeWorkspaceFinalization } from "../native-workspace-finalization-notifications.js";
import { logger } from "../../middleware/logger.js";

// Runs whose live heartbeat in this process will export the workspace and
// commit the accepted result itself. A runner posts its result before its
// process returns, and that post wakes the recovery workers. Without this
// reservation a worker could take the run from the heartbeat that is still
// finishing it, and the run would lose its exit code, log summary and usage.
const reservedRuns = new Map<string, number>();

export function liveNativeFinalizationReserved(runId: string): boolean {
  return reservedRuns.has(runId);
}

export const nativeFinalizationControllerColumns = {
  controllerBootId: nativeRunFinalizations.controllerBootId,
  controllerHostHash: nativeRunFinalizations.controllerHostHash,
  controllerPid: nativeRunFinalizations.controllerPid,
  controllerProcessStartedAt: nativeRunFinalizations.controllerProcessStartedAt,
  updatedAt: nativeRunFinalizations.updatedAt,
};

/** Whether another boot's controller is alive (its lease, lease grace or live PID) and so still finishes
 * this run. An owner this process cannot verify is not held here: as with one process, the copyback
 * receipt proof, its board confirmation and the coordinator lease decide it. */
export async function foreignNativeFinalizationControllerHeld(row: Partial<Pick<typeof nativeRunFinalizations.$inferSelect,
  keyof typeof nativeFinalizationControllerColumns>>): Promise<boolean> {
  const { controllerBootId, controllerPid, controllerProcessStartedAt, updatedAt } = row;
  if (!crossProcessWorkEnabled() || !controllerBootId || controllerBootId === currentControllerBootId()) return false;
  if (!updatedAt || controllerPid === undefined || controllerProcessStartedAt === undefined) return true;
  const stamp = nativeControllerOwnerStamp({ ...row, controllerBootId, controllerPid, controllerProcessStartedAt }, "native_finalization");
  const proof = await proveOwnerGone({ ...stamp, touchedAt: updatedAt.toISOString() });
  return proof.verdict === "alive";
}

/** Fork: a drained server starts nothing, but it still finishes its own turns: while it lives, every other
 * server leaves them to it. It takes nobody else's, also not those of a server that has gone. */
export function nativeFinalizationLeftToOthers(row: Partial<Pick<typeof nativeRunFinalizations.$inferSelect, "controllerBootId">>): boolean {
  return readTaskDrain(new Date()) !== null && row.controllerBootId !== currentControllerBootId();
}

/**
 * Hold a run for its live heartbeat. The returned release never throws. It
 * wakes the workers for this run, so they resume anything the heartbeat left
 * unfinished; the result worker also rechecks a reserved run on its own. A
 * crashed process loses the reservation, and startup recovery takes over.
 */
export function reserveLiveNativeFinalization(db: Db, scope: { companyId: string; runId: string; issueId?: string }) {
  reservedRuns.set(scope.runId, (reservedRuns.get(scope.runId) ?? 0) + 1);
  let released = false;
  return async () => {
    if (released) return;
    released = true;
    const remaining = (reservedRuns.get(scope.runId) ?? 1) - 1;
    if (remaining > 0) reservedRuns.set(scope.runId, remaining);
    else reservedRuns.delete(scope.runId);
    if (remaining > 0) return;
    try {
      await db.transaction(async (tx) => {
        await notifyNativeWorkspaceFinalization(tx, scope);
        await notifyNativeResultCommit(tx, scope);
      });
    } catch (error) {
      // Startup and periodic discovery still find the run.
      logger.warn({ err: error, runId: scope.runId }, "native finalization workers could not be woken after the live heartbeat");
    }
    try {
      releaseNativeWorkspaceFinalization(db, scope);
    } catch (error) {
      logger.warn({ err: error, runId: scope.runId }, "native workspace finalization could not be woken after the live heartbeat");
    }
  };
}

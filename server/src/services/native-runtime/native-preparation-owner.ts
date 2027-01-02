import { and, eq, isNotNull, isNull, type SQL } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { CONTROLLER_LEASE_RENEW_MS, proveControllerInstance } from "../controller-instance-lease.js";
import { currentControllerBootId, readControllerProcess } from "../controller-process-identity.js";
import { LEGACY_LIVE_OWNER_SETTLE_GRACE_MS } from "../legacy-controller-lease.js";
import { proveOwnerGone } from "../owner-proof.js";
import { RUN_ACTIVITY_TOUCH_INTERVAL_MS } from "../run-activity-clock.js";
import { preparingControllerOwnerStamp } from "./native-owner-stamps.js";

type Run = typeof heartbeatRuns.$inferSelect;

export function selectUnreleasedNativePreparation(
  db: Pick<Db, "select">,
  run: Pick<Run, "id" | "companyId">,
  bootId: string | SQL,
) {
  return db.select({ expiresAt: controllerInstances.leaseExpiresAt })
    .from(nativeRunFinalizations)
    .leftJoin(controllerInstances, eq(controllerInstances.bootId, bootId))
    .where(and(
      eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId),
      eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
      isNull(nativeRunFinalizations.controllerBootId), isNull(nativeRunFinalizations.leaseOwner),
      typeof bootId === "string" ? undefined : isNotNull(bootId),
      isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt),
    ));
}

export function nativePreparationClaimBootId(run: Pick<Run, "runtimeMode" | "status" | "controllerProcess">): string | null {
  if (run.runtimeMode !== "native" || run.status !== "running") return null;
  return readControllerProcess(run.controllerProcess)?.bootId ?? null;
}

export async function nativePreparationRetryAt(
  db: Db,
  run: Pick<Run, "id" | "companyId" | "runtimeMode" | "status" | "controllerProcess" | "nativePhaseUpdatedAt" | "updatedAt">,
  bootId = nativePreparationClaimBootId(run),
): Promise<Date | null> {
  if (!bootId) return null;
  const [preparation] = await selectUnreleasedNativePreparation(db, run, bootId);
  if (!preparation) return null;
  const state = await proveControllerInstance(db, bootId, run.nativePhaseUpdatedAt ?? run.updatedAt);
  if (state === "stopped" || state === "fenced") return null;
  const now = Date.now();
  return preparation.expiresAt && preparation.expiresAt.getTime() > now ? preparation.expiresAt : new Date(now + CONTROLLER_LEASE_RENEW_MS);
}

/**
 * Fork: servers that do not share their work serve together during every upgrade. Until the executor claims a native
 * run, the run carries the PID of the turn before, which says nothing about this one. As in the sweep of active runs,
 * the recorded server process proves its owner alive, for as long as that owner may take to claim it.
 */
export async function nativePreparationHeldByPeerUntil(
  db: Pick<Db, "select">,
  run: Pick<Run, "id" | "companyId" | "runtimeMode" | "status" | "controllerProcess" | "nativePhaseUpdatedAt" | "updatedAt">,
): Promise<Date | null> {
  const bootId = nativePreparationClaimBootId(run), owner = readControllerProcess(run.controllerProcess);
  if (!bootId || !owner || bootId === currentControllerBootId()) return null;
  // updated_at trails the run's output by up to RUN_ACTIVITY_TOUCH_INTERVAL_MS (run-activity-clock.ts).
  const claimBy = (run.nativePhaseUpdatedAt?.getTime() ?? run.updatedAt.getTime() + RUN_ACTIVITY_TOUCH_INTERVAL_MS) + LEGACY_LIVE_OWNER_SETTLE_GRACE_MS;
  const now = Date.now();
  if (claimBy <= now || !(await selectUnreleasedNativePreparation(db, run, bootId))[0]) return null;
  return (await proveOwnerGone(preparingControllerOwnerStamp(owner))).verdict === "alive"
    ? new Date(Math.min(claimBy, now + CONTROLLER_LEASE_RENEW_MS)) : null;
}

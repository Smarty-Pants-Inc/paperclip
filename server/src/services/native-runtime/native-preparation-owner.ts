import { and, eq, isNotNull, isNull, type SQL } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { CONTROLLER_LEASE_RENEW_MS, proveControllerInstance } from "../controller-instance-lease.js";
import { readControllerProcess } from "../controller-process-identity.js";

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

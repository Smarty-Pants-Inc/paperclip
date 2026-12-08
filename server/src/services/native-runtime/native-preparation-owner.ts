import { and, eq, gt, isNull, sql, type SQL } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { readControllerProcess } from "../controller-process-identity.js";

type Run = typeof heartbeatRuns.$inferSelect;

export function selectLiveNativePreparationController(
  db: Pick<Db, "select">,
  run: Pick<Run, "id" | "companyId">,
  bootId: string | SQL,
) {
  return db.select({ expiresAt: controllerInstances.leaseExpiresAt })
    .from(nativeRunFinalizations)
    .innerJoin(controllerInstances, eq(controllerInstances.bootId, bootId))
    .where(and(
      eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId),
      eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
      isNull(nativeRunFinalizations.controllerBootId), isNull(nativeRunFinalizations.leaseOwner),
      isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt),
      gt(controllerInstances.leaseExpiresAt, sql`clock_timestamp()`),
    ));
}

export function nativePreparationClaimBootId(run: Run): string | null {
  if (run.runtimeMode !== "native" || run.status !== "running") return null;
  return readControllerProcess(run.controllerProcess)?.bootId ?? null;
}

export async function liveNativePreparationControllerExpiresAt(db: Pick<Db, "select">, run: Run): Promise<Date | null> {
  const bootId = nativePreparationClaimBootId(run);
  if (!bootId) return null;
  const [owner] = await selectLiveNativePreparationController(db, run, bootId);
  return owner?.expiresAt ?? null;
}

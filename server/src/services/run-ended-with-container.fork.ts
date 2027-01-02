import { eq, sql } from "drizzle-orm";
import { controllerInstances, type Db, type heartbeatRuns } from "@paperclipai/db";
import { effectiveControllerLeaseFenceGraceMs, effectiveControllerLeaseTtlMs } from "./controller-instance-lease.js";
import { UNKNOWN_PROCESS_SPACE } from "./controller-process-identity.js";
import { LEGACY_CONTROLLER_LEASE_MS, legacyControllerOwnerStamp } from "./legacy-controller-lease.js";
import { proveOwnerGone, type OwnerProof } from "./owner-proof.js";

/**
 * Fork: a run's child process that this server can't look up, because it ran in another container. It is gone when the
 * server that started it is gone, if that server's end took the whole container along (`endsProcessSpace`) and the child
 * ran in there. "ending": that server may still be on its way out, so look again soon. Null: nothing is proven.
 */
export async function runEndedWithContainer(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "processHostHash" | "controllerBootId" | "controllerProcess" | "controllerLeaseExpiresAt">): Promise<OwnerProof | "ending" | null> {
  const server = legacyControllerOwnerStamp(run);
  if (!server?.bootId || run.controllerProcess?.endsProcessSpace !== true
    || server.processSpace === UNKNOWN_PROCESS_SPACE || server.processSpace !== run.processHostHash) return null;
  // Each renewal of the run's lease sets its end this much later, so this is the server's last sign of life on the run.
  const touchedAt = run.controllerLeaseExpiresAt
    && new Date(run.controllerLeaseExpiresAt.getTime() - LEGACY_CONTROLLER_LEASE_MS).toISOString();
  const proof = await proveOwnerGone({ ...server, touchedAt });
  if (proof.reason === "controller_lease_grace") return "ending";
  if (proof.verdict !== "gone") return null;
  if (proof.reason === "controller_stopped") {
    // A server writes this down shortly before its process ends.
    const [stopped] = await db.select({ ending: sql<boolean>`${controllerInstances.stoppedAt}
      > now() - ${`${effectiveControllerLeaseTtlMs() + effectiveControllerLeaseFenceGraceMs()} milliseconds`}::interval` })
      .from(controllerInstances).where(eq(controllerInstances.bootId, server.bootId));
    if (stopped?.ending) return "ending";
  }
  return proof;
}

import { and, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { UPLOAD_FAILED } from "./native-harness-backup-storage.js";

type Candidate = Pick<typeof nativeHarnessBackups.$inferSelect, "companyId" | "scopeDigest" | "runId" | "status" | "updatedAt" | "manifestSha256">;

/** For reporting only: an unused backup may still contain the only copy of a turn. */
export async function isObsoleteNativeHarnessBackup(db: Db, candidate: Candidate, closedBefore: Date): Promise<boolean> {
  if (candidate.updatedAt >= closedBefore) return false;
  if (candidate.status === "superseded" || candidate.status === UPLOAD_FAILED) {
    const [current] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(
      eq(nativeHarnessBackups.companyId, candidate.companyId), eq(nativeHarnessBackups.scopeDigest, candidate.scopeDigest),
      eq(nativeHarnessBackups.status, "current"))).limit(1);
    if (!current) return false;
  }
  const [lease] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, candidate.companyId),
    inArray(environmentLeases.status, ["active", "released", "retained", "pending_cleanup"]),
    sql`${environmentLeases.metadata}->'nativeHarnessBackup'->>'sessionScopeSha256' = ${candidate.scopeDigest}`,
    sql`${environmentLeases.metadata}->'nativeHarnessBackup'->>'manifestSha256' = ${candidate.manifestSha256}`)).limit(1);
  if (lease) return false;
  if (candidate.status === "pending") {
    const [run] = await db.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, candidate.runId));
    if (run && (!run.finishedAt || !["succeeded", "failed", "cancelled", "interrupted", "timed_out"].includes(run.status))) return false;
    const [owner] = await db.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, candidate.runId), isNotNull(nativeRunFinalizations.leaseOwner))).limit(1);
    if (owner) return false;
  }
  return true;
}

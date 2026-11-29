import { and, eq, gt, inArray } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";

const TERMINAL_RUN_STATUSES = new Set(["succeeded", "failed", "cancelled", "timed_out", "interrupted"]);

export function nativeBackupStampIsNewer(metadata: Record<string, unknown> | null, completedAt: string): boolean {
  const stamp = metadata?.nativeHarnessBackup as { completedAt?: unknown } | null | undefined;
  return typeof stamp?.completedAt === "string" && Date.parse(stamp.completedAt) > Date.parse(completedAt);
}

/**
 * Smarty seam (aws1, 2026-11-28). A run that reuses a held runner gets its own lease row for the
 * same sandbox, but a save stamps only the row of the run that launched the runner. The restore
 * roads read the sandbox's TIP row (the one with no reusableLeaseSuccessor), so a held, reused
 * conversation could not come back after a box loss, an environment edit or a move.
 *
 * Returns the tip row that should carry the same stamp, or logs a reason and returns null:
 * - it is the row already stamped, or not exactly one tip exists;
 * - it belongs to another company, sandbox or execution workspace;
 * - its run is still live (only a settled tip may name this copy);
 * - provider work for the session was recorded after the copy completed (the copy would rewind it);
 * - it already carries a newer backup stamp.
 */
export async function nativeBackupTipLease(db: Db, input: {
  stampedLeaseId: string; companyId: string; providerLeaseId: string; executionWorkspaceId: string | null;
  normalizedSessionId: string; completedAt: string; currentRunId: string;
}): Promise<typeof environmentLeases.$inferSelect | null> {
  const skip = (reason: string, leaseId = input.stampedLeaseId) => {
    logger.info({ leaseId, runId: input.currentRunId, reason }, "native harness backup tip stamp skipped");
    return null;
  };
  const rows = await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.providerLeaseId, input.providerLeaseId)));
  const tips = rows.filter(row => !Object.hasOwn(row.metadata ?? {}, "reusableLeaseSuccessor"));
  if (tips.length !== 1) return skip("not_exactly_one_tip");
  const tip = tips[0]!;
  if (tip.id === input.stampedLeaseId) return skip("already_stamped", tip.id);
  if (tip.companyId !== input.companyId || tip.providerLeaseId !== input.providerLeaseId) return skip("identity_mismatch", tip.id);
  if (!input.executionWorkspaceId || tip.executionWorkspaceId !== input.executionWorkspaceId) return skip("workspace_mismatch", tip.id);
  if (tip.heartbeatRunId && tip.heartbeatRunId !== input.currentRunId) {
    const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, tip.heartbeatRunId))).limit(1);
    if (!run || !TERMINAL_RUN_STATUSES.has(run.status)) return skip("tip_run_not_terminal", tip.id);
  }
  const completedAt = new Date(input.completedAt);
  if (!Number.isFinite(completedAt.getTime())) return skip("invalid_completed_at", tip.id);
  if (nativeBackupStampIsNewer(tip.metadata, input.completedAt)) return skip("newer_backup_stamp", tip.id);
  const later = await db.select({ runId: heartbeatRunEvents.runId }).from(heartbeatRunEvents)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId))
    .where(and(
      eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
      inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES]),
      gt(heartbeatRunEvents.createdAt, completedAt),
    )).limit(1);
  return later.length ? skip("later_provider_work", tip.id) : tip;
}

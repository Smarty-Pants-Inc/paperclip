import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { and, eq, gt, inArray, ne } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { NativeProviderStateIncompatibleError, type NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { logger } from "../../middleware/logger.js";
import type { NativeRunTrace } from "./native-run-trace.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES, nativeHarnessBackupManifestSha256 } from "./native-retired-backup-source.js";

export const NATIVE_HARNESS_BACKUP_REWIND_REFUSED = "runner_harness_backup_rewind_refused";
export const NATIVE_HARNESS_BACKUP_SESSION_REFUSED = "runner_harness_backup_session_mismatch";

/**
 * A verified copy is not necessarily current. Any provider work after its stamp
 * makes restoring it a rewind. Replacement checks include every run, including
 * a retry of the restoring run; only the existing retired-source rule excludes
 * its own current run.
 */
type NativeHarnessBackupWorkProofInput = {
  companyId: string; normalizedSessionId: string; completedAt: string; currentRunId?: string;
};

export async function nativeHarnessBackupRestoreProof(db: Db, input: NativeHarnessBackupWorkProofInput): Promise<{
  verdict: "passed" | "refused"; laterEventId: number | null;
}> {
  if (!input.normalizedSessionId || !Number.isFinite(Date.parse(input.completedAt))) return { verdict: "refused", laterEventId: null };
  const later = await db.select({ eventId: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId))
    .where(and(
      eq(heartbeatRunEvents.companyId, input.companyId),
      eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
      input.currentRunId ? ne(heartbeatRuns.id, input.currentRunId) : undefined,
      inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES]),
      gt(heartbeatRunEvents.createdAt, new Date(input.completedAt)),
    )).limit(1);
  return later.length ? { verdict: "refused", laterEventId: later[0]!.eventId } : { verdict: "passed", laterEventId: null };
}

export async function nativeHarnessBackupHasNoLaterProviderWork(db: Db, input: NativeHarnessBackupWorkProofInput): Promise<boolean> {
  return (await nativeHarnessBackupRestoreProof(db, input)).verdict === "passed";
}

/** Before replacement creation/retirement or road 1's immediate destroy. */
export async function assertNativeReplacementBackupCurrent(db: Db, input: {
  companyId: string; runId: string | null; sourceRunId: string | null; stamp: unknown; providerLeaseId: string;
}): Promise<void> {
  const stamp = readNativeHarnessBackupStamp(input.stamp, input.providerLeaseId);
  const [owner] = input.sourceRunId ? await db.select({ sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.sourceRunId))).limit(1) : [];
  const sameSession = Boolean(stamp && owner?.sessionId && stamp.normalizedSessionId === owner.sessionId);
  const reason = sameSession ? NATIVE_HARNESS_BACKUP_REWIND_REFUSED : NATIVE_HARNESS_BACKUP_SESSION_REFUSED;
  const proof = stamp && sameSession ? await nativeHarnessBackupRestoreProof(db, {
    companyId: input.companyId, normalizedSessionId: stamp.normalizedSessionId, completedAt: stamp.completedAt,
  }) : { verdict: "refused", laterEventId: null };
  if (proof.verdict === "passed") return;
  const error = new NativeProviderStateIncompatibleError(reason);
  logger.warn({ runId: input.runId, sourceRunId: input.sourceRunId, errorCode: error.code, backupId: stamp?.manifestSha256,
    backupCompletedAt: stamp?.completedAt, guardVerdict: proof.verdict, laterEventId: proof.laterEventId,
    refusalReason: sameSession ? "later_provider_event" : "source_session_mismatch" }, reason);
  throw error;
}

/** One admission closure per executor: a repeated recovery logs one refusal. */
export function createNativeHarnessBackupRestoreGuard(input: {
  db: Db; execution: NativeExecutionInput; trace?: Pick<NativeRunTrace, "record">;
  onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void>;
}) {
  let refusal: InstanceType<typeof NativeProviderStateIncompatibleError> | null = null;
  return async (backup: { root: string; manifest: { normalizedSessionId: string; completedAt: string } }, replacement: boolean
  ): Promise<Record<string, string | number | boolean>> => {
    if (refusal) throw refusal;
    // Bind the id to the manifest that the verifier actually selected, not a
    // lease stamp or a hard-coded current directory. A changed copy fails closed.
    const bytes = readFileSync(resolve(backup.root, "manifest.json"));
    if (!isDeepStrictEqual(JSON.parse(bytes.toString("utf8")), backup.manifest)) throw new Error("runner_harness_backup_manifest_changed");
    const provenance: Record<string, string | number | boolean> = {
      backupId: nativeHarnessBackupManifestSha256(bytes), backupCompletedAt: backup.manifest.completedAt,
    };
    if (!replacement) return provenance;
    const proof = await nativeHarnessBackupRestoreProof(input.db, {
      companyId: input.execution.binding.companyId, normalizedSessionId: backup.manifest.normalizedSessionId,
      completedAt: backup.manifest.completedAt,
    });
    provenance.guardVerdict = proof.verdict;
    if (proof.laterEventId !== null) provenance.laterEventId = proof.laterEventId;
    if (proof.verdict === "passed") return provenance;
    refusal = new NativeProviderStateIncompatibleError(NATIVE_HARNESS_BACKUP_REWIND_REFUSED);
    const now = Date.now();
    try { await input.trace?.record({ name: "harness_state.failover_restore", startedAtMs: now, endedAtMs: now, outcome: "failed",
      attributes: { provider: input.execution.provider.kind, harness: input.execution.session.driverKind,
        lifecycleMode: input.execution.session.lifecyclePolicy.mode, stateSource: "verified_failover_backup",
        bytesTransferred: 0, ...provenance } }); } catch {}
    if (input.onLog) {
      try { await input.onLog("stderr", `[paperclip-runner] ${NATIVE_HARNESS_BACKUP_REWIND_REFUSED}: saved conversation kept; replacement refused\n`); } catch {}
    } else logger.warn({ runId: input.execution.binding.runId, errorCode: refusal.code, ...provenance }, NATIVE_HARNESS_BACKUP_REWIND_REFUSED);
    throw refusal;
  };
}


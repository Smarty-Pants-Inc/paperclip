import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { createReadStream, createWriteStream, lstatSync } from "node:fs";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import os from "node:os";
import { pipeline } from "node:stream/promises";
import { Readable, Transform } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { NATIVE_HARNESS_OBJECT_SCHEMA, aad, assertNativeHarnessPlaintext, createNativeHarnessObjectDecipher, digest, fail, receiveObject,
  reference, unwrapNativeHarnessObjectKey, type NativeHarnessObjectBinding, type NativeHarnessObjectReference } from "./native-harness-object.js";
import { and, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import type { StorageService } from "../../storage/types.js";
import { lockNativeRunnerCheckpointOwner, validateNativeRunnerCheckpointOwner, type NativeRunnerCheckpointFenceOwner } from "./native-runner-checkpoint.js";
import { loadConfig } from "../../config.js";
import { logger } from "../../middleware/logger.js";
import { getStorageService } from "../../storage/index.js";
import { storageOutageWaitFor, waitOutStorageOutages } from "../../storage/storage-unavailable.js";
import { observeStorageProgress } from "../../storage/request-stats.js";
import { encryptFileOffThread } from "../../storage/file-crypto-pool.js";
import { nativeHarnessBackupIsWhole, readNativeHarnessBackupStamp, verifyNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { captureNativeHarnessArchive, restoreNativeHarnessArchive, MAX_NATIVE_HARNESS_OBJECT_BYTES } from "./native-harness-backup-archive.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { hasRemoteTerminationReceipt, resolveRemoteTerminationLease } from "../remote-execution-termination.js";
import { offlineMigrationExecutionWhere } from "../offline-migration-execution.js";
import { readNativeHarnessBackupSource } from "./native-harness-backup-source.js";
import { pinNativeProviderArtifactsForBackup, restoreNativeProviderArtifacts, retainNativeProviderArtifacts,
  type NativeProviderArtifactReceipt, type NativeProviderArtifactSource } from "./native-provider-artifacts.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import type { SettledControllerArchiveOwner } from "./native-controller-archive-source.js";
import type { SettledNativeHarnessBackupOwner } from "./native-harness-preservation-source.js";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { measureNativeCloseWait } from "./native-close-timing.js";
import { attachNativeHarnessRestoreProgress, type NativeHarnessRestoreProgress } from "./native-harness-restore-diagnostics.js";

const SCHEMA = NATIVE_HARNESS_OBJECT_SCHEMA;
type Binding = NativeHarnessObjectBinding;
type Reference = NativeHarnessObjectReference;
type Row = typeof nativeHarnessBackups.$inferSelect;
type OfflineOwner = { kind: "offline_migration"; companyId: string; issueId: string; runId: string;
  writersStopped: true; terminalFailureOnly?: true };
type InactiveSource = { root: string; manifestSha256: string; scopeDigest: string;
  normalizedSessionId: string; runnerInstanceId: string; providerLeaseId: string };
const scope = (binding: Pick<Binding, "companyId" | "scopeDigest">) => and(
  eq(nativeHarnessBackups.companyId, binding.companyId), eq(nativeHarnessBackups.scopeDigest, binding.scopeDigest));

export function durableNativeHarnessStorage(): StorageService | null {
  if (loadConfig().storageProvider === "s3") return getStorageService();
  if (process.env.PAPERCLIP_EPHEMERAL_SERVER === "true") fail("durable_storage_required");
  return null;
}

export async function verifyRecoverableNativeHarnessBackup(input: {
  db: Db; companyId: string; stamp: unknown; providerLeaseId: string;
}): Promise<boolean> {
  const stamp = readNativeHarnessBackupStamp(input.stamp, input.providerLeaseId);
  if (!stamp) return false;
  const storage = durableNativeHarnessStorage();
  if (!storage) return verifyNativeHarnessBackupStamp(stamp, input.providerLeaseId);
  const durable = await verifyDurableNativeHarnessBackup({ db: input.db, storage, companyId: input.companyId,
    scopeDigest: stamp.sessionScopeSha256, manifestSha256: stamp.manifestSha256, downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS });
  return durable || process.env.PAPERCLIP_EPHEMERAL_SERVER !== "true" && verifyNativeHarnessBackupStamp(stamp, input.providerLeaseId);
}
async function receive(storage: StorageService, ref: Reference, target?: string, signal?: AbortSignal,
  onBytes?: (byteSize: number) => void) {
  const object = await storage.getObject(ref.companyId, ref.objectKey, { signal });
  await receiveObject(object, ref, target, signal, onBytes);
}

export async function nativeHarnessBackupOwner(db: Db, input: { companyId: string; issueId: string; runId: string; bootId: string }) {
  const [row] = await db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
    eq(nativeRunFinalizations.runId, input.runId), eq(nativeRunFinalizations.controllerBootId, input.bootId)));
  if (!row || !row.leaseOwner && (row.phase !== "committed" || !row.resultId)) fail("owner_missing");
  return { ...input, authorityRunId: input.runId, leaseOwner: row!.leaseOwner, generation: row!.controllerGeneration } satisfies NativeRunnerCheckpointFenceOwner;
}
async function fence(tx: Parameters<Parameters<Db["transaction"]>[0]>[0], owner: NativeRunnerCheckpointFenceOwner | OfflineOwner | SettledControllerArchiveOwner | SettledNativeHarnessBackupOwner,
  inactiveSource?: InactiveSource, signal?: AbortSignal) {
  if (inactiveSource && "kind" in owner) fail("prestage_requires_runtime_owner");
  if ("kind" in owner && owner.kind === "settled_native_harness_backup") {
    await (await import("./native-harness-preservation-source.js")).assertSettledNativeHarnessBackupSource(tx as unknown as Db, owner, signal);
    return;
  }
  if ("kind" in owner && owner.kind === "settled_controller_archive") {
    await (await import("./native-controller-archive-source.js")).assertSettledControllerArchiveSource(tx as unknown as Db, owner);
    return;
  }
  const checkpointOwner = "kind" in owner ? null : await lockNativeRunnerCheckpointOwner(tx, owner);
  const [task] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
    lock: "issues", operation: "backup_owner_fence",
  }, () => tx.select({ executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId }).from(issues)
    .where(and(eq(issues.companyId, owner.companyId), eq(issues.id, owner.issueId))).for("share"));
  const authorityRunId = "kind" in owner ? owner.runId : owner.authorityRunId;
  if (!task) fail("owner_superseded");
  if ("kind" in owner) {
    if (!owner.writersStopped) fail("offline_writers_required");
    const [active] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(offlineMigrationExecutionWhere()).limit(1);
    if (active) fail("offline_writers_required");
    const [run] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
      lock: "heartbeat_runs", operation: "backup_offline_run",
    }, () => tx.select({ finishedAt: heartbeatRuns.finishedAt, startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt, status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, owner.runId), eq(heartbeatRuns.companyId, owner.companyId),
      eq(heartbeatRuns.nativeIssueId, owner.issueId), eq(heartbeatRuns.runtimeMode, "native"))).for("share"));
    const [coordinator] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
      lock: "native_run_finalizations", operation: "backup_offline_coordinator",
    }, () => tx.select({ leaseOwner: nativeRunFinalizations.leaseOwner,
      leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt, phase: nativeRunFinalizations.phase,
      resultId: nativeRunFinalizations.resultId, nextAttemptAt: nativeRunFinalizations.nextAttemptAt })
      .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, owner.runId)).for("share"));
    const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
    if (!run?.finishedAt || !["succeeded", "failed", "cancelled", "interrupted", "timed_out"].includes(run.status)
      || !coordinator || coordinator.leaseOwner && (!coordinator.leaseExpiresAt || coordinator.leaseExpiresAt > new Date(clock.now))) {
      fail("offline_owner_unsettled");
    }
    if (owner.terminalFailureOnly) {
      if (run.status !== "failed") fail("offline_owner_unsettled");
      if (coordinator.phase !== "terminal_failure") {
        // Evidence archival does not settle or resume this stale coordinator.
        // Lease expiry alone is insufficient: every remote writer needs its
        // exact host-owned stop receipt, recorded after execution began.
        if (coordinator.phase !== "observed" || coordinator.resultId || coordinator.nextAttemptAt
          || task.executionRunId === owner.runId) fail("offline_owner_unsettled");
        const leases = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
          lock: "environment_leases", operation: "backup_offline_leases",
        }, () => tx.select().from(environmentLeases).where(and(
          eq(environmentLeases.companyId, owner.companyId), eq(environmentLeases.heartbeatRunId, owner.runId))).for("share"));
        const stopped = await Promise.all(leases.map(lease => resolveRemoteTerminationLease(tx as unknown as Db, lease)));
        if (!stopped.length || stopped.some(lease => {
          const receipt = lease.metadata?.remoteExecutionTermination as { confirmedAt?: unknown } | undefined;
          const confirmedAt = Date.parse(String(receipt?.confirmedAt));
          return lease.issueId !== owner.issueId || !hasRemoteTerminationReceipt(lease)
            || !Number.isFinite(confirmedAt) || confirmedAt < (run.startedAt ?? run.createdAt).getTime() || confirmedAt > new Date(clock.now).getTime();
        })) fail("offline_owner_unsettled");
      }
    }
    return;
  }
  const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
  const owned = { ...checkpointOwner!, now: clock.now };
  const committed = owned.phase === "committed" && owned.resultId !== null && owned.leaseOwner === null;
  if (owner.leaseOwner === null && !committed) fail("owner_missing");
  if (task.executionRunId && task.executionRunId !== authorityRunId && !committed) fail("owner_superseded");
  await validateNativeRunnerCheckpointOwner(tx, owner, owned, false);
  if (inactiveSource) {
    if (!committed || task.executionRunId || task.checkoutRunId) fail("prestage_source_active");
    const [active] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, owner.companyId), inArray(heartbeatRuns.status, ["queued", "running"]),
      or(eq(heartbeatRuns.nativeIssueId, owner.issueId), eq(heartbeatRuns.issueId, owner.issueId),
        eq(heartbeatRuns.nativeSessionId, inactiveSource.normalizedSessionId)))).limit(1);
    if (active) fail("prestage_source_active");
    const [binding] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, owner.authorityRunId), eq(heartbeatRuns.companyId, owner.companyId),
      eq(heartbeatRuns.nativeIssueId, owner.issueId), eq(heartbeatRuns.nativeSessionId, inactiveSource.normalizedSessionId),
      eq(heartbeatRuns.runnerInstanceId, inactiveSource.runnerInstanceId), eq(heartbeatRuns.status, "succeeded"),
      isNotNull(heartbeatRuns.finishedAt)));
    const [lease] = await tx.select({ stamp: sql<unknown>`${environmentLeases.metadata}->'nativeHarnessBackup'` })
      .from(environmentLeases).where(and(eq(environmentLeases.companyId, owner.companyId),
        eq(environmentLeases.issueId, owner.issueId), eq(environmentLeases.providerLeaseId, inactiveSource.providerLeaseId),
        sql`${environmentLeases.metadata}->'nativeHarnessBackup'->>'manifestSha256' = ${inactiveSource.manifestSha256}`)).limit(1);
    const stamp = readNativeHarnessBackupStamp(lease?.stamp, inactiveSource.providerLeaseId);
    if (!binding || !stamp || stamp.sessionScopeSha256 !== inactiveSource.scopeDigest
      || stamp.normalizedSessionId !== inactiveSource.normalizedSessionId || stamp.runnerInstanceId !== inactiveSource.runnerInstanceId) {
      fail("prestage_source_changed");
    }
    const source = await readNativeHarnessBackupSource(inactiveSource.root);
    if (!source) fail("prestage_source_changed");
    const { manifestBytes: manifest, manifest: identity, state } = source;
    if (`sha256:${createHash("sha256").update(manifest).digest("hex")}` !== inactiveSource.manifestSha256
      || identity.normalizedSessionId !== stamp.normalizedSessionId || identity.runnerInstanceId !== stamp.runnerInstanceId
      || identity.sourceProviderLeaseId !== stamp.sourceProviderLeaseId || identity.completedAt !== stamp.completedAt
      || state.runId !== owner.authorityRunId || state.lifecycle !== "suspended") fail("prestage_source_changed");
  }
}

export async function assertNativeHarnessBackupOwner(db: Db, owner: NativeRunnerCheckpointFenceOwner): Promise<void> {
  await db.transaction(tx => fence(tx, owner));
}

type PersistNativeHarnessBackupInput = {
  db: Db; storage: StorageService; owner: NativeRunnerCheckpointFenceOwner | OfflineOwner | SettledControllerArchiveOwner | SettledNativeHarnessBackupOwner;
  scopeDigest: string; root: string; signal?: AbortSignal; maxArchiveBytes?: number;
  inactiveSource?: { normalizedSessionId: string; runnerInstanceId: string; providerLeaseId: string };
  providerArtifacts?: NativeProviderArtifactSource;
};

export function persistNativeHarnessBackup(input: PersistNativeHarnessBackupInput & {
  transferIdleTimeoutMs?: number; persistMaxMs?: number;
}): Promise<void> {
  return withTransferProgressDeadline({ storage: input.storage, signal: input.signal, idleTimeoutMs: input.transferIdleTimeoutMs,
    maxMs: input.persistMaxMs ?? NATIVE_HARNESS_PERSIST_MAX_MS, deadlineCode: NATIVE_HARNESS_PERSIST_DEADLINE_EXCEEDED },
  (storage, signal) => waitOutStorageOutages(() => storageOutageWaitFor("saving the provider session",
    () => persistNativeHarnessBackupOnce({ ...input, storage, signal }))));
}

async function persistNativeHarnessBackupOnce(input: PersistNativeHarnessBackupInput): Promise<void> {
  if (!/^[a-f0-9]{64}$/.test(input.scopeDigest)) fail("scope_invalid");
  if ("kind" in input.owner && input.owner.kind === "settled_native_harness_backup"
    && (input.scopeDigest !== input.owner.scopeDigest || input.root !== input.owner.root)) fail("preservation_source_changed");
  if (input.providerArtifacts) {
    if ("kind" in input.owner) fail("provider_artifacts_require_runtime_owner");
    const receipt = await retainNativeProviderArtifacts({ ...input, owner: input.owner, source: input.providerArtifacts });
    const manifestPath = join(input.root, "manifest.json");
    const manifest = JSON.parse(await readFile(manifestPath, "utf8"));
    await writeFile(manifestPath, JSON.stringify({ ...manifest, providerArtifacts: receipt }), { mode: 0o600 });
  }
  const source = input.inactiveSource ? await readNativeHarnessBackupSource(input.root) : undefined;
  if (source === null) fail("prestage_source_changed");
  const manifestBytes = source?.manifestBytes ?? await readFile(join(input.root, "manifest.json"));
  const providerArtifacts = JSON.parse(manifestBytes.toString("utf8")).providerArtifacts as NativeProviderArtifactReceipt | undefined;
  const manifestSha256 = `sha256:${createHash("sha256").update(manifestBytes).digest("hex")}`;
  if ("kind" in input.owner && input.owner.kind === "settled_native_harness_backup"
    && manifestSha256 !== input.owner.manifestSha256) fail("preservation_source_changed");
  const inactiveSource = input.inactiveSource ? { ...input.inactiveSource, root: input.root, manifestSha256, scopeDigest: input.scopeDigest } : undefined;
  const binding = { companyId: input.owner.companyId, scopeDigest: input.scopeDigest, id: randomUUID() };
  const scratch = await mkdtemp(join(os.tmpdir(), "pc-harness-upload-"));
  const key = randomBytes(32);
  const publications: ActivityPublication[] = [];
  try {
    const archive = join(scratch, "archive"), encrypted = join(scratch, "encrypted");
    await captureNativeHarnessArchive(input.root, archive, input.signal, input.maxArchiveBytes, providerArtifacts ? ["provider-artifacts"] : []);
    // One read of the private archive digests it, encrypts it and digests the
    // stored bytes, on a worker thread. The tag stays in the wrapped key record.
    const iv = randomBytes(12);
    const sealed = await encryptFileOffThread({ source: archive, target: encrypted, detachTag: true, prefix: new Uint8Array(),
      key, iv, aad: aad(binding) }, input.signal);
    if (sealed.authTag?.length !== 16) fail("seal_invalid");
    const plaintext = { sha256: sealed.plaintextSha256, byteSize: sealed.plaintextBytes };
    const ref: Reference = { schema: SCHEMA, ...binding, manifestSha256, ...(providerArtifacts ? { providerArtifacts } : {}),
      objectKey: `${binding.companyId}/native-harness-backups/${binding.scopeDigest}/${binding.id}.pchn`,
      sha256: sealed.sha256, byteSize: sealed.byteSize,
      material: createLocalEncryptedCipher("write").encrypt(JSON.stringify({ schema: SCHEMA, ...binding,
        key: key.toString("base64"), iv: iv.toString("base64"), tag: Buffer.from(sealed.authTag!).toString("base64"), plaintext })) };
    if (ref.byteSize > MAX_NATIVE_HARNESS_OBJECT_BYTES) fail("size_limit_exceeded");
    await input.db.transaction(async tx => {
      await fence(tx, input.owner, inactiveSource, input.signal);
      await tx.insert(nativeHarnessBackups).values({ ...binding, issueId: input.owner.issueId, runId: input.owner.runId,
        manifestSha256, reference: ref });
      if (providerArtifacts) await pinNativeProviderArtifactsForBackup(tx, { companyId: input.owner.companyId,
        runId: input.owner.runId, backupId: binding.id, receipt: providerArtifacts });
    });
    await input.storage.putFile({ companyId: ref.companyId, namespace: "native-harness-backups", objectKey: ref.objectKey,
      originalFilename: null, contentType: "application/octet-stream", body: createReadStream(encrypted),
      // The file source lets a request-rate limit (503 SlowDown) or a dropped
      // connection resend the upload; a stream body can be sent only once.
      byteSize: ref.byteSize, sha256: ref.sha256, sourceFile: encrypted, signal: input.signal });
    await receive(input.storage, ref, undefined, input.signal);
    await input.db.transaction(async tx => {
      await fence(tx, input.owner, inactiveSource, input.signal);
      await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
        lock: "native_harness_backups_advisory", operation: "backup_publication",
      }, () => tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`${ref.companyId}:${ref.scopeDigest}`}, 0))`));
      const [pending] = await measureNativeCloseWait("warm_close.checkpoint.row_lock", {
        lock: "native_harness_backups", operation: "backup_publication",
      }, () => tx.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
        .where(eq(nativeHarnessBackups.id, ref.id)).for("update"));
      if (pending?.status !== "pending") fail("publication_retired");
      const [successor] = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
        .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeHarnessBackups.runId)).where(and(scope(ref),
          eq(nativeHarnessBackups.status, "current"), sql`${nativeHarnessBackups.runId} <> ${input.owner.runId}::uuid`,
          sql`${heartbeatRuns.createdAt} >= (select created_at from heartbeat_runs where id = ${input.owner.runId}::uuid)`)).limit(1);
      if (successor) fail("owner_superseded");
      await fence(tx, input.owner, inactiveSource, input.signal);
      if ("kind" in input.owner && input.owner.kind === "settled_controller_archive" && input.owner.filesystemIndependence) {
        const [existing] = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(scope(ref),
          eq(nativeHarnessBackups.runId, input.owner.runId), eq(nativeHarnessBackups.manifestSha256, manifestSha256),
          eq(nativeHarnessBackups.status, "current"))).limit(1);
        if (existing) {
          await tx.update(nativeHarnessBackups).set({ status: "superseded", updatedAt: new Date() })
            .where(and(eq(nativeHarnessBackups.id, ref.id), eq(nativeHarnessBackups.status, "pending")));
          return;
        }
      }
      await tx.update(nativeHarnessBackups).set({ status: "superseded", updatedAt: new Date() })
        .where(and(scope(ref), eq(nativeHarnessBackups.status, "current")));
      await tx.update(nativeHarnessBackups).set({ status: "current", updatedAt: new Date() })
        .where(and(eq(nativeHarnessBackups.id, ref.id), eq(nativeHarnessBackups.status, "pending")));
      if ("kind" in input.owner && input.owner.kind === "settled_native_harness_backup") {
        await logActivity(tx as unknown as Db, { companyId: input.owner.companyId, actorType: "system", actorId: "native-harness-preservation",
          action: "native_harness_backup_preserved", entityType: "heartbeat_run", entityId: input.owner.runId,
          agentId: input.owner.agentId, runId: input.owner.runId,
          details: { scopeDigest: ref.scopeDigest, manifestSha256, backupId: ref.id, originalFilesRetained: true } }, publications);
      }
      if ("kind" in input.owner && input.owner.kind === "settled_controller_archive" && input.owner.filesystemIndependence) {
        await logActivity(tx as unknown as Db, { companyId: input.owner.companyId, actorType: "system", actorId: "native-harness-preservation",
          action: "native_controller_source_evidence_preserved", entityType: "heartbeat_run", entityId: input.owner.runId,
          agentId: input.owner.agentId, runId: input.owner.runId, details: { scopeDigest: ref.scopeDigest, manifestSha256,
            backupId: ref.id, sourceCapabilityFingerprint: input.owner.filesystemIndependence.source.fingerprint } }, publications);
      }
    });
    for (const publication of publications) publishActivity(publication);
  } finally { key.fill(0); await removeNativeHarnessBackup(scratch); }
}

/** How long a durable read may go without progress. */
export const NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS = 300_000;
/** How long a durable write may go without progress. */
export const NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS = 300_000;
/** Outer bound for one whole restore or verification, including local steps. */
export const NATIVE_HARNESS_RESTORE_MAX_MS = 30 * 60_000;
/** Outer bound for one whole backup, including capture, encryption and read-back. */
export const NATIVE_HARNESS_PERSIST_MAX_MS = 30 * 60_000;
export const NATIVE_HARNESS_DOWNLOAD_STALLED = "native_harness_storage_download_stalled";
export const NATIVE_HARNESS_UPLOAD_STALLED = "native_harness_storage_upload_stalled";
export const NATIVE_HARNESS_RESTORE_DEADLINE_EXCEEDED = "native_harness_storage_restore_deadline_exceeded";
/** Fork: how often one restore starts over because a newer save landed while it was downloading. */
const NATIVE_HARNESS_RESTORE_TRIES = 3;
/** Fork: the pause between two tries to get the lock under which a save becomes current. A save holds it for milliseconds. */
const PUBLICATION_LOCK_RETRY_MS = 50;
export const NATIVE_HARNESS_PERSIST_DEADLINE_EXCEEDED = "native_harness_storage_persist_deadline_exceeded";

async function withDownloadProgressDeadline<T>(
  input: { storage: StorageService; signal?: AbortSignal; downloadIdleTimeoutMs?: number; restoreMaxMs?: number },
  run: (storage: StorageService, signal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  return withTransferProgressDeadline({ storage: input.storage, signal: input.signal, idleTimeoutMs: input.downloadIdleTimeoutMs,
    maxMs: input.restoreMaxMs ?? Math.max(input.downloadIdleTimeoutMs ?? 0, NATIVE_HARNESS_RESTORE_MAX_MS),
    deadlineCode: NATIVE_HARNESS_RESTORE_DEADLINE_EXCEEDED }, run);
}

/**
 * Bound each durable read and write by inactivity, not by a short total time.
 * A large or slow backup keeps moving while the store makes progress; a
 * transfer that makes none for the idle window aborts the whole operation with
 * a named error. A generous outer bound keeps a hung local step diagnosable.
 * Caller cancellation (Stop) keeps its own reason.
 */
async function withTransferProgressDeadline<T>(
  input: { storage: StorageService; signal?: AbortSignal; idleTimeoutMs?: number; maxMs: number; deadlineCode: string },
  run: (storage: StorageService, signal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  const idleMs = input.idleTimeoutMs;
  if (idleMs === undefined) return run(input.storage, input.signal);
  if (!Number.isSafeInteger(idleMs) || idleMs <= 0) throw new Error("native_harness_storage_idle_timeout_invalid");
  const stall = new AbortController();
  const outer = setTimeout(() => stall.abort(new Error(input.deadlineCode)), input.maxMs);
  outer.unref?.();
  const signal = input.signal ? AbortSignal.any([input.signal, stall.signal]) : stall.signal;
  const base = input.storage;
  const idleTimer = (code: string) => {
    let timer: NodeJS.Timeout | undefined;
    const disarm = () => { if (timer) clearTimeout(timer); timer = undefined; };
    const arm = () => {
      disarm();
      timer = setTimeout(() => stall.abort(new Error(code)), idleMs);
      timer.unref?.();
    };
    return { arm, disarm };
  };
  const getObject: StorageService["getObject"] = async (companyId, objectKey, options) => {
    const { arm, disarm } = idleTimer(NATIVE_HARNESS_DOWNLOAD_STALLED);
    arm();
    let object: Awaited<ReturnType<StorageService["getObject"]>>;
    try {
      object = await base.getObject(companyId, objectKey, {
        ...options, signal: options?.signal ? AbortSignal.any([options.signal, signal]) : signal });
    } catch (error) { disarm(); throw error; }
    arm();
    // Chunks pass through as the consumer reads them, so a read is idle when
    // neither the store nor the local writer makes progress.
    const observed = new Transform({
      transform(bytes, _encoding, callback) { arm(); callback(null, bytes); },
      flush(callback) { disarm(); callback(); },
    });
    observed.once("close", disarm);
    pipeline(object.stream, observed, { signal }).catch(() => disarm());
    return { ...object, stream: observed };
  };
  const putFile: StorageService["putFile"] = async request => {
    const { arm, disarm } = idleTimer(NATIVE_HARNESS_UPLOAD_STALLED);
    const withSignal = { signal: request.signal ? AbortSignal.any([request.signal, signal]) : signal };
    arm();
    try {
      // A provider that sends the file source itself (S3) never reads the
      // stream; each request the store answers, part it takes or resend it
      // waits for renews the window instead. After the last of them the window
      // stays armed until the store answers, so a write that never completes
      // is named too.
      return await observeStorageProgress(arm, async () => {
        if (!(request.body instanceof Readable)) return base.putFile({ ...request, ...withSignal });
        // A provider that reads the stream renews the window with each chunk it takes.
        const observed = new Transform({ transform(bytes, _encoding, callback) { arm(); callback(null, bytes); } });
        pipeline(request.body, observed, { signal }).catch(() => undefined);
        return base.putFile({ ...request, body: observed, ...withSignal } as typeof request);
      });
    } finally { disarm(); }
  };
  // Forward every other member to the real service so its own state stays intact.
  const storage = new Proxy(base, {
    get(target, property) {
      if (property === "getObject") return getObject;
      if (property === "putFile") return putFile;
      const value = Reflect.get(target, property, target) as unknown;
      return typeof value === "function" ? (value as (...args: unknown[]) => unknown).bind(target) : value;
    },
  });
  try {
    return await run(storage, signal);
  } catch (error) {
    if (stall.signal.aborted && !input.signal?.aborted) throw stall.signal.reason;
    throw error;
  } finally { clearTimeout(outer); }
}

export interface NativeHarnessRestoreTimings {
  byteSize: number; downloadMs: number; checkMs: number; unpackMs: number; providerArtifactsMs: number; publishMs: number;
}

export async function restoreDurableNativeHarnessBackup(input: {
  db: Db; storage: StorageService; companyId: string; scopeDigest: string;
  backupRoot: string; signal?: AbortSignal; downloadIdleTimeoutMs?: number; restoreMaxMs?: number; replaceLocal?: boolean;
  onRestored?: (timings: NativeHarnessRestoreTimings) => void;
}): Promise<boolean> {
  const progress: NativeHarnessRestoreProgress = { phase: "lookup", receivedBytes: 0, byteSize: null };
  // A step that ignores the abort can finish and let the restore move on before
  // it next checks the signal, so keep the step that was running when it fired.
  let atAbort: NativeHarnessRestoreProgress | undefined;
  try {
    return await withDownloadProgressDeadline(input, async (storage, signal) => {
      if (signal?.aborted) atAbort = { ...progress };
      else signal?.addEventListener("abort", () => { atAbort = { ...progress }; }, { once: true });
      for (let tries = 1; ; tries++) {
        signal?.throwIfAborted();
        const restored = await restoreCurrentNativeHarnessBackup({ ...input, storage, signal, progress });
        if (restored !== "superseded") return restored;
        // Fork: only another save that landed meanwhile leads here, and the one deadline covers every try.
        if (tries === NATIVE_HARNESS_RESTORE_TRIES) fail("restore_overtaken");
        logger.warn({ companyId: input.companyId, scopeDigest: input.scopeDigest, receivedBytes: progress.receivedBytes },
          "A newer save of this session landed while an older one was downloading; restoring the newer one");
        Object.assign(progress, { phase: "lookup", receivedBytes: 0, byteSize: null } satisfies NativeHarnessRestoreProgress);
      }
    });
  } catch (error) {
    attachNativeHarnessRestoreProgress(error, atAbort ?? progress);
    throw error;
  }
}

/**
 * Fork: runs `work` under the lock under which a save of this session becomes current. While another one holds the lock,
 * this waits without a database connection, so a Stop or the deadline ends the wait at once and leaves nothing behind.
 */
async function underPublicationLock<T>(input: { db: Db; companyId: string; scopeDigest: string; signal?: AbortSignal },
  work: (tx: Parameters<Parameters<Db["transaction"]>[0]>[0]) => Promise<T>): Promise<T> {
  const { signal } = input;
  for (;;) {
    const done = await input.db.transaction(async tx => {
      signal?.throwIfAborted();
      const [lock] = await tx.execute<{ taken: boolean }>(
        sql`select pg_try_advisory_xact_lock(hashtextextended(${`${input.companyId}:${input.scopeDigest}`}, 0)) as taken`);
      return lock?.taken ? { result: await work(tx) } : null;
    });
    if (done) return done.result;
    await delay(PUBLICATION_LOCK_RETRY_MS, undefined, { signal }).catch(error => { signal?.throwIfAborted(); throw error; });
  }
}

async function isStillCurrent(db: Pick<Db, "select">, id: string): Promise<boolean> {
  return (await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.id, id), eq(nativeHarnessBackups.status, "current")))).length > 0;
}

const UUID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;
type LocalSave = { bytes: Buffer; sha256: string; file: string };
/** Which manifest lies in `current`. Another save there has another file, even if it says the same. */
function localManifestFile(backupRoot: string): string | null {
  const found = lstatSync(join(backupRoot, "current", "manifest.json"), { throwIfNoEntry: false });
  return found ? [found.dev, found.ino, found.size, found.mtimeMs, found.ctimeMs].join(":") : null;
}
async function readLocalSave(backupRoot: string): Promise<LocalSave | null> {
  const file = localManifestFile(backupRoot);
  if (!file) return null;
  const bytes = await readFile(join(backupRoot, "current", "manifest.json")).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null; throw error;
  });
  return bytes && { bytes, file, sha256: `sha256:${createHash("sha256").update(bytes).digest("hex")}` };
}

function parsedRecord(text: string): Record<string, unknown> | null {
  try {
    const value: unknown = JSON.parse(text);
    return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
  } catch { return null; }
}
/** The last turn in a saved folder: its run, and how many events its Runner had numbered by then. */
async function lastSavedTurn(root: string): Promise<{ runId: string; runnerInstanceId: unknown; nextSourceSeq: unknown } | null> {
  const text = await readFile(join(root, "runner", "runner-state.json"), "utf8").catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT" || error.code === "ENOTDIR") return null; throw error;
  });
  const state = text === null ? null : parsedRecord(text);
  return typeof state?.runId === "string" && UUID.test(state.runId)
    ? { runId: state.runId, runnerInstanceId: state.runnerInstanceId, nextSourceSeq: state.nextSourceSeq } : null;
}

/**
 * Fork: the save on this server's disk, if it is whole, never got into the store and holds a later turn of this session
 * than the stored one. A promoted warm turn is such a save when its upload had failed: nothing else has that turn.
 *
 * What is later is the order of the runs in the database, as for a save, and within one run the count of the Runner's
 * events. The times in the manifests come from the clocks of different servers and decide nothing. What can't be shown to
 * be later is not. But if the copy can't be read, this throws: the restore then ends by name, and the copy stays.
 */
async function laterUnstoredLocalSave(input: { db: Db; companyId: string; scopeDigest: string; backupRoot: string; signal?: AbortSignal },
  local: LocalSave, stored: { runId: string; root: string }): Promise<Record<string, unknown> | null> {
  const manifest = parsedRecord(local.bytes.toString("utf8"));
  const { normalizedSessionId, runnerInstanceId, sourceProviderLeaseId } = manifest ?? {};
  if (!manifest || typeof normalizedSessionId !== "string" || !UUID.test(normalizedSessionId)
    || typeof runnerInstanceId !== "string" || typeof sourceProviderLeaseId !== "string") return null;
  const [known] = await input.db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(scope(input),
    eq(nativeHarnessBackups.manifestSha256, local.sha256), inArray(nativeHarnessBackups.status, ["current", "superseded"]))).limit(1);
  if (known) return null;
  const current = join(input.backupRoot, "current"), turn = await lastSavedTurn(current);
  if (!turn) return null;
  const startedAfter = async (runId: string) => (await input.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, turn.runId), eq(heartbeatRuns.nativeSessionId, normalizedSessionId),
    sql`${heartbeatRuns.createdAt} > (select created_at from heartbeat_runs where id = ${runId}::uuid and company_id = ${input.companyId}::uuid)`,
  )).limit(1)).length > 0;
  if (turn.runId !== stored.runId) { if (!await startedAfter(stored.runId)) return null; }
  else {
    // The run that stored it can have done so before its own turn, with the turn of the run before.
    const storedTurn = await lastSavedTurn(stored.root);
    if (!storedTurn) return null;
    if (storedTurn.runId !== turn.runId ? !await startedAfter(storedTurn.runId)
      : storedTurn.runnerInstanceId !== turn.runnerInstanceId || !(Number(turn.nextSourceSeq) > Number(storedTurn.nextSourceSeq))) return null;
  }
  return await nativeHarnessBackupIsWhole(current, { manifestSha256: local.sha256, normalizedSessionId, runnerInstanceId,
    sourceProviderLeaseId }, input.signal ?? new AbortController().signal) ? manifest : null;
}

async function restoreCurrentNativeHarnessBackup(input: {
  db: Db; storage: StorageService; companyId: string; scopeDigest: string;
  backupRoot: string; signal?: AbortSignal; replaceLocal?: boolean; onRestored?: (timings: NativeHarnessRestoreTimings) => void;
  progress: NativeHarnessRestoreProgress;
}): Promise<boolean | "superseded"> {
  const { progress } = input;
  const [row] = await input.db.select().from(nativeHarnessBackups).where(and(scope(input), eq(nativeHarnessBackups.status, "current")));
  if (!row) return false;
  const ref = reference(row);
  progress.byteSize = ref.byteSize;
  const wrapped = unwrapNativeHarnessObjectKey(ref, createLocalEncryptedCipher("read"));
  const current = join(input.backupRoot, "current");
  const localManifest = await readLocalSave(input.backupRoot);
  if (localManifest && !input.replaceLocal && localManifest.sha256 === ref.manifestSha256) {
    if (canonicalProviderPackJson(JSON.parse(localManifest.bytes.toString("utf8")).providerArtifacts)
      !== canonicalProviderPackJson(ref.providerArtifacts)) fail("provider_artifacts_mismatch");
    progress.phase = "provider_artifacts";
    if (ref.providerArtifacts) await restoreNativeProviderArtifacts({ ...input, receipt: ref.providerArtifacts,
      targetRoot: join(current, "provider-artifacts") });
    return true;
  }
  const scratch = await mkdtemp(join(os.tmpdir(), "pc-harness-restore-"));
  const key = Buffer.from(wrapped.key, "base64");
  let lapStartedAt = performance.now();
  const lap = () => {
    const now = performance.now(), elapsed = Math.round(now - lapStartedAt);
    lapStartedAt = now;
    return elapsed;
  };
  try {
    if (key.length !== 32) fail("key_invalid");
    const encrypted = join(scratch, "encrypted"), archive = join(scratch, "archive");
    progress.phase = "download";
    await receive(input.storage, ref, encrypted, input.signal, bytes => { progress.receivedBytes = bytes; });
    const downloadMs = lap();
    progress.phase = "decrypt";
    const decipher = createNativeHarnessObjectDecipher(ref, wrapped, key);
    await pipeline(createReadStream(encrypted), decipher, createWriteStream(archive, { flags: "wx", mode: 0o600 }), { signal: input.signal });
    const actual = await digest(archive, input.signal);
    assertNativeHarnessPlaintext(actual, wrapped);
    let checkMs = lap();
    const restored = join(scratch, "restored");
    progress.phase = "unpack";
    await restoreNativeHarnessArchive(archive, restored, input.signal);
    const manifest = await readFile(join(restored, "manifest.json"));
    if (`sha256:${createHash("sha256").update(manifest).digest("hex")}` !== ref.manifestSha256) fail("manifest_mismatch");
    const restoredManifest = JSON.parse(manifest.toString("utf8"));
    if (canonicalProviderPackJson(restoredManifest.providerArtifacts) !== canonicalProviderPackJson(ref.providerArtifacts)) fail("provider_artifacts_mismatch");
    const unpackMs = lap();
    const local = await readLocalSave(input.backupRoot);
    const later = local && await laterUnstoredLocalSave(input, local, { runId: row.runId, root: restored }).catch(error => {
      input.signal?.throwIfAborted();
      // Another save took its place while it was read. The next try looks at that one.
      if (localManifestFile(input.backupRoot) !== local.file) return "superseded" as const;
      throw new Error("native_harness_storage_local_save_unreadable", { cause: error });
    });
    checkMs += lap();
    if (later === "superseded") return later;
    progress.phase = "provider_artifacts";
    if (later) {
      if (!await isStillCurrent(input.db, row.id)) return "superseded";
      if (later.providerArtifacts) await restoreNativeProviderArtifacts({ ...input,
        receipt: later.providerArtifacts as NativeProviderArtifactReceipt, targetRoot: join(current, "provider-artifacts") });
      input.signal?.throwIfAborted();
      logger.warn({ companyId: input.companyId, scopeDigest: input.scopeDigest, storedRunId: row.runId },
        "This server's own save of the session has a later turn than the stored one and was never stored; keeping it");
      input.onRestored?.({ byteSize: actual.byteSize, downloadMs, checkMs, unpackMs, providerArtifactsMs: lap(), publishMs: 0 });
      return true;
    }
    if (ref.providerArtifacts) await restoreNativeProviderArtifacts({ ...input, receipt: ref.providerArtifacts,
      targetRoot: join(restored, "provider-artifacts") });
    const providerArtifactsMs = lap();
    const { mkdir, cp } = await import("node:fs/promises");
    await mkdir(input.backupRoot, { recursive: true, mode: 0o700 });
    const pending = join(input.backupRoot, `.durable-${randomUUID()}`);
    try {
      progress.phase = "copy";
      await cp(restored, pending, { recursive: true, preserveTimestamps: true, verbatimSymlinks: true, errorOnExist: true, force: false });
      // A deadline or Stop that fired during the local copy must not publish.
      input.signal?.throwIfAborted();
      progress.phase = "publish";
      // Fork: the download can take minutes, and a save that landed meanwhile is newer than these files. A save becomes
      // current under this lock and reaches the disk after that, so none can come between this look and the renames.
      const placed = await publishNativeHarnessBackup({ db: input.db, companyId: input.companyId, scopeDigest: input.scopeDigest,
        backupRoot: input.backupRoot, pendingRoot: pending, place: rename => underPublicationLock(input, async tx => {
          if (!await isStillCurrent(tx, row.id) || localManifestFile(input.backupRoot) !== (local?.file ?? null)) return false;
          input.signal?.throwIfAborted();
          await rename();
          return true;
        }) });
      if (!placed) return "superseded";
    } finally { await removeNativeHarnessBackup(pending); }
    input.onRestored?.({ byteSize: actual.byteSize, downloadMs, checkMs, unpackMs, providerArtifactsMs, publishMs: lap() });
    return true;
  } finally { key.fill(0); await removeNativeHarnessBackup(scratch); }
}

export async function verifyDurableNativeHarnessBackup(input: {
  db: Db; storage: StorageService; companyId: string; scopeDigest: string; manifestSha256: string; backupId?: string;
  signal?: AbortSignal; downloadIdleTimeoutMs?: number;
}): Promise<boolean> {
  const [row] = await input.db.select().from(nativeHarnessBackups).where(and(scope(input),
    eq(nativeHarnessBackups.manifestSha256, input.manifestSha256), input.backupId ? eq(nativeHarnessBackups.id, input.backupId) : undefined,
    inArray(nativeHarnessBackups.status, ["current", "superseded"]))).limit(1);
  if (!row) return false;
  await withDownloadProgressDeadline(input, (storage, signal) => receive(storage, reference(row), undefined, signal));
  return true;
}

/** @deprecated Retirement does not prove the session is preserved elsewhere. False means kept. */
export async function deleteRetiredNativeHarnessBackup(_db: Db, _storage: StorageService, _id: string, _signal?: AbortSignal) {
  return false;
}

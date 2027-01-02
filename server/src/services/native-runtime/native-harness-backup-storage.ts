import { placeRestoredNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import os from "node:os";
import { pipeline } from "node:stream/promises";
import { Readable, Transform } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { NATIVE_HARNESS_OBJECT_SCHEMA, aad, assertNativeHarnessPlaintext, createNativeHarnessObjectDecipher, digest, fail, receiveObject,
  reference, unwrapNativeHarnessObjectKey, type NativeHarnessObjectBinding, type NativeHarnessObjectReference } from "./native-harness-object.js";
import { and, desc, eq, gt, gte, inArray, isNotNull, isNull, lt, ne, notExists, notInArray, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { selectFinishedTurnAwaitingEvidence } from "./finished-turn-awaiting-evidence.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import type { StorageService } from "../../storage/types.js";
import { lockNativeRunnerCheckpointOwner, validateNativeRunnerCheckpointOwner, type NativeRunnerCheckpointFenceOwner } from "./native-runner-checkpoint.js";
import { loadConfig } from "../../config.js";
import { logger } from "../../middleware/logger.js";
import { getStorageService } from "../../storage/index.js";
import { storageOutageWaitFor, waitOutStorageOutages } from "../../storage/storage-unavailable.js";
import { observeStorageProgress } from "../../storage/request-stats.js";
import { encryptFileOffThread } from "../../storage/file-crypto-pool.js";
import { bookReading, readBeforeRemoval, storeCheckOf, uploadWithStoreSum } from "./native-harness-backup-store-check.fork.js";
import { readNativeHarnessBackupStamp, verifyNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { conversationOpenedElsewhere } from "./conversation-opened-elsewhere.fork.js";
import { captureNativeHarnessArchive, restoreNativeHarnessArchive, MAX_NATIVE_HARNESS_OBJECT_BYTES } from "./native-harness-backup-archive.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { hasRemoteTerminationReceipt, resolveRemoteTerminationLease } from "../remote-execution-termination.js";
import { offlineMigrationExecutionWhere } from "../offline-migration-execution.js";
import { readNativeHarnessBackupSource } from "./native-harness-backup-source.js";
import { pinNativeProviderArtifactsForBackup, restoreNativeProviderArtifacts, retainNativeProviderArtifacts,
  type NativeProviderArtifactReceipt, type NativeProviderArtifactSource } from "./native-provider-artifacts.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { lastWorkedAt } from "./native-run-order.fork.js";
import type { SettledControllerArchiveOwner } from "./native-controller-archive-source.js";
import type { SettledNativeHarnessBackupOwner } from "./native-harness-preservation-source.js";
import { logActivity, publishActivity, type ActivityPublication } from "../activity-log.js";
import { measureNativeCloseWait } from "./native-close-timing.js";
import { attachNativeHarnessRestoreProgress, type NativeHarnessRestoreProgress } from "./native-harness-restore-diagnostics.js";
import type { ArtifactRestoreScope } from "./native-provider-artifact-restore.js";
import { canonicalNativeJson } from "./canonical.js";
import { hasWorkSinceIdleSave } from "./native-idle-turn-launch.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";
import { writeEnvironmentCleanup } from "../environment-cleanup-notifications.js";
import type { NativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { nativeBackupTipLease } from "./native-backup-tip-lease.js";
import { turnEndKeepingEnded, type CloseJournal, type TurnEndBackup } from "./native-turn-end-backup.js";

const SCHEMA = NATIVE_HARNESS_OBJECT_SCHEMA;
/** The status of a row whose upload failed. Every reader of saves asks for "current" or "superseded", and both were whole in the store. */
export const UPLOAD_FAILED = "upload_failed";
type Binding = NativeHarnessObjectBinding;
type Reference = NativeHarnessObjectReference;
type Row = typeof nativeHarnessBackups.$inferSelect;
type OfflineOwner = { kind: "offline_migration"; companyId: string; issueId: string; runId: string;
  writersStopped: true; terminalFailureOnly?: true };
/** Fork: the record of a turn that broke off (broken-off-turn.fork.ts). It is never the copy a conversation goes on from. */
export type BrokenOffTurnOwner = { kind: "broken_off_turn"; companyId: string; issueId: string; runId: string; whose: Record<string, unknown> };
type InactiveSource = { root: string; manifestSha256: string; scopeDigest: string;
  normalizedSessionId: string; runnerInstanceId: string; providerLeaseId: string };
const scope = (binding: Pick<Binding, "companyId" | "scopeDigest">) => and(
  eq(nativeHarnessBackups.companyId, binding.companyId), eq(nativeHarnessBackups.scopeDigest, binding.scopeDigest));

/** Fork: whether this server keeps saves in an object store at all. */
export const hasDurableNativeHarnessStorage = () => loadConfig().storageProvider === "s3";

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
    scopeDigest: stamp.sessionScopeSha256, manifestSha256: stamp.manifestSha256, beforeRemoval: true, downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS });
  return durable || process.env.PAPERCLIP_EPHEMERAL_SERVER !== "true" && verifyNativeHarnessBackupStamp(stamp, input.providerLeaseId);
}
async function receive(storage: StorageService, ref: Reference, target?: string, signal?: AbortSignal,
  onBytes?: (byteSize: number) => void) {
  const object = await storage.getObject(ref.companyId, ref.objectKey, { signal });
  await receiveObject(object, ref, target, signal, onBytes);
  return object;
}

/** A stored backup, with the object version whose bytes were read back and compared, or proved by the store's own sum. */
export interface StoredNativeHarnessBackup {
  id: string; companyId: string; scopeDigest: string; manifestSha256: string; objectKey: string; byteSize: number;
  versionId?: string; etag?: string;
}

export async function nativeHarnessBackupOwner(db: Db, input: { companyId: string; issueId: string; runId: string; bootId: string }) {
  const [row] = await db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
    eq(nativeRunFinalizations.runId, input.runId), eq(nativeRunFinalizations.controllerBootId, input.bootId)));
  if (!row || !row.leaseOwner && (row.phase !== "committed" || !row.resultId)) fail("owner_missing");
  return { ...input, authorityRunId: input.runId, leaseOwner: row!.leaseOwner, generation: row!.controllerGeneration } satisfies NativeRunnerCheckpointFenceOwner;
}
async function fence(tx: Parameters<Parameters<Db["transaction"]>[0]>[0], owner: NativeRunnerCheckpointFenceOwner | OfflineOwner | SettledControllerArchiveOwner | SettledNativeHarnessBackupOwner | BrokenOffTurnOwner,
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
  if ("kind" in owner && owner.kind === "broken_off_turn") {
    // Fork: the turn is over, nobody finishes it any more, and nobody has recorded it yet.
    const [ended] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
      .where(and(eq(heartbeatRuns.id, owner.runId), eq(heartbeatRuns.companyId, owner.companyId), eq(heartbeatRuns.nativeIssueId, owner.issueId), isNotNull(heartbeatRuns.finishedAt),
        inArray(heartbeatRuns.status, ["cancelled", "failed", "interrupted", "timed_out"]), sql`${nativeRunFinalizations.resultId} is null and ${nativeRunFinalizations.leaseOwner} is null`,
        sql`not exists (select 1 from native_harness_backups saved where saved.company_id = ${owner.companyId}::uuid and saved.run_id = ${owner.runId}::uuid and saved.status in ('current', 'superseded', 'broken_off'))`));
    if (!ended) fail("broken_off_turn_changed");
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
  if (task.executionRunId && task.executionRunId !== authorityRunId && !committed) {
    // The task still needs evidence, but the turn finished. Let its captured owner finish saving
    // under the same successor and publication fences as a committed turn, never acquire a new owner.
    const [finished] = owner.runId === authorityRunId && owned.resultId
      ? await selectFinishedTurnAwaitingEvidence(tx, owner, owned.resultId, "publish").for("share", { of: heartbeatRuns }) : [];
    if (!finished) fail("owner_superseded");
  }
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
  db: Db; storage: StorageService; owner: NativeRunnerCheckpointFenceOwner | OfflineOwner | SettledControllerArchiveOwner | SettledNativeHarnessBackupOwner | BrokenOffTurnOwner;
  scopeDigest: string; root: string; signal?: AbortSignal; maxArchiveBytes?: number;
  inactiveSource?: { normalizedSessionId: string; runnerInstanceId: string; providerLeaseId: string };
  providerArtifacts?: NativeProviderArtifactSource;
};

export function persistNativeHarnessBackup(input: PersistNativeHarnessBackupInput & {
  transferIdleTimeoutMs?: number; persistMaxMs?: number;
}): Promise<StoredNativeHarnessBackup> {
  return withTransferProgressDeadline({ storage: input.storage, signal: input.signal, idleTimeoutMs: input.transferIdleTimeoutMs,
    deadline: { ms: input.persistMaxMs ?? NATIVE_HARNESS_PERSIST_MAX_MS, code: NATIVE_HARNESS_PERSIST_DEADLINE_EXCEEDED } },
  (storage, signal) => waitOutStorageOutages(() => storageOutageWaitFor("saving the provider session",
    () => persistNativeHarnessBackupOnce({ ...input, storage, signal }))));
}

async function persistNativeHarnessBackupOnce(input: PersistNativeHarnessBackupInput): Promise<StoredNativeHarnessBackup> {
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
  const manifest = JSON.parse(manifestBytes.toString("utf8")) as { providerArtifacts?: NativeProviderArtifactReceipt;
    normalizedSessionId?: string; sourceProviderLeaseId?: string };
  const { providerArtifacts, normalizedSessionId, sourceProviderLeaseId } = manifest;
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
    const ref: Reference = { schema: SCHEMA, ...binding, manifestSha256, ...("kind" in input.owner && input.owner.kind === "broken_off_turn" ? { brokenOff: input.owner.whose } : {}), ...(providerArtifacts ? { providerArtifacts } : {}),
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
    const upload = (storeSum: boolean) => input.storage.putFile({ companyId: ref.companyId, namespace: "native-harness-backups", objectKey: ref.objectKey,
      originalFilename: null, contentType: "application/octet-stream", body: createReadStream(encrypted),
      // The file source lets a request-rate limit (503 SlowDown) or a dropped
      // connection resend the upload; a stream body can be sent only once.
      byteSize: ref.byteSize, sha256: ref.sha256, sourceFile: encrypted, storeSum, signal: input.signal });
    // Fork: a run's own save may rest on the sum that the store made itself. A copy whose source can be removed next is fetched.
    const proved = "kind" in input.owner || inactiveSource ? (await upload(false), null)
      : await storeCheckOf(input.storage, ref, await uploadWithStoreSum(upload), input.signal);
    const storeCheck = proved?.storeCheck ?? null;
    const { versionId, etag } = proved ? { versionId: proved.storeCheck.versionId, etag: proved.etag } : await receive(input.storage, ref, undefined, input.signal);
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
      if ("kind" in input.owner && input.owner.kind === "broken_off_turn") {
        // Fork: beside the saves, never in their place.
        await fence(tx, input.owner, undefined, input.signal);
        await tx.update(nativeHarnessBackups).set({ status: "broken_off", updatedAt: new Date() }).where(eq(nativeHarnessBackups.id, ref.id));
        return;
      }
      const [successor] = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
        .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeHarnessBackups.runId)).where(and(scope(ref),
          eq(nativeHarnessBackups.status, "current"), or(
            and(sql`${nativeHarnessBackups.runId} <> ${input.owner.runId}::uuid`,
              // Fork: only a run that worked after this one supersedes its save; a later-made one can have run before it.
              sql`${lastWorkedAt()} > coalesce((select ${lastWorkedAt(sql.raw("own"))} from ${heartbeatRuns} own
                where own.company_id = ${ref.companyId}::uuid and own.id = ${input.owner.runId}::uuid), '-infinity'::timestamptz)`),
            // An upload that began earlier in the same run must not end up in front of a later one that finished first.
            // The same copy uploaded twice is no later one.
            and(sql`${nativeHarnessBackups.runId} = ${input.owner.runId}::uuid`, ne(nativeHarnessBackups.manifestSha256, manifestSha256),
              // Keep both timestamps in Postgres: a JS Date truncates the pending upload's microseconds.
              gt(nativeHarnessBackups.createdAt, sql`(select created_at from native_harness_backups where id = ${ref.id}::uuid)`))))).limit(1);
      if (successor) fail("owner_superseded");
      // Fork: the later run may not have saved it yet. What still comes out of the old sandbox must not become the current save.
      if (!("kind" in input.owner) && normalizedSessionId && sourceProviderLeaseId && await conversationOpenedElsewhere(tx,
        { companyId: ref.companyId, runId: input.owner.runId, normalizedSessionId, providerLeaseId: sourceProviderLeaseId })) fail("owner_superseded");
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
      if (storeCheck) await bookReading(tx);
      await tx.update(nativeHarnessBackups).set({ status: "superseded", updatedAt: new Date() })
        .where(and(scope(ref), eq(nativeHarnessBackups.status, "current")));
      await tx.update(nativeHarnessBackups).set({ status: "current", updatedAt: new Date(), ...(storeCheck ? { reference: { ...ref, storeCheck } } : {}) })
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
    return { id: ref.id, companyId: ref.companyId, scopeDigest: ref.scopeDigest, manifestSha256, objectKey: ref.objectKey,
      byteSize: ref.byteSize, versionId, etag };
  } catch (error) {
    // A failed attempt can no longer publish. Leave other uploads and any already committed copy alone. It was never whole in
    // the store, so it doesn't get the mark of a save that a newer one followed: whoever asks for a save would find one.
    await input.db.update(nativeHarnessBackups).set({ status: UPLOAD_FAILED, updatedAt: new Date() })
      .where(and(eq(nativeHarnessBackups.id, binding.id), eq(nativeHarnessBackups.status, "pending"))).catch(() => {});
    throw error;
  } finally { key.fill(0); await removeNativeHarnessBackup(scratch); }
}

export type WarmTurnPublication = {
  companyId: string; issueId: string; agentId: string; runId: string; normalizedSessionId: string; runnerInstanceId: string;
  controllerBootId: string; controllerGeneration: number; scopeDigest: string; manifestSha256: string; completedAt: Date;
};

// A sweep doesn't write warmSessionClosed. Tie its exit and stopped-file receipt to the exact
// object it finished publishing. A reader must still check the turn and the current owner below.
export async function recordSweptBackup(db: Db, input: WarmTurnPublication & { backupId: string }) {
  const swept = { controllerBootId: input.controllerBootId, controllerGeneration: input.controllerGeneration };
  await db.update(nativeHarnessBackups).set({
    reference: sql`${nativeHarnessBackups.reference} || ${JSON.stringify({ swept })}::jsonb`,
  }).where(and(scope(input), eq(nativeHarnessBackups.id, input.backupId), eq(nativeHarnessBackups.runId, input.runId),
    eq(nativeHarnessBackups.manifestSha256, input.manifestSha256), eq(nativeHarnessBackups.status, "current")));
}

/** A turn can be followed by another turn, a steering acknowledgement or a last tool result.
 * Count work on the conversation even when a later run did it. The close itself can add Runner lifecycle events.
 * Only the closing owner knows the exact publication id. A peer needs the owner's receipt on the copy it verified. */
export function currentWarmTurnBackup(db: Pick<Db, "select">, input: WarmTurnPublication & { backupId?: string }) {
  const { companyId, runId, completedAt } = input;
  const last = db.select({ type: heartbeatRunEvents.eventType, source: heartbeatRunEvents.sourceInstanceId,
    at: heartbeatRunEvents.createdAt, payload: heartbeatRunEvents.payload })
    // Our own server repeats the end of a turn for the page, without a source. Only the Runner's own event counts.
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
      isNotNull(heartbeatRunEvents.sourceEventId), inArray(heartbeatRunEvents.eventType, ["turn.submitted", "turn.accepted", "turn.started", "turn.completed", "turn.cancelled", "turn.interrupted", "turn.failed"])))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1).as("last_turn_event");
  const later = db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId)).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRuns.companyId, companyId),
      or(eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId), eq(heartbeatRunEvents.sourceInstanceId, input.runnerInstanceId)),
      gte(heartbeatRunEvents.createdAt, completedAt),
      or(inArray(heartbeatRunEvents.eventType, [...PROVIDER_WORK_EVENT_TYPES, "turn.steer", "turn.cancelled", "turn.interrupted", "tool.execution.progressed"]),
        and(isNotNull(heartbeatRunEvents.sourceEventId), notInArray(heartbeatRunEvents.eventType,
          ["runner.drain", "runner.draining", "runner.suspending", "runner.suspended", "runner.shutdown", "runner.stopped", "runner.disconnected"])))))
    .limit(1);
  // A crash can leave an upload pending. One that began before this copy can't replace it any more,
  // and none can still finish after its deadline.
  const waiting = alias(nativeHarnessBackups, "waiting_backup");
  const pending = db.select({ id: waiting.id }).from(waiting)
    .where(and(eq(waiting.companyId, companyId), eq(waiting.scopeDigest, input.scopeDigest), eq(waiting.status, "pending"),
      gte(waiting.createdAt, nativeHarnessBackups.createdAt),
      sql`${waiting.createdAt} > now() - ${`${NATIVE_HARNESS_PERSIST_MAX_MS + 5 * 60_000} milliseconds`}::interval`));
  // One snapshot, also usable as an EXISTS guard on the owner's close record.
  return db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
    .innerJoin(last, and(eq(last.source, input.runnerInstanceId), lt(last.at, completedAt),
      inArray(last.type, ["turn.completed", "turn.cancelled"]),
      sql`${last.payload} #>> '{prpEvent,payload,awaitingProviderTurn}' is distinct from 'true'`,
      sql`${last.payload} #>> '{prpEvent,payload,providerTerminalObserved}' is distinct from 'false'`))
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeHarnessBackups.runId))
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(nativeRunResults, eq(nativeRunResults.id, nativeRunFinalizations.resultId))
    .where(and(scope(input), eq(nativeHarnessBackups.issueId, input.issueId), eq(nativeHarnessBackups.runId, runId),
      input.backupId ? eq(nativeHarnessBackups.id, input.backupId) : and(
        sql`${nativeHarnessBackups.reference} #>> '{swept,controllerBootId}' = ${input.controllerBootId}`,
        sql`${nativeHarnessBackups.reference} #>> '{swept,controllerGeneration}' = ${String(input.controllerGeneration)}`),
      notExists(later), notExists(pending), gte(nativeHarnessBackups.createdAt, completedAt),
      eq(nativeHarnessBackups.status, "current"), eq(nativeHarnessBackups.manifestSha256, input.manifestSha256),
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId), eq(heartbeatRuns.runnerInstanceId, input.runnerInstanceId),
      eq(heartbeatRuns.status, "succeeded"), isNotNull(heartbeatRuns.finishedAt), eq(nativeRunResults.schemaStatus, "accepted"),
      eq(nativeRunFinalizations.controllerBootId, input.controllerBootId), eq(nativeRunFinalizations.controllerGeneration, input.controllerGeneration),
      isNull(nativeRunFinalizations.leaseOwner))).limit(1);
}

export async function isCurrentWarmTurnBackup(db: Pick<Db, "select">, input: WarmTurnPublication & { backupId?: string }): Promise<boolean> {
  return Number.isFinite(input.completedAt.getTime()) && (await currentWarmTurnBackup(db, input)).length === 1;
}

interface TurnEndKeep {
  db: Db; backup: TurnEndBackup; since: Date; currentRunId: string;
  /** The lease row of the run whose session closes. */
  leaseId: string;
  stampFor: (providerLeaseId: string) => NativeHarnessBackupStamp;
}
type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

/**
 * Everything the database can still change about keeping a turn's backup, read under the same owner check and scope lock
 * as a new backup. A string names what does not hold. Otherwise the lease rows that do not carry the backup's stamp yet.
 */
async function turnEndBackupHolds(tx: Transaction, input: TurnEndKeep) {
  const { owner, stored, runId } = input.backup;
  await fence(tx, owner);
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`${stored.companyId}:${stored.scopeDigest}`}, 0))`);
  // The fence also admits an owner still at work. Only a committed run can never resume from its own journal, which
  // in this backup ends before the close.
  const [run] = await tx.select({ phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId,
    leaseOwner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.companyId, stored.companyId)));
  if (owner.runId !== runId || run?.phase !== "committed" || !run.resultId || run.leaseOwner) return "run_not_committed";
  const ended = await turnEndKeepingEnded(tx, stored.companyId, input.since);
  if (ended) return ended;
  const [row] = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.id, stored.id), scope(stored), eq(nativeHarnessBackups.runId, runId),
    eq(nativeHarnessBackups.manifestSha256, stored.manifestSha256), eq(nativeHarnessBackups.status, "current"))).for("update");
  if (!row) return "row_changed";
  // A backup that is older than the end of the turn, or whose turn has no recorded end, does not cover that turn.
  const [turn] = await tx.select({
    covered: sql<boolean | null>`max(${heartbeatRunEvents.createdAt}) filter (where ${heartbeatRunEvents.eventType} <> 'turn.submitted')
      between max(${heartbeatRunEvents.createdAt}) filter (where ${heartbeatRunEvents.eventType} = 'turn.submitted')
      and (select b.created_at from native_harness_backups b where b.id = ${stored.id}::uuid and b.company_id = ${stored.companyId}::uuid)`,
  }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.companyId, stored.companyId),
    inArray(heartbeatRunEvents.eventType, ["turn.submitted", "turn.completed", "turn.cancelled"])));
  if (turn?.covered !== true) return "turn_end_not_covered";

  // Skips a row that someone else is changing: this never waits for a lease while it holds the locks above.
  const locked = async (id: string) => (await tx.select({ providerLeaseId: environmentLeases.providerLeaseId,
    executionWorkspaceId: environmentLeases.executionWorkspaceId, runId: environmentLeases.heartbeatRunId, metadata: environmentLeases.metadata,
  }).from(environmentLeases).where(and(eq(environmentLeases.id, id), eq(environmentLeases.companyId, stored.companyId)))
    .for("update", { skipLocked: true }))[0];
  const lease = await locked(input.leaseId);
  if (!lease?.providerLeaseId) return "lease_unavailable";
  const stamp = input.stampFor(lease.providerLeaseId);
  if (stamp.manifestSha256 !== stored.manifestSha256 || stamp.sessionScopeSha256 !== stored.scopeDigest) return "stamp_changed";
  // A restore refuses a backup when provider work is newer than its stamp, and this stamp keeps the turn's time.
  if (await hasWorkSinceIdleSave(tx, owner, stamp)) return "later_work";
  const unstamped: Array<{ id: string; runId: string | null }> = [];
  // This stamp may fill an empty place or replace an older one of this session. Any other stamp there is not ours to change.
  const mayCarry = (id: string, row: typeof lease) => {
    const present = (row.metadata as Record<string, unknown> | null)?.nativeHarnessBackup;
    const other = readNativeHarnessBackupStamp(present, stamp.authorizedProviderLeaseId);
    if (other && canonicalNativeJson(other) === canonicalNativeJson(stamp)) return true;
    if (present != null && !(other?.sessionScopeSha256 === stamp.sessionScopeSha256
      && Date.parse(other.completedAt) < Date.parse(stamp.completedAt))) return false;
    unstamped.push({ id, runId: row.runId });
    return true;
  };
  if (!mayCarry(input.leaseId, lease)) return "stamp_changed";
  // The sandbox's newest lease row, when a later run has it. A restore reads that one.
  const tip = await nativeBackupTipLease(tx as unknown as Db, { stampedLeaseId: input.leaseId, companyId: stored.companyId,
    providerLeaseId: lease.providerLeaseId, executionWorkspaceId: lease.executionWorkspaceId, normalizedSessionId: stamp.normalizedSessionId,
    completedAt: stamp.completedAt, currentRunId: input.currentRunId });
  if (tip) {
    const current = await locked(tip.id);
    if (!current || Object.hasOwn(current.metadata ?? {}, "reusableLeaseSuccessor")) return "lease_unavailable";
    if (!mayCarry(tip.id, current)) return "stamp_changed";
  }
  return { stamp, unstamped };
}

/** The turn's stamp when the database allows its backup to be kept at the close, otherwise what does not hold. It writes nothing. */
export function readTurnEndNativeHarnessBackup(input: TurnEndKeep): Promise<NativeHarnessBackupStamp | string> {
  return input.db.transaction(async tx => {
    const holds = await turnEndBackupHolds(tx, input);
    return typeof holds === "string" ? holds : holds.stamp;
  });
}

/**
 * Record on the turn's own backup that its session closed with nothing new, so that no second one is stored. The caller
 * has compared the closed sandbox with it. The checks, the lease stamps and the note are one transaction. Null when
 * recorded, otherwise what did not hold; nothing is written then. That the session is closed is for the close to record,
 * once the Runner is gone and the agent's files are collected.
 */
export function keepTurnEndNativeHarnessBackup(input: TurnEndKeep & { journal: CloseJournal; comparedAt: Date }): Promise<string | null> {
  const { stored, folderSha256 } = input.backup;
  return input.db.transaction(async tx => {
    const holds = await turnEndBackupHolds(tx, input);
    if (typeof holds === "string") return holds;
    for (const lease of holds.unstamped) {
      await writeEnvironmentCleanup(tx as unknown as Db, write => write.update(environmentLeases).set({ updatedAt: new Date(),
        metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ nativeHarnessBackup: holds.stamp })}::jsonb` })
        .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, stored.companyId))),
      { companyId: stored.companyId, runId: lease.runId ?? undefined, leaseId: lease.id });
    }
    // `at` is when the closed folder was read: later than that, this backup vouches for nothing.
    const close = { at: input.comparedAt.toISOString(), folderSha256, versionId: stored.versionId, etag: stored.etag, journal: input.journal };
    // Merged in SQL: `reference` also holds the object's wrapped key.
    const noted = await tx.update(nativeHarnessBackups).set({
      reference: sql`${nativeHarnessBackups.reference} || ${JSON.stringify({ close })}::jsonb`, updatedAt: new Date(),
    }).where(and(eq(nativeHarnessBackups.id, stored.id), scope(stored), eq(nativeHarnessBackups.status, "current"))).returning({ id: nativeHarnessBackups.id });
    if (noted.length !== 1) throw new Error("native_harness_storage_turn_end_backup_lost");
    return null;
  });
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
/** Fork: a newer save landed during each of the tries of one restore. */
export const NATIVE_HARNESS_RESTORE_OVERTAKEN = "native_harness_storage_restore_overtaken";
const NATIVE_HARNESS_RESTORE_TRIES = 3;
/** Fork: the pause between two tries to get the lock under which a save becomes current. A save holds it for milliseconds. */
const PUBLICATION_LOCK_RETRY_MS = 50;
export const NATIVE_HARNESS_PERSIST_DEADLINE_EXCEEDED = "native_harness_storage_persist_deadline_exceeded";

async function withDownloadProgressDeadline<T>(
  input: { storage: StorageService; signal?: AbortSignal; downloadIdleTimeoutMs?: number; restoreMaxMs?: number },
  run: (storage: StorageService, signal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  return withTransferProgressDeadline({ storage: input.storage, signal: input.signal, idleTimeoutMs: input.downloadIdleTimeoutMs,
    deadline: { ms: input.restoreMaxMs ?? Math.max(input.downloadIdleTimeoutMs ?? 0, NATIVE_HARNESS_RESTORE_MAX_MS),
      code: NATIVE_HARNESS_RESTORE_DEADLINE_EXCEEDED } }, run);
}

/**
 * Bound each durable read and write by inactivity, not by a short total time.
 * A large or slow backup keeps moving while the store makes progress; a
 * transfer that makes none for the idle window aborts the whole operation with
 * a named error. A generous outer bound keeps a hung local step diagnosable.
 * Caller cancellation (Stop) keeps its own reason.
 */
async function withTransferProgressDeadline<T>(
  input: { storage: StorageService; signal?: AbortSignal; idleTimeoutMs?: number; deadline?: { ms: number; code: string } },
  run: (storage: StorageService, signal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  const idleMs = input.idleTimeoutMs;
  if (idleMs === undefined) return run(input.storage, input.signal);
  if (!Number.isSafeInteger(idleMs) || idleMs <= 0) throw new Error("native_harness_storage_idle_timeout_invalid");
  const stall = new AbortController();
  const deadline = input.deadline;
  const outer = deadline ? setTimeout(() => stall.abort(new Error(deadline.code)), deadline.ms) : undefined;
  outer?.unref?.();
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

type ReopenSave = { failedRunId: string; savedRunId: string; manifestSha256: string };

export async function restoreDurableNativeHarnessBackup(input: {
  reopen?: ReopenSave;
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
      const artifactRestoreScope: ArtifactRestoreScope = {
        storage: input.storage,
        idleTimeoutMs: input.downloadIdleTimeoutMs,
        runDownload: (flightSignal, run) => withTransferProgressDeadline({
          storage: input.storage, signal: flightSignal, idleTimeoutMs: input.downloadIdleTimeoutMs,
        }, run),
      };
      // Fork: only a newer save that landed during a try leads to another one. The one deadline covers them all.
      // The first try doesn't ask for a Stop: a copy that is already here is read after one, too. The cleanup of a start that
      // somebody stopped needs it, and without it the next message would begin a new conversation.
      for (let tries = 1; ; tries++) {
        const restored = await restoreCurrentNativeHarnessBackup({ ...input, storage, signal, progress, artifactRestoreScope });
        if (restored !== "overtaken") return restored;
        signal?.throwIfAborted();
        if (tries === NATIVE_HARNESS_RESTORE_TRIES) throw new Error(NATIVE_HARNESS_RESTORE_OVERTAKEN);
        logger.warn({ companyId: input.companyId, scopeDigest: input.scopeDigest, receivedBytes: progress.receivedBytes },
          "A newer save of this session landed while an older one was downloading; restoring the newer one");
        Object.assign(progress, { phase: "lookup", receivedBytes: 0, byteSize: null } satisfies NativeHarnessRestoreProgress);
      }
    });
  } catch (error) {
    const failure = progress.phase === "provider_artifacts" && error instanceof Error
      && error.message === NATIVE_HARNESS_DOWNLOAD_STALLED && error !== input.signal?.reason
      ? new Error(error.message, { cause: error })
      : error;
    attachNativeHarnessRestoreProgress(failure, atAbort ?? progress);
    throw failure;
  }
}

/**
 * Fork: runs `work` under the lock under which a save of this session becomes current. While another one holds the lock,
 * this waits without a database connection. A Stop or the deadline ends that wait; without either, the longest restore does.
 */
async function underPublicationLock(input: { db: Db; companyId: string; scopeDigest: string; signal?: AbortSignal },
  work: (tx: Parameters<Parameters<Db["transaction"]>[0]>[0]) => Promise<void>): Promise<void> {
  const { signal } = input, giveUpAt = performance.now() + NATIVE_HARNESS_RESTORE_MAX_MS;
  for (;;) {
    const taken = await input.db.transaction(async tx => {
      signal?.throwIfAborted();
      const [lock] = await tx.execute<{ taken: boolean }>(
        sql`select pg_try_advisory_xact_lock(hashtextextended(${`${input.companyId}:${input.scopeDigest}`}, 0)) as taken`);
      if (lock?.taken) await work(tx);
      return lock?.taken;
    });
    if (taken) return;
    if (performance.now() > giveUpAt) throw new Error(NATIVE_HARNESS_RESTORE_DEADLINE_EXCEEDED);
    await delay(PUBLICATION_LOCK_RETRY_MS, undefined, { signal }).catch(error => { signal?.throwIfAborted(); throw error; });
  }
}

async function restoreCurrentNativeHarnessBackup(input: {
  reopen?: ReopenSave;
  db: Db; storage: StorageService; companyId: string; scopeDigest: string;
  backupRoot: string; signal?: AbortSignal; replaceLocal?: boolean; onRestored?: (timings: NativeHarnessRestoreTimings) => void;
  progress: NativeHarnessRestoreProgress;
  artifactRestoreScope: ArtifactRestoreScope;
}): Promise<boolean | "overtaken"> {
  const { progress } = input;
  const [tip] = await input.db.select().from(nativeHarnessBackups).where(and(scope(input), eq(nativeHarnessBackups.status, "current")));
  let row = tip;
  // A failed opening may have displaced the selected writer. Read only that exact archive, without changing the store's tip.
  const { reopen } = input;
  if (reopen) {
    if (row?.runId === reopen.failedRunId) {
      [row] = await input.db.select().from(nativeHarnessBackups).where(and(scope(input), eq(nativeHarnessBackups.status, "superseded"),
        eq(nativeHarnessBackups.runId, reopen.savedRunId), eq(nativeHarnessBackups.manifestSha256, reopen.manifestSha256))).limit(1);
    }
    if (row?.runId !== reopen.savedRunId || row.manifestSha256 !== reopen.manifestSha256) throw new Error("runner_harness_state_mismatch: step_back_save_changed");
  }
  if (!row) return false;
  const ref = reference(row);
  progress.byteSize = ref.byteSize;
  const wrapped = unwrapNativeHarnessObjectKey(ref, createLocalEncryptedCipher("read"));
  const current = join(input.backupRoot, "current");
  const localManifest = await readFile(join(current, "manifest.json")).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null; throw error;
  });
  if (localManifest && !input.replaceLocal && `sha256:${createHash("sha256").update(localManifest).digest("hex")}` === ref.manifestSha256) {
    if (canonicalProviderPackJson(JSON.parse(localManifest.toString("utf8")).providerArtifacts)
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
    const checkMs = lap();
    const { mkdir } = await import("node:fs/promises");
    await mkdir(input.backupRoot, { recursive: true, mode: 0o700 });
    const pending = join(input.backupRoot, `.durable-${randomUUID()}`);
    let unpackMs = 0, providerArtifactsMs = 0;
    try {
      progress.phase = "unpack";
      await restoreNativeHarnessArchive(archive, pending, input.signal);
      const manifest = await readFile(join(pending, "manifest.json"));
      if (`sha256:${createHash("sha256").update(manifest).digest("hex")}` !== ref.manifestSha256) fail("manifest_mismatch");
      const restoredManifest = JSON.parse(manifest.toString("utf8"));
      if (canonicalProviderPackJson(restoredManifest.providerArtifacts) !== canonicalProviderPackJson(ref.providerArtifacts)) fail("provider_artifacts_mismatch");
      unpackMs = lap();
      progress.phase = "provider_artifacts";
      if (ref.providerArtifacts) await restoreNativeProviderArtifacts({ ...input, receipt: ref.providerArtifacts,
        targetRoot: join(pending, "provider-artifacts") });
      providerArtifactsMs = lap();
      input.signal?.throwIfAborted();
      progress.phase = "publish";
      // Fork: the download can take minutes, and a save that landed meanwhile is newer than these files. A save becomes
      // current under this lock, so none can do so between this look at the row and the renames. The look is at the save
      // that was current at the start: a step back reads an older one on purpose.
      const placed = await placeRestoredNativeHarnessBackup({ db: input.db, companyId: input.companyId, scopeDigest: input.scopeDigest,
        backupRoot: input.backupRoot, pendingRoot: pending, ifStillNewest: swap => underPublicationLock(input, async tx => {
          const [still] = await tx.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
            .where(and(scope(input), eq(nativeHarnessBackups.id, tip.id), eq(nativeHarnessBackups.status, "current")));
          if (!still) return;
          input.signal?.throwIfAborted();
          swap();
        }) });
      if (!placed) return "overtaken";
    } finally { await removeNativeHarnessBackup(pending); }
    input.onRestored?.({ byteSize: actual.byteSize, downloadMs, checkMs, unpackMs, providerArtifactsMs, publishMs: lap() });
    return true;
  } finally { key.fill(0); await removeNativeHarnessBackup(scratch); }
}

export async function verifyDurableNativeHarnessBackup(input: {
  db: Db; storage: StorageService; companyId: string; scopeDigest: string; manifestSha256: string; backupId?: string;
  signal?: AbortSignal; downloadIdleTimeoutMs?: number;
  /** Fork: the last other copy goes next. The save must open as well, and one such read of a version is enough. */
  beforeRemoval?: true;
}): Promise<boolean> {
  const [row] = await input.db.select().from(nativeHarnessBackups).where(and(scope(input),
    eq(nativeHarnessBackups.manifestSha256, input.manifestSha256), input.backupId ? eq(nativeHarnessBackups.id, input.backupId) : undefined,
    inArray(nativeHarnessBackups.status, ["current", "superseded"]))).limit(1);
  if (!row) return false;
  await withDownloadProgressDeadline(input, (storage, signal) => input.beforeRemoval
    ? readBeforeRemoval(input.db, storage, reference(row), signal) : receive(storage, reference(row), undefined, signal).then(() => undefined));
  return true;
}

/** @deprecated Retirement does not prove the session is preserved elsewhere. False means kept. */
export async function deleteRetiredNativeHarnessBackup(_db: Db, _storage: StorageService, _id: string, _signal?: AbortSignal) {
  return false;
}

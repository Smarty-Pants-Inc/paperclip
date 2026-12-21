import { createHash, randomUUID } from "node:crypto";
import { constants, lstatSync } from "node:fs";
import { chmod, lstat, mkdir, open, readFile, readdir, realpath, rename, rm } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import {
  environmentLeases,
  heartbeatRuns,
  nativeHarnessBackups,
  nativeRunFinalizations,
  type Db,
} from "@paperclipai/db";
import type { StorageService } from "../../storage/types.js";
import { nativeHarnessStateBase } from "./native-harness-backup-stamp.js";
import { verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { nativeSessionRunIsStarting, nativeSessionScopeDigestIsBusy } from "./native-session-executor.js";
import { readWarmCloseOwed } from "../warm-close-owed.js";
import { withNativeHarnessScopeFence } from "./native-harness-scope-fence.js";

const SCOPE_PATTERN = /^[0-9a-f]{64}$/;
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_CONTROL_PLANE_STATE_BYTES = 4 * 1024 * 1024;
const MAX_MANIFEST_BYTES = 1024 * 1024;
const MAX_PI_SESSION_BYTES = 64 * 1024 * 1024;
const MAX_PI_IDENTITY_BYTES = 64 * 1024;
const PI_HEADER_SCAN_BYTES = 65_536;
const PI_HISTORY_LAYOUT = "pi_history_v1";
const PI_HEADER_ID_PATTERN = /^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const FAILOVER_BACKUP_SLOTS = ["current", "previous", "warm"] as const;
const NON_PI_PROVIDER_HOMES = ["codex-home", "opencode", "acpx", "cursor-cloud"] as const;
const TERMINAL_RUN_STATUSES = new Set(["succeeded", "failed", "cancelled", "interrupted", "timed_out"]);
const SETTLED_FINALIZATION_PHASES = new Set(["committed", "terminal_failure"]);
const LIVE_LEASE_STATUSES = new Set(["active", "retained", "pending_cleanup"]);

export type NativeHarnessLocalCacheIdentity = {
  runId: string;
  normalizedSessionId: string;
  environmentLeaseId: string | null;
};

export type NativeHarnessCustodyProofLocalPiFile = {
  path: string;
  bytes: number;
  sha256: string;
  headerId: string;
};

export type NativeHarnessCustodyProofHistorySeal = {
  sealedEnd: number | string;
  sha256: string;
};

export type NativeHarnessCustodyProofInput = {
  companyId: string;
  scopeDigest: string;
  root: string;
  remoteBackupId: string;
  manifestSha256: string;
  identity: NativeHarnessLocalCacheIdentity;
  manifest: Record<string, unknown>;
} & (
  | {
    layout?: "stock";
    localPiFile: NativeHarnessCustodyProofLocalPiFile;
  }
  | {
    layout: typeof PI_HISTORY_LAYOUT;
    sessionId: string;
    historySeal: NativeHarnessCustodyProofHistorySeal | null;
    localPiFile?: undefined;
  }
);

/**
 * The storage owner defines the real custody check: every trace byte in this local copy
 * must already be sealed in the history store. Until that check exists this
 * fail-closed stub refuses every eviction.
 */
export type NativeHarnessCustodyProof = (input: NativeHarnessCustodyProofInput) => Promise<boolean>;
export const refuseNativeHarnessCustodyProof: NativeHarnessCustodyProof = async () => false;

export type NativeHarnessLocalCacheEvictionResult = {
  evicted: boolean;
  reason: string;
  scopeDigest: string;
  root: string | null;
  bytesFreed: number;
};

export type EvictNativeHarnessLocalCacheInput = {
  db: Db;
  storage: StorageService;
  companyId: string;
  scopeDigest: string;
  stateBase?: string;
  custodyProof?: NativeHarnessCustodyProof;
  isSessionBusy?: (scopeDigest: string) => boolean;
  signal?: AbortSignal;
};

type CurrentRow = typeof nativeHarnessBackups.$inferSelect;
type LocalIdentityRead = { identity: NativeHarnessLocalCacheIdentity; runnerInstanceId: string | null };

function missingPath(error: unknown): null {
  if ((error as NodeJS.ErrnoException)?.code === "ENOENT") return null;
  throw error;
}

async function isRealDirectory(path: string): Promise<boolean> {
  const stat = await lstat(path).catch(missingPath);
  return Boolean(stat?.isDirectory() && !stat.isSymbolicLink());
}

function isRealDirectorySync(path: string): boolean {
  try {
    const stat = lstatSync(path);
    return stat.isDirectory() && !stat.isSymbolicLink();
  } catch {
    return false;
  }
}

async function readLocalIdentity(root: string): Promise<LocalIdentityRead | null> {
  try {
    const controlRoot = join(root, "control-plane");
    if (!await isRealDirectory(controlRoot)) return null;
    const statePath = join(controlRoot, "control-plane-state.json");
    const stat = await lstat(statePath);
    if (!stat.isFile() || stat.isSymbolicLink() || stat.size > MAX_CONTROL_PLANE_STATE_BYTES) return null;
    const parsed = JSON.parse(await readFile(statePath, "utf8")) as Record<string, unknown>;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    const identity = parsed.identity;
    if (!identity || typeof identity !== "object" || Array.isArray(identity)) return null;
    const fields = identity as Record<string, unknown>;
    if (typeof fields.runId !== "string" || !UUID_PATTERN.test(fields.runId)) return null;
    if (typeof fields.normalizedSessionId !== "string" || !UUID_PATTERN.test(fields.normalizedSessionId)) return null;
    const environmentLeaseId = typeof fields.environmentLeaseId === "string" && UUID_PATTERN.test(fields.environmentLeaseId)
      ? fields.environmentLeaseId : null;
    return {
      identity: { runId: fields.runId, normalizedSessionId: fields.normalizedSessionId, environmentLeaseId },
      runnerInstanceId: typeof fields.runnerInstanceId === "string" && fields.runnerInstanceId
        ? fields.runnerInstanceId : null,
    };
  } catch {
    return null;
  }
}

async function readManifest(path: string): Promise<{ bytes: Buffer; sha256: string; manifest: Record<string, unknown> } | null> {
  try {
    const stat = await lstat(path);
    if (!stat.isFile() || stat.isSymbolicLink() || stat.size > MAX_MANIFEST_BYTES) return null;
    const bytes = await readFile(path);
    const parsed = JSON.parse(bytes.toString("utf8")) as unknown;
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    return {
      bytes,
      sha256: `sha256:${createHash("sha256").update(bytes).digest("hex")}`,
      manifest: parsed as Record<string, unknown>,
    };
  } catch {
    return null;
  }
}

function validManifestForIdentity(manifest: Record<string, unknown>, identity: NativeHarnessLocalCacheIdentity,
  runnerInstanceId: string | null): boolean {
  if (manifest.schema !== "paperclip.native-harness-backup.v1") return false;
  if (manifest.normalizedSessionId !== identity.normalizedSessionId) return false;
  if (typeof manifest.runnerInstanceId !== "string" || !manifest.runnerInstanceId) return false;
  if (runnerInstanceId && manifest.runnerInstanceId !== runnerInstanceId) return false;
  if (typeof manifest.completedAt !== "string" || !Number.isFinite(Date.parse(manifest.completedAt))) return false;
  return Array.isArray(manifest.directories) && manifest.directories.length > 0;
}

async function cleanupActivationPresent(root: string): Promise<boolean> {
  try {
    await lstat(join(root, "cleanup-activation.json"));
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === "ENOENT") return false;
    return true;
  }
}

async function pathExists(path: string): Promise<boolean> {
  try {
    await lstat(path);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException)?.code !== "ENOENT";
  }
}

async function quarantinedScopeCopyPresent(base: string, scopeDigest: string): Promise<boolean> {
  const quarantine = join(base, "quarantine");
  let names: string[];
  try {
    const stat = await lstat(quarantine);
    if (!stat.isDirectory() || stat.isSymbolicLink()) return false;
    names = await readdir(quarantine);
  } catch (error) {
    return (error as NodeJS.ErrnoException)?.code !== "ENOENT";
  }
  return names.some(name => name === scopeDigest || name.startsWith(`${scopeDigest}.`));
}

async function scopeRefusalReason(root: string, base: string, scopeDigest: string): Promise<string | null> {
  if (await pathExists(join(root, "continuity-breaks"))) return "continuity_breaks_present";
  if (await pathExists(join(root, "quarantine")) || await quarantinedScopeCopyPresent(base, scopeDigest)) {
    return "quarantine_present";
  }
  for (const home of NON_PI_PROVIDER_HOMES) {
    if (await pathExists(join(root, home))) return "non_pi_provider_home_present";
  }
  return null;
}

async function readLocalPiFile(
  currentRoot: string,
  normalizedSessionId: string,
): Promise<NativeHarnessCustodyProofLocalPiFile | null> {
  try {
    const relative = join("runner", "pi-sessions",
      createHash("sha256").update(normalizedSessionId).digest("hex"), "session.jsonl");
    const path = resolve(currentRoot, relative);
    const realRoot = await realpath(currentRoot);
    if (await realpath(path) !== resolve(realRoot, relative)) return null;
    const stat = await lstat(path);
    if (!stat.isFile() || stat.isSymbolicLink() || stat.size <= 0 || stat.size > MAX_PI_SESSION_BYTES) return null;
    const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const bytes = await handle.readFile();
      const after = await handle.stat();
      if (bytes.byteLength !== stat.size || after.size !== stat.size
        || bytes.byteLength > MAX_PI_SESSION_BYTES) return null;
      const newline = bytes.subarray(0, Math.min(bytes.byteLength, PI_HEADER_SCAN_BYTES)).indexOf(10);
      if (newline < 0) return null;
      let header: { type?: unknown; id?: unknown } | null;
      try {
        header = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes.subarray(0, newline)));
      } catch {
        return null;
      }
      if (!header || typeof header !== "object" || header.type !== "session"
        || typeof header.id !== "string" || !PI_HEADER_ID_PATTERN.test(header.id)) return null;
      return {
        path,
        bytes: bytes.byteLength,
        sha256: createHash("sha256").update(bytes).digest("hex"),
        headerId: header.id,
      };
    } finally {
      await handle.close();
    }
  } catch {
    return null;
  }
}

type LocalPiSlot =
  | { layout: "stock"; localPiFile: NativeHarnessCustodyProofLocalPiFile }
  | {
    layout: typeof PI_HISTORY_LAYOUT;
    sessionId: string;
    historySeal: NativeHarnessCustodyProofHistorySeal | null;
  };

type LocalPiIdentityRead =
  | { kind: "absent" }
  | { kind: "stock" }
  | { kind: "invalid" }
  | {
    kind: typeof PI_HISTORY_LAYOUT;
    sessionId: string;
    historySeal: NativeHarnessCustodyProofHistorySeal | null;
  };

function parsePiHistorySeal(value: unknown): { ok: true; seal: NativeHarnessCustodyProofHistorySeal | null } | { ok: false } {
  if (value === undefined || value === null) return { ok: true, seal: null };
  if (typeof value !== "object" || Array.isArray(value)) return { ok: false };
  const fields = value as Record<string, unknown>;
  const { sealedEnd, sha256 } = fields;
  const sealedEndValid = (typeof sealedEnd === "number" && Number.isFinite(sealedEnd))
    || (typeof sealedEnd === "string" && sealedEnd.length > 0 && sealedEnd.length <= 256);
  const sha256Valid = typeof sha256 === "string"
    && (/^[a-f0-9]{64}$/.test(sha256) || /^sha256:[a-f0-9]{64}$/.test(sha256));
  if (!sealedEndValid || !sha256Valid) return { ok: false };
  return { ok: true, seal: { sealedEnd: sealedEnd as number | string, sha256 } };
}

async function readLocalPiIdentity(currentRoot: string, normalizedSessionId: string): Promise<LocalPiIdentityRead> {
  try {
    const relative = join("runner", "pi-sessions",
      createHash("sha256").update(normalizedSessionId).digest("hex"), "identity.json");
    const path = resolve(currentRoot, relative);
    const realRoot = await realpath(currentRoot);
    let stat;
    try {
      stat = await lstat(path);
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code === "ENOENT") return { kind: "absent" };
      return { kind: "invalid" };
    }
    if (!stat.isFile() || stat.isSymbolicLink() || stat.size <= 0 || stat.size > MAX_PI_IDENTITY_BYTES) {
      return { kind: "invalid" };
    }
    if (await realpath(path) !== resolve(realRoot, relative)) return { kind: "invalid" };
    const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const bytes = await handle.readFile();
      const after = await handle.stat();
      if (bytes.byteLength !== stat.size || after.size !== stat.size || bytes.byteLength > MAX_PI_IDENTITY_BYTES) {
        return { kind: "invalid" };
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
      } catch {
        return { kind: "invalid" };
      }
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return { kind: "invalid" };
      const fields = parsed as Record<string, unknown>;
      if (fields.layout === undefined || fields.layout === "stock") return { kind: "stock" };
      if (fields.layout !== PI_HISTORY_LAYOUT) return { kind: "invalid" };
      const sessionId = fields.sessionId ?? fields.normalizedSessionId ?? fields.providerSessionId;
      if (typeof sessionId !== "string" || !sessionId || sessionId.length > 256) return { kind: "invalid" };
      const seal = parsePiHistorySeal(fields.historySeal);
      if (!seal.ok) return { kind: "invalid" };
      return { kind: PI_HISTORY_LAYOUT, sessionId, historySeal: seal.seal };
    } finally {
      await handle.close();
    }
  } catch {
    return { kind: "invalid" };
  }
}

async function readLocalPiSlot(currentRoot: string, normalizedSessionId: string): Promise<LocalPiSlot | null> {
  const identity = await readLocalPiIdentity(currentRoot, normalizedSessionId);
  if (identity.kind === "invalid") return null;
  if (identity.kind === PI_HISTORY_LAYOUT) {
    return { layout: PI_HISTORY_LAYOUT, sessionId: identity.sessionId, historySeal: identity.historySeal };
  }
  const localPiFile = await readLocalPiFile(currentRoot, normalizedSessionId);
  if (!localPiFile) return null;
  return { layout: "stock", localPiFile };
}

function sameHistorySeal(
  left: NativeHarnessCustodyProofHistorySeal | null,
  right: NativeHarnessCustodyProofHistorySeal | null,
): boolean {
  if (left === null || right === null) return left === right;
  return left.sealedEnd === right.sealedEnd && left.sha256 === right.sha256;
}

function sameLocalPiSlot(left: LocalPiSlot, right: LocalPiSlot): boolean {
  if (left.layout !== right.layout) return false;
  if (left.layout === "stock" && right.layout === "stock") {
    return left.localPiFile.path === right.localPiFile.path
      && left.localPiFile.bytes === right.localPiFile.bytes
      && left.localPiFile.sha256 === right.localPiFile.sha256
      && left.localPiFile.headerId === right.localPiFile.headerId;
  }
  if (left.layout === PI_HISTORY_LAYOUT && right.layout === PI_HISTORY_LAYOUT) {
    return left.sessionId === right.sessionId && sameHistorySeal(left.historySeal, right.historySeal);
  }
  return false;
}

type FailoverSlot = { slot: typeof FAILOVER_BACKUP_SLOTS[number]; path: string; bytes: number };

async function presentFailoverSlots(root: string): Promise<
  { ok: true; slots: FailoverSlot[] } | { ok: false; reason: string }
> {
  const slots: FailoverSlot[] = [];
  for (const slot of FAILOVER_BACKUP_SLOTS) {
    const path = join(root, "failover-backups", slot);
    let stat;
    try {
      stat = await lstat(path);
    } catch (error) {
      if ((error as NodeJS.ErrnoException)?.code === "ENOENT") continue;
      return { ok: false, reason: "local_cache_slot_invalid" };
    }
    if (!stat.isDirectory() || stat.isSymbolicLink()) return { ok: false, reason: "local_cache_slot_invalid" };
    slots.push({ slot, path, bytes: await allocatedBytes(path) });
  }
  return { ok: true, slots };
}

async function removeFailoverSlots(
  base: string,
  scopeDigest: string,
  slots: readonly FailoverSlot[],
): Promise<void> {
  const trashRoot = resolve(base, `.evicting-${scopeDigest}-${randomUUID()}`);
  if (dirname(trashRoot) !== base) throw new Error("native_harness_local_cache_eviction_target_invalid");
  await mkdir(trashRoot, { recursive: true });
  const moved: FailoverSlot[] = [];
  try {
    for (const slot of slots) {
      await rename(slot.path, join(trashRoot, slot.slot));
      moved.push(slot);
    }
  } catch (error) {
    for (const slot of moved.reverse()) {
      await rename(join(trashRoot, slot.slot), slot.path).catch(() => undefined);
    }
    await rm(trashRoot, { recursive: true, force: true }).catch(() => undefined);
    throw error;
  }
  await removeLocalCacheTree(trashRoot);
}

async function allocatedBytes(target: string): Promise<number> {
  const stat = await lstat(target).catch(() => null);
  if (!stat) return 0;
  let bytes = stat.blocks * 512;
  if (stat.isDirectory() && !stat.isSymbolicLink()) {
    for (const name of await readdir(target).catch(() => [] as string[])) {
      bytes += await allocatedBytes(join(target, name));
    }
  }
  return bytes;
}

async function removeLocalCacheTree(target: string): Promise<void> {
  const prepare = async (current: string): Promise<void> => {
    const stat = await lstat(current).catch(() => null);
    if (!stat?.isDirectory() || stat.isSymbolicLink()) return;
    await chmod(current, (stat.mode & 0o777) | 0o700);
    for (const name of await readdir(current)) await prepare(join(current, name));
  };
  await prepare(target);
  await rm(target, { recursive: true, force: true });
}

async function readCurrentBackupRow(db: Db, companyId: string, scopeDigest: string): Promise<
  { row: CurrentRow } | { reason: "remote_current_missing" | "remote_current_conflict" }
> {
  const rows = await db.select().from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.scopeDigest, scopeDigest),
    eq(nativeHarnessBackups.status, "current"),
  )).limit(2);
  if (rows.length === 0) return { reason: "remote_current_missing" };
  if (rows.length > 1) return { reason: "remote_current_conflict" };
  return { row: rows[0] };
}

type SettledState = { ok: true; runIds: string[]; issueIds: string[] }
  | { ok: false; reason: string };

async function checkSettledState(db: Db, companyId: string, scopeDigest: string,
  identity: NativeHarnessLocalCacheIdentity): Promise<SettledState> {
  const [owner] = await db.select({
    id: heartbeatRuns.id,
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    nativeSessionId: heartbeatRuns.nativeSessionId,
    status: heartbeatRuns.status,
    finishedAt: heartbeatRuns.finishedAt,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, identity.runId),
    eq(heartbeatRuns.companyId, companyId),
  )).limit(1);
  if (!owner || owner.nativeSessionId !== identity.normalizedSessionId) return { ok: false, reason: "owner_unknown" };

  const runs = await db.select({
    id: heartbeatRuns.id,
    status: heartbeatRuns.status,
    finishedAt: heartbeatRuns.finishedAt,
    nativeIssueId: heartbeatRuns.nativeIssueId,
    issueId: heartbeatRuns.issueId,
    incompleteRecovery: sql<boolean>`(${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery'->>'schema' = 'paperclip.native-controller-recovery.v1'
      and ${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery'->'checkpoint' = 'null'::jsonb) is true`,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, owner.agentId),
    eq(heartbeatRuns.nativeSessionId, identity.normalizedSessionId),
  ));
  if (!runs.some(run => run.id === owner.id)) return { ok: false, reason: "owner_unknown" };
  if (runs.some(run => !TERMINAL_RUN_STATUSES.has(run.status) || !run.finishedAt)) return { ok: false, reason: "live_run" };
  if (runs.some(run => run.incompleteRecovery)) return { ok: false, reason: "recovery_incomplete" };
  const runIds = runs.map(run => run.id);
  if (runIds.some(runId => nativeSessionRunIsStarting(runId))) return { ok: false, reason: "live_run" };

  const issueIds = [...new Set(runs.map(run => run.nativeIssueId ?? run.issueId).filter((id): id is string => Boolean(id)))];
  const finalizations = await db.select({
    runId: nativeRunFinalizations.runId,
    phase: nativeRunFinalizations.phase,
    recoveryState: nativeRunFinalizations.recoveryState,
    recoveryRequestId: nativeRunFinalizations.recoveryRequestId,
    leaseOwner: nativeRunFinalizations.leaseOwner,
    nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
  }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId),
    inArray(nativeRunFinalizations.runId, runIds),
  ));
  if (finalizations.length !== runIds.length
    || finalizations.some(row => !SETTLED_FINALIZATION_PHASES.has(row.phase) || row.leaseOwner
      || row.recoveryState || row.recoveryRequestId || row.nextAttemptAt)) {
    return { ok: false, reason: "recovery_hold" };
  }

  const leaseReferences = [
    inArray(environmentLeases.heartbeatRunId, runIds),
    sql`${environmentLeases.metadata}->'nativeHarnessBackup'->>'sessionScopeSha256' = ${scopeDigest}`,
    sql`${environmentLeases.metadata}->'nativeHarnessBackup'->>'normalizedSessionId' = ${identity.normalizedSessionId}`,
  ];
  if (issueIds.length > 0) leaseReferences.push(inArray(environmentLeases.issueId, issueIds));
  if (identity.environmentLeaseId) leaseReferences.push(eq(environmentLeases.id, identity.environmentLeaseId));
  const leases = await db.select({
    id: environmentLeases.id,
    status: environmentLeases.status,
    metadata: environmentLeases.metadata,
  }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, companyId),
    or(...leaseReferences)!,
  ));
  for (const lease of leases) {
    if (LIVE_LEASE_STATUSES.has(lease.status)) return { ok: false, reason: "live_lease" };
    if (lease.metadata?.pendingCleanupInFlight === true) return { ok: false, reason: "pending_cleanup_lease" };
    if (readWarmCloseOwed(lease)) return { ok: false, reason: "warm_lease_hold" };
  }
  return { ok: true, runIds, issueIds };
}

async function warmCopyRedundancy(root: string, identity: NativeHarnessLocalCacheIdentity, runnerInstanceId: string | null,
  remoteCompletedAtMs: number): Promise<{ ok: true } | { ok: false; reason: string }> {
  const warmRoot = join(root, "failover-backups", "warm");
  const stat = await lstat(warmRoot).catch(missingPath);
  if (!stat) return { ok: true };
  if (!stat.isDirectory() || stat.isSymbolicLink()) return { ok: false, reason: "warm_unverified" };
  const entries = await readdir(warmRoot);
  if (entries.length === 0) return { ok: true };
  for (const name of entries) {
    if (!["current", "previous"].includes(name)) return { ok: false, reason: "warm_unverified" };
    const candidate = join(warmRoot, name);
    if (!await isRealDirectory(candidate)) return { ok: false, reason: "warm_unverified" };
    const read = await readManifest(join(candidate, "manifest.json"));
    if (!read || !validManifestForIdentity(read.manifest, identity, runnerInstanceId)) {
      return { ok: false, reason: "warm_unverified" };
    }
    if (Date.parse(String(read.manifest.completedAt)) > remoteCompletedAtMs) {
      return { ok: false, reason: "warm_newer_than_current" };
    }
  }
  return { ok: true };
}

function result(scopeDigest: string, root: string | null, reason: string, bytesFreed = 0): NativeHarnessLocalCacheEvictionResult {
  return { evicted: false, reason, scopeDigest, root, bytesFreed };
}

/**
 * Local-cache-only disposition. Removes only failover-backups/{current,previous,warm}
 * for one session scope, and only when the run and leases have settled, a
 * verified CURRENT remote harness matches the local manifest, no newer private
 * warm copy exists, and the custody proof says every trace byte is sealed in the
 * history store. Refuses the whole scope, removing nothing, when continuity
 * breaks, quarantine copies or a non-Pi provider home are present. The scope
 * root, control-plane, database pointers, checkpoints, remote objects and
 * custody records are kept.
 */
export async function evictNativeHarnessLocalCache(
  input: EvictNativeHarnessLocalCacheInput,
): Promise<NativeHarnessLocalCacheEvictionResult> {
  const { db, storage, companyId, scopeDigest } = input;
  if (!SCOPE_PATTERN.test(scopeDigest)) return result(scopeDigest, null, "scope_invalid");
  input.signal?.throwIfAborted();
  const base = resolve(input.stateBase ?? nativeHarnessStateBase());
  const root = resolve(base, scopeDigest);
  if (dirname(root) !== base) return result(scopeDigest, null, "scope_invalid");
  const isBusy = input.isSessionBusy ?? nativeSessionScopeDigestIsBusy;
  if (isBusy(scopeDigest)) return result(scopeDigest, root, "session_active");
  if (!await isRealDirectory(root)) return result(scopeDigest, root, "no_local_copy");

  return withNativeHarnessScopeFence(db, { companyId, scopeDigest }, async () => {
    input.signal?.throwIfAborted();
    if (!isRealDirectorySync(root)) return result(scopeDigest, root, "no_local_copy");
    if (await cleanupActivationPresent(root)) return result(scopeDigest, root, "cleanup_active");
    if (isBusy(scopeDigest)) return result(scopeDigest, root, "session_active");
    const refusal = await scopeRefusalReason(root, base, scopeDigest);
    if (refusal) return result(scopeDigest, root, refusal);

    const local = await readLocalIdentity(root);
    if (!local) return result(scopeDigest, root, "identity_unknown");
    const settled = await checkSettledState(db, companyId, scopeDigest, local.identity);
    if (!settled.ok) return result(scopeDigest, root, settled.reason);

    const current = await readCurrentBackupRow(db, companyId, scopeDigest);
    if ("reason" in current) return result(scopeDigest, root, current.reason);
    const row = current.row;
    if (!settled.runIds.includes(row.runId)) return result(scopeDigest, root, "owner_unknown");

    const currentRoot = join(root, "failover-backups", "current");
    const currentStat = await lstat(currentRoot).catch(missingPath);
    if (!currentStat) return result(scopeDigest, root, "local_manifest_missing");
    if (!currentStat.isDirectory() || currentStat.isSymbolicLink()) {
      return result(scopeDigest, root, "local_manifest_invalid");
    }
    const localCurrent = await readManifest(join(currentRoot, "manifest.json"));
    if (!localCurrent) return result(scopeDigest, root, "local_manifest_invalid");
    if (localCurrent.sha256 !== row.manifestSha256
      || !validManifestForIdentity(localCurrent.manifest, local.identity, local.runnerInstanceId)) {
      return result(scopeDigest, root, "local_manifest_mismatch");
    }
    const warm = await lstat(join(root, "failover-backups", "warm")).catch(missingPath);
    if (warm) {
      const redundant = await warmCopyRedundancy(root, local.identity, local.runnerInstanceId,
        Date.parse(String(localCurrent.manifest.completedAt)));
      if (!redundant.ok) return result(scopeDigest, root, redundant.reason);
    }
    const localPiSlot = await readLocalPiSlot(currentRoot, local.identity.normalizedSessionId);
    if (!localPiSlot) return result(scopeDigest, root, "local_pi_file_invalid");

    let verified = false;
    try {
      verified = await verifyDurableNativeHarnessBackup({
        db,
        storage,
        companyId,
        scopeDigest,
        manifestSha256: row.manifestSha256,
        backupId: row.id,
        signal: input.signal,
      });
    } catch {
      verified = false;
    }
    if (!verified) return result(scopeDigest, root, "remote_verify_failed");

    const proof = input.custodyProof ?? refuseNativeHarnessCustodyProof;
    let sealed = false;
    if (localPiSlot.layout === PI_HISTORY_LAYOUT) {
      try {
        sealed = await proof({
          companyId,
          scopeDigest,
          root,
          remoteBackupId: row.id,
          manifestSha256: row.manifestSha256,
          identity: local.identity,
          manifest: localCurrent.manifest,
          layout: PI_HISTORY_LAYOUT,
          sessionId: localPiSlot.sessionId,
          historySeal: localPiSlot.historySeal,
        }) === true;
      } catch {
        sealed = false;
      }
      if (localPiSlot.historySeal === null) {
        return result(scopeDigest, root, "pi_history_seal_required");
      }
      if (!sealed) return result(scopeDigest, root, "custody_not_sealed");
    } else {
      try {
        sealed = await proof({
          companyId,
          scopeDigest,
          root,
          remoteBackupId: row.id,
          manifestSha256: row.manifestSha256,
          identity: local.identity,
          manifest: localCurrent.manifest,
          localPiFile: localPiSlot.localPiFile,
        }) === true;
      } catch {
        sealed = false;
      }
      if (!sealed) return result(scopeDigest, root, "custody_not_sealed");
    }

    input.signal?.throwIfAborted();
    // Recheck owner, manifest, leases and the row under the same exclusive fence
    // after the remote verification and custody proof ran.
    if (!isRealDirectorySync(root)) return result(scopeDigest, root, "no_local_copy");
    if (await cleanupActivationPresent(root)) return result(scopeDigest, root, "cleanup_active");
    if (isBusy(scopeDigest)) return result(scopeDigest, root, "session_active");
    const recheckedRefusal = await scopeRefusalReason(root, base, scopeDigest);
    if (recheckedRefusal) return result(scopeDigest, root, recheckedRefusal);
    const recheckedIdentity = await readLocalIdentity(root);
    if (!recheckedIdentity
      || recheckedIdentity.identity.runId !== local.identity.runId
      || recheckedIdentity.identity.normalizedSessionId !== local.identity.normalizedSessionId
      || recheckedIdentity.identity.environmentLeaseId !== local.identity.environmentLeaseId
      || recheckedIdentity.runnerInstanceId !== local.runnerInstanceId) {
      return result(scopeDigest, root, "identity_changed");
    }
    const recheckedManifest = await readManifest(join(currentRoot, "manifest.json"));
    if (!recheckedManifest || recheckedManifest.sha256 !== row.manifestSha256) {
      return result(scopeDigest, root, "local_manifest_changed");
    }
    const recheckedLocalPiSlot = await readLocalPiSlot(currentRoot, local.identity.normalizedSessionId);
    if (!recheckedLocalPiSlot || !sameLocalPiSlot(localPiSlot, recheckedLocalPiSlot)) {
      return result(scopeDigest, root, "local_pi_file_changed");
    }
    const recheckedWarm = await lstat(join(root, "failover-backups", "warm")).catch(missingPath);
    if (recheckedWarm) {
      const redundant = await warmCopyRedundancy(root, local.identity, local.runnerInstanceId,
        Date.parse(String(localCurrent.manifest.completedAt)));
      if (!redundant.ok) return result(scopeDigest, root, redundant.reason);
    }
    const recheckedSettled = await checkSettledState(db, companyId, scopeDigest, local.identity);
    if (!recheckedSettled.ok) return result(scopeDigest, root, recheckedSettled.reason);
    const recheckedRow = await readCurrentBackupRow(db, companyId, scopeDigest);
    if ("reason" in recheckedRow || recheckedRow.row.id !== row.id
      || recheckedRow.row.manifestSha256 !== row.manifestSha256 || recheckedRow.row.runId !== row.runId) {
      return result(scopeDigest, root, "remote_current_changed");
    }

    const slots = await presentFailoverSlots(root);
    if (!slots.ok) return result(scopeDigest, root, slots.reason);
    const bytesFreed = slots.slots.reduce((sum, slot) => sum + slot.bytes, 0);
    await removeFailoverSlots(base, scopeDigest, slots.slots);
    return { evicted: true, reason: "evicted", scopeDigest, root, bytesFreed };
  });
}

export type NativeHarnessLocalCacheEvictionSweepInput = Omit<EvictNativeHarnessLocalCacheInput, "scopeDigest"> & {
  maxEntries?: number;
  after?: { companyId: string; scopeDigest: string };
};

export type NativeHarnessLocalCacheEvictionSweepResult = {
  checked: number;
  evicted: number;
  kept: number;
  bytesFreed: number;
  next: { companyId: string; scopeDigest: string } | null;
  results: NativeHarnessLocalCacheEvictionResult[];
};

/** Periodic local-cache-only sweep over current remote backup scopes. */
export async function sweepNativeHarnessLocalCaches(
  input: NativeHarnessLocalCacheEvictionSweepInput,
): Promise<NativeHarnessLocalCacheEvictionSweepResult> {
  const limit = Math.max(1, Math.min(input.maxEntries ?? 50, 500));
  const rows = await input.db.select({
    companyId: nativeHarnessBackups.companyId,
    scopeDigest: nativeHarnessBackups.scopeDigest,
  }).from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.status, "current"),
    input.after ? sql`(${nativeHarnessBackups.companyId}, ${nativeHarnessBackups.scopeDigest}) > (${input.after.companyId}::uuid, ${input.after.scopeDigest})` : undefined,
  )).groupBy(nativeHarnessBackups.companyId, nativeHarnessBackups.scopeDigest)
    .orderBy(nativeHarnessBackups.companyId, nativeHarnessBackups.scopeDigest).limit(limit + 1);
  const page = rows.slice(0, limit);
  const results: NativeHarnessLocalCacheEvictionResult[] = [];
  let evicted = 0;
  let bytesFreed = 0;
  for (const row of page) {
    input.signal?.throwIfAborted();
    const result = await evictNativeHarnessLocalCache({
      ...input,
      companyId: row.companyId,
      scopeDigest: row.scopeDigest,
    });
    results.push(result);
    if (result.evicted) {
      evicted++;
      bytesFreed += result.bytesFreed;
    }
  }
  return {
    checked: results.length,
    evicted,
    kept: results.length - evicted,
    bytesFreed,
    next: rows.length > limit && page.length > 0 ? page[page.length - 1] : null,
    results,
  };
}

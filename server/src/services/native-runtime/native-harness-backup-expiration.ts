import { readNativeCheckpointRetirement, nativeCheckpointRetirement, MAX_NATIVE_CHECKPOINT_RETIREMENT_RUNS,
  type NativeCheckpointArchiveProof, type NativeCheckpointRetirement } from "./native-runner-checkpoint-retirement.js";
import { notifyExternalConversationSettlement } from "../external-conversation-settlement-notifications.js";
import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { and, asc, eq, gt, gte, inArray, isNull, lt, or, sql } from "drizzle-orm";
import {
  agentTaskSessions,
  environmentLeases,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunnerCheckpoints,
  nativeHarnessBackups,
  type Db,
} from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { assessSessionRetention } from "./native-session-retention-blockers.js";
import { nativeHarnessStateBase } from "./native-harness-backup-stamp.js";
import { nativeSessionScopeDigestIsBusy } from "./native-session-executor.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import type { NativeHarnessBackupExpirationScope } from "../native-harness-backup-expiration-notifications.js";
import { durableNativeHarnessStorage } from "./native-harness-backup-storage.js";
import { isObsoleteNativeHarnessBackup } from "./native-harness-backup-retention.js";
import type { StorageService } from "../../storage/types.js";
import { releaseExpiredNativeProviderArtifactRun } from "./native-provider-artifacts.js";

export const NATIVE_HARNESS_BACKUP_EXPIRATION_INTERVAL_MS = 60 * 60 * 1000;
export const NATIVE_HARNESS_BACKUP_EXPIRATION_STARTUP_DELAY_MS = 2 * 60 * 1000;
export const NATIVE_HARNESS_BACKUP_EXPIRATION_DEFAULT_DAYS = 7;
export const NATIVE_RUNNER_EVIDENCE_RETENTION_DEFAULT_DAYS = 7;

const DAY_MS = 24 * 60 * 60 * 1000;
const SCOPE_PATTERN = /^[0-9a-f]{64}$/;
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const CONTINUITY_ARCHIVE_PATTERN = /^(\d{1,15})-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const QUARANTINE_PATTERN =
  /^([0-9a-f]{64})\.(?:identity_indeterminate|identity_mismatch|retired_unavailable)\.(\d{1,15})\.\d{1,10}\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const QUARANTINE_CLEANUP_PATTERN = /^[0-9a-f]{64}\.identity_indeterminate\.cleanup\./;
const EXPIRED_PREFIX = ".expired-";
const RETIRING_PREFIX = ".retiring-";
const LIVE_RUN_STATUSES = ["queued", "scheduled_retry", "running"];
const SETTLED_FINALIZATION_PHASES = ["committed", "terminal_failure"];
const LIVE_LEASE_STATUSES = ["active", "released", "retained", "pending_cleanup"];
const CLOSED_ISSUE_STATUSES = ["done", "cancelled"];
const MAX_CONTROL_PLANE_STATE_BYTES = 4 * 1024 * 1024;
const CHECKPOINT_EXPIRATION_MAX_FAILED_PASSES = 3;

export type NativeHarnessBackupExpirationOptions = {
  duty?: "backups" | "evidence";
  closedForDays?: number;
  evidenceRetentionDays?: number;
  dryRun?: boolean;
  maxEntries?: number;
  maxRemovals?: number;
  now?: Date;
  stateBase?: string;
  shouldContinue?: () => boolean;
  isSessionBusy?: (scopeDigest: string) => boolean;
  storage?: StorageService;
};

export type NativeHarnessBackupExpirationResult = {
  checked: number;
  candidates: number;
  candidateBytes: number;
  expired: number;
  reclaimedBytes: number;
  clearedTaskSessions: number;
  evidenceCandidates: number;
  evidenceCandidateBytes: number;
  evidenceRemoved: number;
  evidenceReclaimedBytes: number;
  expiredCheckpoints: number;
  checkpointCandidates: number;
  failed: number;
  truncated: boolean;
  skipped: Record<string, number>;
};

type EvidenceContext = {
  dryRun: boolean;
  isSessionBusy: (scopeDigest: string) => boolean;
  now: number;
  retentionMs: number;
  retainedBefore: number;
  canInspect: () => boolean;
  dueAt: (at: number) => void;
  retry: () => void;
};

type SessionIdentity = {
  runId: string;
  normalizedSessionId: string;
  environmentLeaseId: string | null;
};

function emptyResult(): NativeHarnessBackupExpirationResult {
  return {
    checked: 0,
    candidates: 0,
    candidateBytes: 0,
    expired: 0,
    reclaimedBytes: 0,
    clearedTaskSessions: 0,
    evidenceCandidates: 0,
    evidenceCandidateBytes: 0,
    evidenceRemoved: 0,
    evidenceReclaimedBytes: 0,
    expiredCheckpoints: 0,
    checkpointCandidates: 0,
    failed: 0,
    truncated: false,
    skipped: {},
  };
}

function missingPath(error: NodeJS.ErrnoException) {
  if (error.code === "ENOENT") return null;
  throw error;
}

async function isRealDirectory(target: string): Promise<boolean> {
  const stat = await fs.lstat(target).catch(missingPath);
  return Boolean(stat?.isDirectory() && !stat.isSymbolicLink());
}

async function removeBackupTree(target: string): Promise<void> {
  const prepare = async (current: string): Promise<void> => {
    const stat = await fs.lstat(current).catch(() => null);
    if (!stat?.isDirectory()) return;
    await fs.chmod(current, (stat.mode & 0o777) | 0o700);
    for (const name of await fs.readdir(current)) await prepare(path.join(current, name));
  };
  await prepare(target);
  await fs.rm(target, { recursive: true, force: true });
}

async function allocatedBytes(target: string): Promise<number> {
  const stat = await fs.lstat(target).catch(() => null);
  if (!stat) return 0;
  let bytes = stat.blocks * 512;
  if (stat.isDirectory() && !stat.isSymbolicLink()) {
    for (const entry of await fs.readdir(target).catch(() => [] as string[])) {
      bytes += await allocatedBytes(path.join(target, entry));
    }
  }
  return bytes;
}

async function readSessionIdentity(root: string): Promise<SessionIdentity | null> {
  try {
    const statePath = path.join(root, "control-plane", "control-plane-state.json");
    const stat = await fs.lstat(statePath);
    if (!stat.isFile() || stat.size > MAX_CONTROL_PLANE_STATE_BYTES) return null;
    const state = JSON.parse(await fs.readFile(statePath, "utf8")) as { identity?: Record<string, unknown> };
    if (!state || typeof state !== "object" || Array.isArray(state)) return null;
    const identity = state.identity ?? {};
    if (!identity || typeof identity !== "object" || Array.isArray(identity)) return null;
    const runId = identity.runId;
    const normalizedSessionId = identity.normalizedSessionId;
    const environmentLeaseId = identity.environmentLeaseId;
    if (typeof runId !== "string" || !UUID_PATTERN.test(runId)) return null;
    if (typeof normalizedSessionId !== "string" || !UUID_PATTERN.test(normalizedSessionId)) return null;
    return {
      runId,
      normalizedSessionId,
      environmentLeaseId:
        typeof environmentLeaseId === "string" && UUID_PATTERN.test(environmentLeaseId)
          ? environmentLeaseId
          : null,
    };
  } catch (error) {
    if (error instanceof SyntaxError || ["ENOENT", "ENOTDIR"].includes((error as NodeJS.ErrnoException).code ?? "")) return null;
    throw error;
  }
}

export type NativeHarnessBackupDependencies = {
  companyId: string; agentId: string; sessionId: string; runIds: string[]; issueIds: string[]; leaseIds: string[];
};

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];


// Fork: a verified per-run checkpoint archive is written and read back before expiration deletes checkpoint rows.
const NATIVE_CHECKPOINT_ARCHIVE_SCHEMA = "paperclip.native-runner-checkpoint-archive.v1";
const NATIVE_CHECKPOINT_ARCHIVE_PREFIX = "native-runner-checkpoint-archive/v1";

type NativeCheckpointArchiveRow = { part: string; material: string; updatedAt: string };
type NativeCheckpointArchivePart = { part: string; bytes: number; sha256: string };
type NativeCheckpointArchive = {
  schema: typeof NATIVE_CHECKPOINT_ARCHIVE_SCHEMA;
  companyId: string;
  agentId: string;
  issueId: string;
  runId: string;
  nativeSessionId: string;
  exportedAt: string;
  manifest: { partCount: number; totalBytes: number; parts: NativeCheckpointArchivePart[] };
  parts: Array<{ part: string; updatedAt: string; material: string }>;
};
type NativeCheckpointArchiveCandidate = {
  companyId: string;
  agentId: string;
  issueId: string;
  runId: string;
  sessionId: string;
};

class CheckpointArchiveFailure extends Error {
  readonly original: unknown;
  constructor(message: string, original?: unknown) {
    super(message);
    this.name = "CheckpointArchiveFailure";
    this.original = original;
  }
}

function checkpointArchiveSha256(value: string | Buffer) {
  return createHash("sha256").update(value).digest("hex");
}

function checkpointArchiveManifest(rows: ReadonlyArray<{ part: string; material: string }>) {
  const parts = rows.map(row => ({
    part: row.part,
    bytes: Buffer.byteLength(row.material, "utf8"),
    sha256: checkpointArchiveSha256(row.material),
  }));
  return { partCount: parts.length, totalBytes: parts.reduce((sum, part) => sum + part.bytes, 0), parts };
}

function sameCheckpointArchiveManifest(expected: NativeCheckpointArchive["manifest"], actual: unknown) {
  const other = actual as NativeCheckpointArchive["manifest"] | null;
  if (!other || !Array.isArray(other.parts) || expected.partCount !== other.partCount
    || expected.totalBytes !== other.totalBytes || expected.parts.length !== other.parts.length) return false;
  const byPart = new Map(other.parts.map(part => [part.part, part]));
  return byPart.size === other.parts.length && expected.parts.every(part => {
    const entry = byPart.get(part.part);
    return entry !== undefined && entry.bytes === part.bytes && entry.sha256 === part.sha256;
  });
}

function nativeCheckpointArchiveObjectKey(binding: {
  companyId: string; nativeSessionId: string; runId: string; attemptId: string;
}) {
  for (const id of [binding.companyId, binding.nativeSessionId, binding.runId, binding.attemptId]) {
    if (!UUID_PATTERN.test(id)) throw new Error("native_checkpoint_archive_key_invalid");
  }
  return `${binding.companyId}/${NATIVE_CHECKPOINT_ARCHIVE_PREFIX}/${binding.nativeSessionId}/${binding.runId}/${binding.attemptId}.json`;
}

async function readCheckpointArchiveRows(tx: Tx, candidate: NativeCheckpointArchiveCandidate): Promise<NativeCheckpointArchiveRow[]> {
  return [...await tx.execute<NativeCheckpointArchiveRow>(sql`
    select part, material::text as material,
      to_char(updated_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as "updatedAt"
    from native_runner_checkpoints
    where company_id = ${candidate.companyId}::uuid and issue_id = ${candidate.issueId}::uuid and run_id = ${candidate.runId}::uuid
    order by part`)];
}

function buildCheckpointArchiveBody(
  candidate: NativeCheckpointArchiveCandidate,
  rows: readonly NativeCheckpointArchiveRow[],
  exportedAt: Date,
) {
  const archive: NativeCheckpointArchive = {
    schema: NATIVE_CHECKPOINT_ARCHIVE_SCHEMA,
    companyId: candidate.companyId,
    agentId: candidate.agentId,
    issueId: candidate.issueId,
    runId: candidate.runId,
    nativeSessionId: candidate.sessionId,
    exportedAt: exportedAt.toISOString(),
    manifest: checkpointArchiveManifest(rows),
    parts: rows.map(row => ({ part: row.part, updatedAt: row.updatedAt, material: row.material })),
  };
  return Buffer.from(JSON.stringify(archive), "utf8");
}

async function readCheckpointArchiveObject(
  storage: StorageService,
  companyId: string,
  objectKey: string,
  maxBytes: number,
  signal: AbortSignal,
  versionId?: string,
) {
  const object = await storage.getObject(companyId, objectKey, {
    signal,
    ...(versionId !== undefined ? { versionId } : {}),
  });
  if (versionId !== undefined && object.versionId !== versionId) {
    object.stream.destroy();
    throw new Error("native_checkpoint_archive_version_mismatch");
  }
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of object.stream) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
    bytes += buffer.length;
    if (bytes > maxBytes) {
      object.stream.destroy();
      throw new Error("native_checkpoint_archive_verification_mismatch");
    }
    chunks.push(buffer);
  }
  return { body: Buffer.concat(chunks), versionId: object.versionId ?? null };
}

async function verifyCheckpointArchiveExport(input: {
  storage: StorageService;
  candidate: NativeCheckpointArchiveCandidate;
  objectKey: string;
  rows: readonly NativeCheckpointArchiveRow[];
  put: { byteSize: number; sha256: string };
  signal: AbortSignal;
}) {
  const head = await input.storage.headObject(input.candidate.companyId, input.objectKey, { signal: input.signal });
  if (!head.exists || (head.contentLength !== undefined && head.contentLength !== input.put.byteSize)) {
    throw new Error("native_checkpoint_archive_verification_mismatch");
  }
  const read = await readCheckpointArchiveObject(
    input.storage,
    input.candidate.companyId,
    input.objectKey,
    input.put.byteSize,
    input.signal,
  );
  const body = read.body;
  if (body.length !== input.put.byteSize || checkpointArchiveSha256(body) !== input.put.sha256) {
    throw new Error("native_checkpoint_archive_verification_mismatch");
  }
  let archive: NativeCheckpointArchive;
  try {
    archive = JSON.parse(body.toString("utf8")) as NativeCheckpointArchive;
  } catch {
    throw new Error("native_checkpoint_archive_verification_mismatch");
  }
  const expected = checkpointArchiveManifest(input.rows);
  const carried = Array.isArray(archive.parts) && archive.parts.every(part =>
    typeof part?.part === "string" && typeof part.material === "string")
    ? checkpointArchiveManifest(archive.parts) : null;
  if (archive.schema !== NATIVE_CHECKPOINT_ARCHIVE_SCHEMA
    || archive.companyId !== input.candidate.companyId
    || archive.agentId !== input.candidate.agentId
    || archive.issueId !== input.candidate.issueId
    || archive.runId !== input.candidate.runId
    || archive.nativeSessionId !== input.candidate.sessionId
    || !sameCheckpointArchiveManifest(expected, archive.manifest)
    || !sameCheckpointArchiveManifest(expected, carried)) {
    throw new Error("native_checkpoint_archive_verification_mismatch");
  }
  return { versionId: read.versionId };
}

function sameCheckpointArchiveProof(left: NativeCheckpointArchiveProof, right: NativeCheckpointArchiveProof) {
  if (left.runId !== right.runId || left.objectKey !== right.objectKey || left.versionId !== right.versionId
    || left.byteSize !== right.byteSize || left.sha256 !== right.sha256
    || left.parts.length !== right.parts.length) return false;
  const byPart = new Map(right.parts.map(part => [part.part, part]));
  return left.parts.every(part => {
    const other = byPart.get(part.part);
    return other !== undefined && other.bytes === part.bytes && other.sha256 === part.sha256;
  });
}

function sameRetirement(left: NativeCheckpointRetirement, right: NativeCheckpointRetirement) {
  if (left.schema !== right.schema || left.companyId !== right.companyId || left.agentId !== right.agentId
    || left.sessionId !== right.sessionId || left.retiredAt !== right.retiredAt
    || left.runIds.length !== right.runIds.length || left.runIds.some((id, index) => id !== right.runIds[index])
    || !left.archives || !right.archives || left.archives.length !== right.archives.length) return false;
  const byRun = new Map(right.archives.map(proof => [proof.runId, proof]));
  return left.archives.every(proof => {
    const other = byRun.get(proof.runId);
    return other !== undefined && sameCheckpointArchiveProof(proof, other);
  });
}

async function verifyRetiredCheckpointArchive(input: {
  tx: Tx;
  storage: StorageService;
  candidate: NativeCheckpointArchiveCandidate;
  proof: NativeCheckpointArchiveProof;
  signal: AbortSignal;
}): Promise<boolean> {
  const { tx, storage, candidate, proof, signal } = input;
  if (proof.runId !== candidate.runId) return false;
  const head = await storage.headObject(candidate.companyId, proof.objectKey, {
    signal,
    ...(proof.versionId !== null ? { versionId: proof.versionId } : {}),
  });
  if (!head.exists || (head.contentLength !== undefined && head.contentLength !== proof.byteSize)) return false;
  if (proof.versionId !== null && head.versionId !== proof.versionId) return false;
  const object = await readCheckpointArchiveObject(storage, candidate.companyId, proof.objectKey, proof.byteSize,
    signal, proof.versionId !== null ? proof.versionId : undefined);
  if (object.body.length !== proof.byteSize || checkpointArchiveSha256(object.body) !== proof.sha256) return false;
  if (proof.versionId !== null && object.versionId !== proof.versionId) return false;
  let archive: NativeCheckpointArchive;
  try {
    archive = JSON.parse(object.body.toString("utf8")) as NativeCheckpointArchive;
  } catch {
    return false;
  }
  if (archive.schema !== NATIVE_CHECKPOINT_ARCHIVE_SCHEMA
    || archive.companyId !== candidate.companyId
    || archive.agentId !== candidate.agentId
    || archive.issueId !== candidate.issueId
    || archive.runId !== candidate.runId
    || archive.nativeSessionId !== candidate.sessionId) return false;
  const expected = {
    partCount: proof.parts.length,
    totalBytes: proof.parts.reduce((sum, part) => sum + part.bytes, 0),
    parts: proof.parts,
  };
  const carried = Array.isArray(archive.parts) && archive.parts.every(part =>
    typeof part?.part === "string" && typeof part.material === "string")
    ? checkpointArchiveManifest(archive.parts) : null;
  if (!sameCheckpointArchiveManifest(expected, archive.manifest)
    || !carried || !sameCheckpointArchiveManifest(expected, carried)) return false;
  const rows = await tx.select({
    part: nativeRunnerCheckpoints.part,
    material: sql<string>`${nativeRunnerCheckpoints.material}::text`,
  }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, candidate.companyId),
    eq(nativeRunnerCheckpoints.runId, candidate.runId),
  )).orderBy(asc(nativeRunnerCheckpoints.part)).for("update");
  if (rows.length !== proof.parts.length) return false;
  const expectedParts = new Map(proof.parts.map(part => [part.part, part]));
  for (const row of rows) {
    const expectedPart = expectedParts.get(row.part);
    if (!expectedPart) return false;
    if (row.part === "header") {
      let material: unknown;
      try { material = JSON.parse(row.material); } catch { return false; }
      if (!readNativeCheckpointRetirement(material, { companyId: candidate.companyId, runId: candidate.runId })) return false;
      continue;
    }
    if (Buffer.byteLength(row.material, "utf8") !== expectedPart.bytes
      || checkpointArchiveSha256(row.material) !== expectedPart.sha256) return false;
  }
  return true;
}

async function writeVerifiedCheckpointArchive(input: {
  storage: StorageService;
  candidate: NativeCheckpointArchiveCandidate;
  rows: readonly NativeCheckpointArchiveRow[];
}): Promise<NativeCheckpointArchiveProof> {
  const objectKey = nativeCheckpointArchiveObjectKey({
    companyId: input.candidate.companyId,
    nativeSessionId: input.candidate.sessionId,
    runId: input.candidate.runId,
    attemptId: randomUUID(),
  });
  const body = buildCheckpointArchiveBody(input.candidate, input.rows, new Date());
  const signal = AbortSignal.timeout(60_000);
  const written = await input.storage.putFile({
    companyId: input.candidate.companyId,
    namespace: NATIVE_CHECKPOINT_ARCHIVE_PREFIX,
    objectKey,
    originalFilename: `${input.candidate.runId}.json`,
    contentType: "application/json",
    body,
    signal,
  });
  if (written.objectKey !== objectKey || written.byteSize !== body.length
    || written.sha256 !== checkpointArchiveSha256(body)) {
    throw new Error("native_checkpoint_archive_put_receipt_mismatch");
  }
  const verified = await verifyCheckpointArchiveExport({
    storage: input.storage,
    candidate: input.candidate,
    objectKey,
    rows: input.rows,
    put: { byteSize: written.byteSize, sha256: written.sha256 },
    signal,
  });
  return {
    runId: input.candidate.runId,
    objectKey,
    versionId: verified.versionId,
    byteSize: written.byteSize,
    sha256: written.sha256,
    parts: checkpointArchiveManifest(input.rows).parts,
  };
}

async function sessionRetentionBlocker(
  tx: Tx,
  input: { scopeDigest: string | null; identity: SessionIdentity; closedBefore: Date; checkpoint?: boolean },
): Promise<{ reason: string } | { companyId: string; agentId: string; runIds: string[]; issueIds: string[]; closedAt: number }> {
  const [owner] = await tx
    .select({ companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId })
    .from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, input.identity.runId));
  if (!owner) return { reason: "run_missing" };
  const runs = await tx
    .select({
      id: heartbeatRuns.id,
      status: heartbeatRuns.status,
      finishedAt: heartbeatRuns.finishedAt,
      incompleteRecovery: sql<boolean>`(${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery'->>'schema' = 'paperclip.native-controller-recovery.v1'
        and ${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery'->'checkpoint' = 'null'::jsonb) is true`,
      issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId})`,
    })
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, owner.companyId),
        eq(heartbeatRuns.agentId, owner.agentId),
        eq(heartbeatRuns.nativeSessionId, input.identity.normalizedSessionId),
      ),
    );
  if (runs.some((run) => LIVE_RUN_STATUSES.includes(run.status) || !run.finishedAt)) {
    return { reason: "live_run" };
  }
  if (runs.some(run => run.incompleteRecovery)) return { reason: "native_recovery_incomplete" };
  if (input.checkpoint && runs.some(run => run.finishedAt! >= input.closedBefore)) return { reason: "recent_run" };
  const issueIds = [...new Set(runs.map((run) => run.issueId).filter((id): id is string => Boolean(id)))];
  if (issueIds.length === 0) return { reason: "issue_unknown" };
  const issueQuery = tx
    .select({
      id: issues.id,
      status: issues.status,
      executionRunId: issues.executionRunId,
      closedAt: sql<Date | null>`coalesce(${issues.completedAt}, ${issues.cancelledAt})`,
    })
    .from(issues)
    .where(and(eq(issues.companyId, owner.companyId), inArray(issues.id, issueIds)));
  const issueRows = await issueQuery.for("share");
  if (issueRows.length !== issueIds.length) return { reason: "issue_unknown" };
  for (const issue of issueRows) {
    if (!CLOSED_ISSUE_STATUSES.includes(issue.status)) return { reason: "issue_open" };
    if (input.checkpoint && issue.executionRunId) return { reason: "live_run" };
    const closedAt = issue.closedAt ? new Date(issue.closedAt) : null;
    if (!closedAt || closedAt >= input.closedBefore) return { reason: "recently_closed" };
  }
  const runIds = runs.map((run) => run.id);
  const finalizationQuery = tx
    .select({ phase: nativeRunFinalizations.phase, recoveryState: nativeRunFinalizations.recoveryState,
      leaseOwner: nativeRunFinalizations.leaseOwner })
    .from(nativeRunFinalizations)
    .where(inArray(nativeRunFinalizations.runId, runIds))
    .orderBy(asc(nativeRunFinalizations.runId));
  const finalizations = await (input.checkpoint ? finalizationQuery.for("update") : finalizationQuery);
  if ((input.checkpoint && finalizations.length !== runIds.length)
    || finalizations.some(row => !SETTLED_FINALIZATION_PHASES.includes(row.phase) || row.leaseOwner)) {
    return { reason: "pending_finalization" };
  }
  const leaseReferences = [
    inArray(environmentLeases.heartbeatRunId, runIds),
  ];
  if (input.scopeDigest) leaseReferences.push(
    sql`${environmentLeases.metadata}->'nativeHarnessBackup'->>'sessionScopeSha256' = ${input.scopeDigest}`,
  );
  if (input.checkpoint) leaseReferences.push(
    inArray(environmentLeases.issueId, issueIds),
    and(eq(environmentLeases.companyId, owner.companyId),
      sql`${environmentLeases.metadata}->'nativeHarnessBackup'->>'normalizedSessionId' = ${input.identity.normalizedSessionId}`)!,
  );
  if (input.identity.environmentLeaseId) {
    leaseReferences.push(eq(environmentLeases.id, input.identity.environmentLeaseId));
  }
  const [lease] = await tx
    .select({ id: environmentLeases.id })
    .from(environmentLeases)
    .where(and(inArray(environmentLeases.status, LIVE_LEASE_STATUSES), or(...leaseReferences)))
    .limit(1);
  if (lease) return { reason: "live_lease" };
  return { ...owner, runIds, issueIds, closedAt: issueRows.reduce((latest, issue) => Math.max(latest, new Date(issue.closedAt!).getTime()), Number.NEGATIVE_INFINITY) };
}

async function hasLiveRun(db: Db, owner: { companyId: string; agentId: string }, sessionId: string) {
  const [run] = await db
    .select({ id: heartbeatRuns.id })
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, owner.companyId),
        eq(heartbeatRuns.agentId, owner.agentId),
        eq(heartbeatRuns.nativeSessionId, sessionId),
        or(inArray(heartbeatRuns.status, LIVE_RUN_STATUSES), isNull(heartbeatRuns.finishedAt)),
      ),
    )
    .limit(1);
  return Boolean(run);
}

export function nativeHarnessBackupExpirationService(
  db: Db,
  defaults: NativeHarnessBackupExpirationOptions = {},
) {
  const includeBackups = defaults.duty !== "evidence";
  const includeEvidence = defaults.duty !== "backups";
  let cursor: string | null = null;
  let resume: { scope: string; archive: string } | null = null;
  let quarantineCursor: string | null = null;
  let phase: "sessions" | "quarantine" = "sessions";
  let passActive = false;
  let evidencePass = false;
  let evidenceDueAt = 0;
  let passDueAt = Number.POSITIVE_INFINITY;
  let checkpointCursor: string | null = null;
  let durableBackupCursor: string | null = null;
  let checkpointsEnumerated = false;

  // Age and supersession are not proof of a complete, independently readable copy.
  // Report from the database only, even for rows retired by a previous release.
  async function reportDurableBackups(options: {
    closedBefore: Date; maxEntries: number; shouldContinue: () => boolean;
  }, result: NativeHarnessBackupExpirationResult) {
    const candidates = await db.select({ id: nativeHarnessBackups.id, scopeDigest: nativeHarnessBackups.scopeDigest,
      manifestSha256: nativeHarnessBackups.manifestSha256, updatedAt: nativeHarnessBackups.updatedAt,
      companyId: nativeHarnessBackups.companyId, runId: nativeHarnessBackups.runId, survivingRunId: heartbeatRuns.id,
      sessionId: heartbeatRuns.nativeSessionId, status: nativeHarnessBackups.status })
      .from(nativeHarnessBackups).leftJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeHarnessBackups.runId))
      .where(and(durableBackupCursor ? gt(nativeHarnessBackups.id, durableBackupCursor) : undefined,
        or(eq(nativeHarnessBackups.status, "retired"), lt(nativeHarnessBackups.createdAt, options.closedBefore))))
      .orderBy(asc(nativeHarnessBackups.id)).limit(options.maxEntries + 1);
    const assessments = await assessSessionRetention(db, candidates.slice(0, options.maxEntries)
      .filter(candidate => candidate.survivingRunId && candidate.sessionId && !["retired", "pending", "superseded"].includes(candidate.status))
      .map(candidate => ({ key: candidate.id, scopeDigest: candidate.scopeDigest,
        identity: { runId: candidate.runId, normalizedSessionId: candidate.sessionId!, environmentLeaseId: null } })),
    { closedBefore: options.closedBefore, checkpoint: true });
    let processed = 0;
    for (const candidate of candidates) {
      if (!options.shouldContinue() || processed++ >= options.maxEntries) {
        result.truncated = true; return;
      }
      durableBackupCursor = candidate.id;
      result.checked++;
      if (candidate.status === "retired") {
        result.skipped.already_retired = (result.skipped.already_retired ?? 0) + 1;
        continue;
      }
      if (candidate.survivingRunId && !candidate.sessionId) continue;
      try {
        if (candidate.status === "pending" || candidate.status === "superseded") {
          if (await isObsoleteNativeHarnessBackup(db, candidate, options.closedBefore)) result.candidates++;
          continue;
        }
        if (candidate.survivingRunId) {
          if (assessments.get(candidate.id)?.reason) continue;
          const [recent] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(
            eq(nativeHarnessBackups.companyId, candidate.companyId), eq(nativeHarnessBackups.scopeDigest, candidate.scopeDigest),
            gte(nativeHarnessBackups.createdAt, options.closedBefore))).limit(1);
          if (recent) continue;
        }
        result.candidates++;
      } catch (err) {
        result.failed++;
        logger.warn({ err, backupId: candidate.id }, "could not assess durable native harness backup");
      }
    }
    durableBackupCursor = null;
  }

  async function expireCheckpoints(options: {
    closedBefore: Date; dryRun: boolean; maxEntries: number; maxRemovals: number; shouldContinue: () => boolean;
  }, result: NativeHarnessBackupExpirationResult) {
    // The partial header index enumerates retained checkpoints without reading
    // event payloads or scanning runs that have no checkpoint left to expire.
    const candidates = await db.select({ runId: heartbeatRuns.id, companyId: heartbeatRuns.companyId, sessionId: heartbeatRuns.nativeSessionId,
      retirement: sql<Record<string, unknown> | null>`case when ${nativeRunnerCheckpoints.material}->>'schema' like 'paperclip.native-runner-checkpoint-retirement.%' then ${nativeRunnerCheckpoints.material} else null end` })
      .from(nativeRunnerCheckpoints)
      .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, nativeRunnerCheckpoints.runId))
      .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId))
      .where(and(
        sql`${nativeRunnerCheckpoints.part} = 'header'`,
        checkpointCursor ? gt(nativeRunnerCheckpoints.runId, checkpointCursor) : undefined,
        lt(heartbeatRuns.finishedAt, options.closedBefore),
        inArray(nativeRunFinalizations.phase, SETTLED_FINALIZATION_PHASES),
        isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.recoveryState),
      ))
      .orderBy(asc(nativeRunnerCheckpoints.runId)).limit(options.maxEntries + 1);
    const assessments = await assessSessionRetention(db, candidates.slice(0, options.maxEntries)
      .filter(candidate => candidate.sessionId && !candidate.retirement)
      .map(candidate => ({ key: candidate.runId, scopeDigest: null,
        identity: { runId: candidate.runId, normalizedSessionId: candidate.sessionId!, environmentLeaseId: null } })),
    { closedBefore: options.closedBefore, checkpoint: true });
    let processed = 0;
    let removed = 0;
    let resolvedStorage: StorageService | null | undefined;
    const getStorage = () => resolvedStorage === undefined
      ? (resolvedStorage = defaults.storage ?? durableNativeHarnessStorage())
      : resolvedStorage;
    const lockFamilyFinalizations = async (tx: Tx, runIds: string[]) => {
      if (runIds.length === 0) return;
      await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .where(inArray(nativeRunFinalizations.runId, runIds))
        .orderBy(asc(nativeRunFinalizations.runId)).for("update");
    };
    const verifyUnderLocks = async (tx: Tx, retirement: NativeCheckpointRetirement, runId: string) => {
      const proof = retirement.archives?.find(entry => entry.runId === runId);
      if (!proof) return null;
      const [header] = await tx.select({ companyId: nativeRunnerCheckpoints.companyId,
        issueId: nativeRunnerCheckpoints.issueId, runId: nativeRunnerCheckpoints.runId,
        material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints).where(and(
          eq(nativeRunnerCheckpoints.companyId, retirement.companyId),
          eq(nativeRunnerCheckpoints.runId, runId),
          eq(nativeRunnerCheckpoints.part, "header"))).for("update");
      if (!header) return null;
      const current = readNativeCheckpointRetirement(header.material, { companyId: retirement.companyId, runId });
      if (!current || !current.archives || !sameRetirement(current, retirement)) return null;
      const currentProof = current.archives.find(entry => entry.runId === runId);
      if (!currentProof) return null;
      const storage = getStorage();
      if (!storage) throw new Error("native_checkpoint_archive_storage_unavailable");
      const verified = await verifyRetiredCheckpointArchive({
        tx, storage,
        candidate: { companyId: retirement.companyId, agentId: retirement.agentId,
          issueId: header.issueId, runId, sessionId: retirement.sessionId },
        proof: currentProof,
        signal: AbortSignal.timeout(60_000),
      });
      return verified ? { header, currentProof } : null;
    };
    for (const candidate of candidates) {
      if (!options.shouldContinue() || processed >= options.maxEntries || removed >= options.maxRemovals) {
        result.truncated = true;
        return;
      }
      processed++;
      checkpointCursor = candidate.runId;
      if (!candidate.sessionId) continue; // Unknown identity is never expiration evidence.
      const assessment = assessments.get(candidate.runId);
      if (assessment && (assessment.reason || assessment.resumable
        || assessment.runIds.length > MAX_NATIVE_CHECKPOINT_RETIREMENT_RUNS)) continue;
      try {
        let retirement: NativeCheckpointRetirement | null = null;
        try {
          retirement = await db.transaction(async tx => {
            const [ownerRun] = await tx.select({ companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId })
              .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, candidate.runId),
                eq(heartbeatRuns.companyId, candidate.companyId)));
            if (!ownerRun) return null;
            const familyRuns = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
              eq(heartbeatRuns.companyId, ownerRun.companyId),
              eq(heartbeatRuns.agentId, ownerRun.agentId),
              eq(heartbeatRuns.nativeSessionId, candidate.sessionId!),
            )).orderBy(asc(heartbeatRuns.id));
            await lockFamilyFinalizations(tx, familyRuns.map(run => run.id));
            const [header] = await tx.select({ companyId: nativeRunnerCheckpoints.companyId,
              runId: nativeRunnerCheckpoints.runId, material: nativeRunnerCheckpoints.material })
              .from(nativeRunnerCheckpoints).where(and(
                eq(nativeRunnerCheckpoints.companyId, candidate.companyId),
                eq(nativeRunnerCheckpoints.runId, candidate.runId),
                eq(nativeRunnerCheckpoints.part, "header"))).for("update");
            if (!header) return null;
            const existing = readNativeCheckpointRetirement(header.material, candidate);
            if (existing) {
              if (existing.sessionId !== candidate.sessionId) throw new Error("native_runner_checkpoint_retirement_invalid");
              if (!existing.archives) {
                result.skipped.checkpoint_retirement_without_proof =
                  (result.skipped.checkpoint_retirement_without_proof ?? 0) + 1;
                return null;
              }
              result.checkpointCandidates++;
              return existing;
            }
            const blocker = await sessionRetentionBlocker(tx, {
              scopeDigest: null, checkpoint: true, closedBefore: options.closedBefore,
              identity: { runId: candidate.runId, normalizedSessionId: candidate.sessionId!, environmentLeaseId: null },
            });
            if ("reason" in blocker || blocker.runIds.length > MAX_NATIVE_CHECKPOINT_RETIREMENT_RUNS) return null;
            const [resume] = await tx.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(and(
              eq(agentTaskSessions.companyId, blocker.companyId), eq(agentTaskSessions.agentId, blocker.agentId),
              or(inArray(agentTaskSessions.lastRunId, blocker.runIds),
                sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${candidate.sessionId}`),
            )).limit(1);
            if (resume) return null;
            result.checkpointCandidates++;
            if (options.dryRun) return null;
            const storage = getStorage();
            if (!storage) throw new CheckpointArchiveFailure("native_checkpoint_archive_storage_unavailable");
            const family = await tx.select({
              runId: heartbeatRuns.id,
              companyId: heartbeatRuns.companyId,
              agentId: heartbeatRuns.agentId,
              issueId: sql<string>`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId})`,
              sessionId: heartbeatRuns.nativeSessionId,
            }).from(heartbeatRuns).where(and(
              eq(heartbeatRuns.companyId, blocker.companyId),
              inArray(heartbeatRuns.id, blocker.runIds),
            ));
            const archives: NativeCheckpointArchiveProof[] = [];
            for (const runId of blocker.runIds) {
              try {
                const run = family.find(row => row.runId === runId);
                if (!run || !run.issueId || !run.sessionId) throw new CheckpointArchiveFailure("native_checkpoint_archive_binding_missing");
                const rows = await readCheckpointArchiveRows(tx, {
                  companyId: run.companyId,
                  agentId: run.agentId,
                  issueId: run.issueId,
                  runId: run.runId,
                  sessionId: run.sessionId,
                });
                archives.push(await writeVerifiedCheckpointArchive({
                  storage,
                  candidate: {
                    companyId: run.companyId,
                    agentId: run.agentId,
                    issueId: run.issueId,
                    runId: run.runId,
                    sessionId: run.sessionId,
                  },
                  rows,
                }));
              } catch (error) {
                if (error instanceof CheckpointArchiveFailure) throw error;
                throw new CheckpointArchiveFailure(error instanceof Error ? error.message : "native_checkpoint_archive_failed", error);
              }
            }
            // Serialize with checkpoint writers and retire every old authority for
            // this session, including a predecessor authorized for warm handoff.
            await tx.update(nativeRunFinalizations).set({
              controllerGeneration: sql`${nativeRunFinalizations.controllerGeneration} + 1`,
            }).where(inArray(nativeRunFinalizations.runId, blocker.runIds));
            const retired = nativeCheckpointRetirement({ companyId: blocker.companyId, agentId: blocker.agentId,
              sessionId: candidate.sessionId!, runIds: blocker.runIds, archives });
            await tx.update(nativeRunnerCheckpoints).set({ material: retired, updatedAt: new Date() }).where(and(
              eq(nativeRunnerCheckpoints.companyId, blocker.companyId), inArray(nativeRunnerCheckpoints.runId, blocker.runIds),
              eq(nativeRunnerCheckpoints.part, "header")));
            return retired;
          });
        } catch (error) {
          if (error instanceof CheckpointArchiveFailure) {
            result.failed++;
            checkpointCursor = null;
            logger.warn({ err: error.original ?? error, runId: candidate.runId },
              "native checkpoint archive export failed; pass aborted with rows unchanged");
            return;
          }
          throw error;
        }
        if (!retirement) continue;
        if (options.dryRun) continue;
        if (!retirement.archives?.some(entry => entry.runId === candidate.runId)) continue;
        const preflight = await db.transaction(async tx => {
          await lockFamilyFinalizations(tx, retirement.runIds);
          return verifyUnderLocks(tx, retirement, candidate.runId);
        });
        if (!preflight) continue;
        const storage = getStorage();
        if (!storage) throw new Error("native_checkpoint_archive_storage_unavailable");
        for (const runId of retirement.runIds) await releaseExpiredNativeProviderArtifactRun({ db, storage,
          companyId: retirement.companyId, runId, signal: AbortSignal.timeout(60_000) });
        const expired = await db.transaction(async tx => {
          await lockFamilyFinalizations(tx, retirement.runIds);
          const verified = await verifyUnderLocks(tx, retirement, candidate.runId);
          if (!verified) return false;
          const rows = await tx.delete(nativeRunnerCheckpoints).where(and(eq(nativeRunnerCheckpoints.companyId, retirement.companyId),
            eq(nativeRunnerCheckpoints.runId, candidate.runId))).returning({ part: nativeRunnerCheckpoints.part });
          return rows.length > 0;
        });
        if (expired) { removed++; result.expiredCheckpoints++; }
      } catch (err) {
        result.failed++;
        logger.warn({ err, runId: candidate.runId }, "native runner checkpoint expiration skipped a run");
      }
    }
    checkpointCursor = null;
  }

  async function settleLeftovers(backupRoot: string) {
    const current = path.join(backupRoot, "current");
    for (const name of (await fs.readdir(backupRoot).catch(missingPath)) ?? []) {
      const target = path.join(backupRoot, name);
      if (name.startsWith(RETIRING_PREFIX) && UUID_PATTERN.test(name.slice(RETIRING_PREFIX.length))) {
        if (!(await isRealDirectory(current))) await fs.rename(target, current);
        else await removeBackupTree(target);
      } else if (name.startsWith(EXPIRED_PREFIX) && UUID_PATTERN.test(name.slice(EXPIRED_PREFIX.length))) {
        await removeBackupTree(target);
      }
    }
  }

  async function expireSession(
    root: string,
    scopeDigest: string,
    options: Required<Pick<NativeHarnessBackupExpirationOptions, "dryRun" | "isSessionBusy">> & {
      closedBefore: Date;
    },
    result: NativeHarnessBackupExpirationResult,
  ) {
    const skip = (reason: string) => {
      result.skipped[reason] = (result.skipped[reason] ?? 0) + 1;
    };
    const backupRoot = path.join(root, "failover-backups");
    const current = path.join(backupRoot, "current");
    if (!options.dryRun) await settleLeftovers(backupRoot);
    if (!(await isRealDirectory(current))) return skip("no_backup");
    if (await fs.lstat(path.join(root, "cleanup-activation.json")).then(() => true, () => false)) {
      return skip("cleanup_active");
    }
    if (options.isSessionBusy(scopeDigest)) return skip("session_active");
    const backupStat = await fs.stat(current);
    if (backupStat.mtime >= options.closedBefore) return skip("recent_backup");
    const identity = await readSessionIdentity(root);
    if (!identity) return skip("identity_unknown");

    const bytes = await allocatedBytes(current);
    const id = randomUUID();
    const retiring = path.join(backupRoot, `${RETIRING_PREFIX}${id}`);
    const trash = path.join(backupRoot, `${EXPIRED_PREFIX}${id}`);
    let retired = false;
    let decision: { reason: string } | { cleared: number; bytes: number };
    try {
      decision = await db.transaction(async (tx) => {
        const blocker = await sessionRetentionBlocker(tx, {
          scopeDigest, identity, closedBefore: options.closedBefore,
        });
        if ("reason" in blocker) return blocker;
        if ((await fs.stat(current)).mtime >= options.closedBefore) return { reason: "recent_backup" };
        if (options.dryRun) return { cleared: 0, bytes };
        if (options.isSessionBusy(scopeDigest)) return { reason: "session_active" };
        await notifyExternalConversationSettlement(tx, { companyId: blocker.companyId });
        await fs.rename(current, retiring);
        retired = true;
        if (await hasLiveRun(tx as unknown as Db, blocker, identity.normalizedSessionId)) {
          await fs.rename(retiring, current);
          retired = false;
          return { reason: "live_run" };
        }
        const cleared = await tx.delete(agentTaskSessions).where(and(
          eq(agentTaskSessions.companyId, blocker.companyId),
          eq(agentTaskSessions.agentId, blocker.agentId),
          sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${identity.normalizedSessionId}`,
        )).returning({ id: agentTaskSessions.id });
        return { cleared: cleared.length, bytes };
      });
    } catch (error) {
      if (retired) await fs.rename(retiring, current);
      throw error;
    }
    if ("reason" in decision) return skip(decision.reason);
    result.candidates++;
    result.candidateBytes += decision.bytes;
    if (options.dryRun) return;
    result.clearedTaskSessions += decision.cleared;
    await fs.rename(retiring, trash);
    await removeBackupTree(trash);
    result.expired++;
    result.reclaimedBytes += decision.bytes;
  }

  async function removeExpiredLeftovers(parent: string, context: EvidenceContext, result: NativeHarnessBackupExpirationResult) {
    for (const name of await fs.readdir(parent).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return [] as string[];
      throw error;
    })) {
      if (!name.startsWith(EXPIRED_PREFIX) || !UUID_PATTERN.test(name.slice(EXPIRED_PREFIX.length))) continue;
      if (!context.canInspect()) {
        context.dueAt(context.now);
        return;
      }
      result.checked++;
      await removeBackupTree(path.join(parent, name));
    }
  }

  async function retireEvidence(
    parent: string,
    name: string,
    scopeDigest: string,
    stampedAt: number,
    context: EvidenceContext,
    result: NativeHarnessBackupExpirationResult,
  ) {
    const skip = (reason: string) => {
      result.skipped[reason] = (result.skipped[reason] ?? 0) + 1;
    };
    const target = path.join(parent, name);
    const stat = await fs.lstat(target).catch(missingPath);
    if (path.dirname(target) !== parent || !stat?.isDirectory()) {
      return skip("unsafe_path");
    }
    const createdAt = stampedAt > 0 && stampedAt <= context.now ? stampedAt : stat.mtimeMs;
    if (createdAt >= context.retainedBefore) {
      context.dueAt(createdAt + context.retentionMs + 1);
      return skip("recent_evidence");
    }
    if (context.isSessionBusy(scopeDigest)) {
      context.retry();
      return skip("session_active");
    }
    const bytes = await allocatedBytes(target);
    result.evidenceCandidates++;
    result.evidenceCandidateBytes += bytes;
    if (context.dryRun) return;
    if (context.isSessionBusy(scopeDigest)) {
      context.retry();
      return skip("session_active");
    }
    const trash = path.join(parent, `${EXPIRED_PREFIX}${randomUUID()}`);
    await fs.rename(target, trash);
    await removeBackupTree(trash);
    result.evidenceRemoved++;
    result.evidenceReclaimedBytes += bytes;
  }

  async function retireContinuityBreaks(
    root: string,
    scopeDigest: string,
    resumeAfter: string | null,
    context: EvidenceContext,
    result: NativeHarnessBackupExpirationResult,
  ): Promise<string | null> {
    const parent = path.join(root, "continuity-breaks");
    const stat = await fs.lstat(parent).catch(missingPath);
    if (!stat) return null;
    if (!stat.isDirectory()) {
      result.skipped.unsafe_path = (result.skipped.unsafe_path ?? 0) + 1;
      return null;
    }
    if (!context.dryRun) await removeExpiredLeftovers(parent, context, result);
    let last = resumeAfter ?? "";
    const names = (await fs.readdir(parent)).filter((name) => name > last).sort();
    for (const name of names) {
      const match = CONTINUITY_ARCHIVE_PATTERN.exec(name);
      if (!match) continue;
      if (!context.canInspect()) return last;
      result.checked++;
      last = name;
      try {
        await retireEvidence(parent, name, scopeDigest, Number(match[1]), context, result);
      } catch (err) {
        result.failed++;
        context.retry();
        logger.warn({ err, scope: scopeDigest }, "native runner evidence retention skipped a continuity archive");
      }
    }
    if (!context.dryRun) await fs.rmdir(parent).catch(() => undefined);
    return null;
  }

  async function retireQuarantine(
    base: string,
    context: EvidenceContext,
    result: NativeHarnessBackupExpirationResult,
  ): Promise<boolean> {
    const parent = path.join(base, "quarantine");
    const stat = await fs.lstat(parent).catch(missingPath);
    if (!stat) return true;
    if (!stat.isDirectory()) {
      result.skipped.unsafe_path = (result.skipped.unsafe_path ?? 0) + 1;
      return true;
    }
    if (!context.dryRun && quarantineCursor === null) await removeExpiredLeftovers(parent, context, result);
    const names = (await fs.readdir(parent)).sort();
    const pending = quarantineCursor ? names.filter((name) => name > quarantineCursor!) : names;
    for (const name of pending) {
      const match = QUARANTINE_PATTERN.exec(name);
      const cleanupArchive = QUARANTINE_CLEANUP_PATTERN.test(name);
      if (!match && !cleanupArchive) continue;
      if (!context.canInspect()) return false;
      result.checked++;
      quarantineCursor = name;
      if (!match) {
        result.skipped.cleanup_archive = (result.skipped.cleanup_archive ?? 0) + 1;
        continue;
      }
      try {
        await retireEvidence(parent, name, match[1]!, Number(match[2]), context, result);
      } catch (err) {
        result.failed++;
        context.retry();
        logger.warn({ err, scope: match[1] }, "native runner evidence retention skipped a quarantine entry");
      }
    }
    quarantineCursor = null;
    return true;
  }

  function noteEvidence(writtenAt: number) {
    evidenceDueAt = Math.min(evidenceDueAt, writtenAt + evidenceRetentionMs() + (defaults.duty === "evidence" ? 1 : 0));
  }

  function evidenceRetentionMs(options: NativeHarnessBackupExpirationOptions = {}) {
    return Math.max(
      1,
      options.evidenceRetentionDays ?? defaults.evidenceRetentionDays ?? NATIVE_RUNNER_EVIDENCE_RETENTION_DEFAULT_DAYS,
    ) * DAY_MS;
  }

  async function tick(options: NativeHarnessBackupExpirationOptions = {}) {
    const closedForDays = Math.max(
      1,
      options.closedForDays ?? defaults.closedForDays ?? NATIVE_HARNESS_BACKUP_EXPIRATION_DEFAULT_DAYS,
    );
    const retentionMs = evidenceRetentionMs(options);
    const dryRun = options.dryRun ?? defaults.dryRun ?? false;
    const maxEntries = Math.max(1, options.maxEntries ?? defaults.maxEntries ?? 200);
    const maxRemovals = Math.max(1, options.maxRemovals ?? defaults.maxRemovals ?? 50);
    const shouldContinue = options.shouldContinue ?? defaults.shouldContinue ?? (() => true);
    const isSessionBusy = options.isSessionBusy ?? defaults.isSessionBusy ?? nativeSessionScopeDigestIsBusy;
    const base = path.resolve(options.stateBase ?? defaults.stateBase ?? nativeHarnessStateBase());
    const now = (options.now ?? defaults.now ?? new Date()).getTime();
    const closedBefore = new Date(now - closedForDays * DAY_MS);
    const result = emptyResult();
    const hasBudget = () => shouldContinue() && result.candidates + result.evidenceCandidates < maxRemovals;
    if (!passActive && !includeBackups && evidenceDueAt > now) return result;
    if (!passActive) {
      passActive = true;
      evidencePass = includeEvidence && evidenceDueAt <= now;
      if (evidencePass) {
        evidenceDueAt = Number.POSITIVE_INFINITY;
        passDueAt = Number.POSITIVE_INFINITY;
      }
    }
    const context: EvidenceContext = {
      dryRun,
      isSessionBusy,
      now,
      retentionMs,
      retainedBefore: now - retentionMs,
      canInspect: () => hasBudget() && result.checked < maxEntries,
      dueAt: (at) => {
        passDueAt = Math.min(passDueAt, at);
      },
      retry: () => {
        passDueAt = Math.min(passDueAt, now + (defaults.duty === "evidence" ? 60 * 60_000 : 0));
      },
    };

    if (phase === "sessions") {
      const names = (await fs.readdir(base).catch((error: NodeJS.ErrnoException) => {
        if (error.code === "ENOENT") return [] as string[];
        throw error;
      }))
        .filter((name) => SCOPE_PATTERN.test(name))
        .sort();
      const pending = cursor ? names.filter((name) => name > cursor!) : names;
      for (const name of pending) {
        if (!hasBudget() || result.checked >= maxEntries) {
          result.truncated = true;
          break;
        }
        const resumeAfter = resume?.scope === name ? resume.archive : null;
        if (resume && name >= resume.scope) resume = null;
        if (resumeAfter === null) result.checked++;
        const previous = cursor;
        cursor = name;
        const root = path.join(base, name);
        try {
          if (path.dirname(root) !== base || !(await isRealDirectory(root))) {
            result.skipped.unsafe_path = (result.skipped.unsafe_path ?? 0) + 1;
            continue;
          }
        } catch (err) {
          result.failed++;
          context.retry();
          logger.warn({ err, scope: name }, "native runner retention could not inspect a session root");
          continue;
        }
        if (resumeAfter === null && includeBackups) {
          try {
            await expireSession(root, name, { dryRun, isSessionBusy, closedBefore }, result);
          } catch (err) {
            result.failed++;
            logger.warn({ err, scope: name }, "native harness backup expiration skipped a session");
          }
        }
        if (!evidencePass) continue;
        let stoppedAt: string | null = null;
        try {
          stoppedAt = await retireContinuityBreaks(root, name, resumeAfter, context, result);
        } catch (err) {
          result.failed++;
          context.retry();
          logger.warn({ err, scope: name }, "native runner evidence retention skipped a session");
        }
        if (stoppedAt !== null) {
          resume = { scope: name, archive: stoppedAt };
          cursor = previous;
          result.truncated = true;
          break;
        }
      }
      if (result.truncated) return result;
      cursor = null;
      if (!evidencePass) {
        passActive = false;
        return result;
      }
      phase = "quarantine";
    }
    try {
      if (!(await retireQuarantine(base, context, result))) {
        result.truncated = true;
        return result;
      }
    } catch (err) {
      result.failed++;
      context.retry();
      quarantineCursor = null;
      logger.warn({ err }, "native runner evidence retention skipped quarantine");
    }
    phase = "sessions";
    passActive = false;
    evidencePass = false;
    evidenceDueAt = Math.min(evidenceDueAt, passDueAt);
    return result;
  }

  function nextEvidenceAt() {
    if (passActive) return Date.now();
    return Number.isFinite(evidenceDueAt) ? evidenceDueAt : null;
  }

  async function tickCheckpoints(options: NativeHarnessBackupExpirationOptions = {}) {
    const closedForDays = Math.max(1, options.closedForDays ?? defaults.closedForDays ?? NATIVE_HARNESS_BACKUP_EXPIRATION_DEFAULT_DAYS);
    const result = emptyResult();
    const shouldContinue = options.shouldContinue ?? defaults.shouldContinue ?? (() => true);
    if (!shouldContinue()) return { ...result, truncated: true };
    const pass = {
      closedBefore: new Date((options.now ?? defaults.now ?? new Date()).getTime() - closedForDays * DAY_MS),
      dryRun: options.dryRun ?? defaults.dryRun ?? false,
      maxEntries: Math.max(1, options.maxEntries ?? defaults.maxEntries ?? 200),
      maxRemovals: Math.max(1, options.maxRemovals ?? defaults.maxRemovals ?? 50),
      shouldContinue,
    };
    if (!checkpointsEnumerated) {
      await expireCheckpoints(pass, result);
      if (result.truncated) return result;
      checkpointsEnumerated = true;
    }
    await reportDurableBackups(pass, result);
    if (!result.truncated) checkpointsEnumerated = false;
    return result;
  }

  function registerCheckpointExpiration(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) {
    // Opportunistic startup retention, not a recurring expiry obligation. A
    // protected/recent checkpoint is reconsidered on the next server startup.
    // Persisted rows remain safe; seven days is a minimum age, not a deadline.
    let pending = true;
    let retryFailedPage = false;
    let failedPasses = 0;
    const failedPass = (err?: unknown) => {
      pending = ++failedPasses < CHECKPOINT_EXPIRATION_MAX_FAILED_PASSES;
      logger.warn({ err, failedPasses }, pending
        ? "startup checkpoint expiration will retry a failed pass"
        : "startup checkpoint expiration retries exhausted; retained checkpoints deferred to next startup");
    };
    return coordinator.register(DELIVERY_QUEUES.nativeCheckpointExpiration, {
      retryMs: 1000,
      pausePassiveMaintenance: true,
      run: async () => {
        if (!pending) return;
        try {
          const result = await tickCheckpoints();
          retryFailedPage ||= result.failed > 0;
          pending = result.truncated || retryFailedPage;
          if (!result.truncated) {
            if (retryFailedPage) failedPass();
            retryFailedPage = false;
          }
          if (result.checked || result.checkpointCandidates || result.failed) logger.info(result, "startup native checkpoint expiration");
        } catch (err) {
          // Candidate-query failures need the same finite startup budget as
          // per-row failures; the shared coordinator otherwise retries forever.
          failedPass(err);
        }
      },
      hasPending: async () => pending,
    });
  }

  async function resolveBackupScope(scope: NativeHarnessBackupExpirationScope) {
    let runId = scope.runId;
    let issueId = scope.issueId;
    let scopeDigest = scope.scopeDigest;
    if (scope.leaseId) {
      const [lease] = await db.select({ runId: environmentLeases.heartbeatRunId, issueId: environmentLeases.issueId,
        scopeDigest: sql<string | null>`${environmentLeases.metadata}->'nativeHarnessBackup'->>'sessionScopeSha256'`,
      }).from(environmentLeases).where(and(eq(environmentLeases.companyId, scope.companyId), eq(environmentLeases.id, scope.leaseId)));
      runId = lease?.runId ?? runId; issueId = lease?.issueId ?? issueId;
      scopeDigest = lease?.scopeDigest && SCOPE_PATTERN.test(lease.scopeDigest) ? lease.scopeDigest : scopeDigest;
    }
    const [run] = runId ? await db.select({ agentId: heartbeatRuns.agentId, sessionId: heartbeatRuns.nativeSessionId,
      issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId})`,
    }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, runId))) : [];
    return { runId, issueId: run?.issueId ?? issueId, agentId: run?.agentId ?? scope.agentId,
      sessionId: run?.sessionId ?? scope.sessionId, scopeDigest };
  }

  async function reconcileBackup(scopeDigest: string) {
    const base = path.resolve(defaults.stateBase ?? nativeHarnessStateBase());
    const root = path.join(base, scopeDigest);
    if (!SCOPE_PATTERN.test(scopeDigest) || !(await isRealDirectory(root))) return null;
    const backupRoot = path.join(root, "failover-backups");
    if (!(await isRealDirectory(backupRoot))) return null;
    if (!defaults.dryRun) await settleLeftovers(backupRoot);
    const current = path.join(backupRoot, "current");
    const stat = await fs.lstat(current).catch(missingPath);
    if (!stat?.isDirectory() || stat.isSymbolicLink()) return null;
    const identity = await readSessionIdentity(root);
    if (!identity) return null;
    const assessment = (await assessSessionRetention(db, [{ key: scopeDigest, identity, scopeDigest }],
      { closedBefore: "infinity", checkpoint: false })).get(scopeDigest);
    if (!assessment?.companyId || !assessment.agentId) return null;
    const dependencies: NativeHarnessBackupDependencies = { companyId: assessment.companyId, agentId: assessment.agentId,
      sessionId: identity.normalizedSessionId, runIds: [...new Set([identity.runId, ...assessment.runIds])],
      issueIds: [...new Set([assessment.ownerIssueId, ...assessment.issueIds].filter((id): id is string => Boolean(id)))],
      leaseIds: assessment.leaseIds };
    const source = { id: scopeDigest, companyId: dependencies.companyId, agentId: dependencies.agentId, dependencies };
    if (await fs.lstat(path.join(root, "cleanup-activation.json")).then(() => true, () => false)) {
      return { ...source, dueAt: null };
    }
    if (assessment.reason || assessment.closedAt === null) return { ...source, dueAt: null };
    const retentionMs = Math.max(1, defaults.closedForDays ?? NATIVE_HARNESS_BACKUP_EXPIRATION_DEFAULT_DAYS) * DAY_MS;
    return { ...source, dueAt: Math.max(stat!.mtime.getTime(), assessment.closedAt) + retentionMs + 1 };
  }

  async function backupScopes(after?: string, limit = 100) {
    const base = path.resolve(defaults.stateBase ?? nativeHarnessStateBase());
    const names = (await fs.readdir(base).catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return [] as string[];
      throw error;
    })).filter(name => SCOPE_PATTERN.test(name) && (!after || name > after)).sort();
    return { names: names.slice(0, limit), complete: names.length <= limit };
  }

  async function expireBackup(scopeDigest: string) {
    if (!SCOPE_PATTERN.test(scopeDigest)) throw new Error("Invalid native harness backup scope");
    const result = emptyResult();
    const root = path.join(path.resolve(defaults.stateBase ?? nativeHarnessStateBase()), scopeDigest);
    const dryRun = defaults.dryRun ?? false;
    await expireSession(root, scopeDigest, {
      dryRun,
      isSessionBusy: defaults.isSessionBusy ?? nativeSessionScopeDigestIsBusy,
      closedBefore: new Date(Date.now() - Math.max(1, defaults.closedForDays ?? NATIVE_HARNESS_BACKUP_EXPIRATION_DEFAULT_DAYS) * DAY_MS),
    }, result);
    return result;
  }

  return { tick, noteEvidence, nextEvidenceAt, tickCheckpoints, registerCheckpointExpiration,
    reconcileBackup, backupScopes, expireBackup, resolveBackupScope };
}

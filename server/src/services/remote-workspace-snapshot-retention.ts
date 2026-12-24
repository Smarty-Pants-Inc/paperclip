import { and, asc, desc, eq, exists, gt, inArray, isNotNull, isNull, lte, ne, not, notInArray, or, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { alias, unionAll } from "drizzle-orm/pg-core";
import { activityLog, companies, executionWorkspaceSnapshots, executionWorkspaces, heartbeatRuns, issueRecoveryActions, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import type { RemoteWorkspaceSnapshotRetentionConfig } from "../storage/config.js";
import type { StorageService } from "../storage/types.js";
import { isStorageUnavailableError, recordedStorageFailureDiagnostics } from "../storage/storage-unavailable.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { STORAGE_FAILURE_CLEANUP_MS } from "../storage/failure-cleanup.js";
import { retainedRecoveryAncestor } from "./recovery-run-ancestry.js";
import { fullReadOf, recordFullRead } from "./remote-workspace-full-read.fork.js";
import { WORKSPACE_ARCHIVE_FORMAT } from "./remote-workspace-archive-io.js";
import { logger } from "../middleware/logger.js";

export const REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS = 7 * 86400_000;
export const REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS = 15 * 60_000;
export const REMOTE_WORKSPACE_SNAPSHOT_COALESCE_MS = 1_000;
const SNAPSHOT_ABORT_CONCURRENCY = 8;
const MAX_PROOFS_PER_CHECK = 2;
const PROOF_LIMIT = "remote_workspace_snapshot_restore_limit";
const REFUSAL_RETRY_MS = [15, 60, 240, 960, 3840].map(minutes => minutes * 60_000);
const MAX_REFUSALS = REFUSAL_RETRY_MS.length + 1;
// Give an active retry up to the longest supported workspace archive command, then time to settle
// before a different worker can take over. A normal stop releases the reservation immediately.
const PROOF_RETRY_BUDGET_MS = 24 * 60 * 60_000;
const OBJECT_MISSING = "snapshot_object_missing";
const RELEASE_EXHAUSTED = "snapshot_release_exhausted";
type Snapshot = typeof executionWorkspaceSnapshots.$inferSelect;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type ReadDb = Pick<Db, "select" | "execute"> | Pick<Tx, "select" | "execute">;
const date = (value: unknown) => typeof value === "string" && Number.isFinite(Date.parse(value)) ? new Date(value) : null;

export function notifyRemoteWorkspaceSnapshots(transaction: object, hint?: string) {
  return notifyDeliveryWork(transaction, DELIVERY_QUEUES.remoteWorkspaceSnapshots, hint);
}

export function snapshotAttemptKeys(row: Snapshot) {
  const uploads = Array.isArray(row.metadata?.uploads) ? row.metadata.uploads as Array<{ objectKey?: unknown }> : [];
  const prefix = `${row.companyId}/workspace-snapshots/${row.executionWorkspaceId}/${row.id}/`;
  return [...new Set(uploads.flatMap(upload => typeof upload?.objectKey === "string" && upload.objectKey !== row.objectKey
    && upload.objectKey.startsWith(prefix) && !upload.objectKey.includes("..") ? [upload.objectKey] : []))];
}

export async function abortSnapshotAttemptUploads(storage: StorageService, companyId: string, keys: Iterable<string>, signal?: AbortSignal) {
  const abort = storage.abortIncompleteUploads?.bind(storage);
  const pending = [...keys];
  if (!abort || !pending.length) return 0;
  signal?.throwIfAborted();
  const bounded = AbortSignal.timeout(STORAGE_FAILURE_CLEANUP_MS);
  const deadline = signal ? AbortSignal.any([signal, bounded]) : bounded;
  let aborted = 0;
  const worker = async () => {
    for (let key = pending.shift(); key !== undefined && !deadline.aborted; key = pending.shift()) {
      try {
        const count = await abort(companyId, key, { signal: deadline });
        aborted += count;
      } catch (error) {
        if (signal?.aborted) throw error;
        logger.warn({ err: error, companyId, objectKey: key }, "workspace snapshot multipart upload abort failed");
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(SNAPSHOT_ABORT_CONCURRENCY, pending.length) }, worker));
  signal?.throwIfAborted();
  if (pending.length) logger.warn({ companyId, remaining: pending.length }, "workspace snapshot multipart upload abort ran out of time");
  return aborted;
}

function abandonedUploadOperationId(row: Snapshot) {
  if (row.status !== "delete_requested") return null;
  const abandoned = row.metadata?.abandonedUpload as { operationId?: unknown } | undefined;
  return typeof abandoned?.operationId === "string" && abandoned.operationId === row.sourceOperationId ? abandoned.operationId : null;
}

type Pin = { kind: "workspace" } | { kind: "import" | "child"; snapshotId: string } | { kind: "operation"; operationId: string }
  | { kind: "run"; runId: string } | { kind: "recovery"; actionId: string };
type PinRow = { companyId: SQL; id: SQL; workspaceId: SQL; sourceOperationId: SQL; abandonedOperationId: SQL; sourceIssueId: SQL; importedChild: SQL };
type PinSourceColumns = {
  id: SQLWrapper;
  companyId: SQLWrapper;
  executionWorkspaceId: SQLWrapper;
  sourceOperationId: SQLWrapper;
  status: SQLWrapper;
  metadata: SQLWrapper;
};
const RETENTION_PIN = "retentionPin", RELEASE_RETRY = "releaseRetry";
const UUID_PATTERN = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";
const NON_COMMITTED_ACTIVE_STATUSES = ["pending", "uploaded", "superseded", "delete_requested"] as const;
const ACTIVE_SNAPSHOT_STATUSES = ["pending", "uploaded", "committed", "superseded", "delete_requested"] as const;
const pinSource = alias(executionWorkspaceSnapshots, "retention_pin_source");
const snapshot = executionWorkspaceSnapshots;

function literalPinRow(row: Snapshot, sourceIssueId: string | null | undefined): PinRow {
  return { companyId: sql`${row.companyId}::uuid`, id: sql`${row.id}::uuid`, workspaceId: sql`${row.executionWorkspaceId}::uuid`,
    sourceOperationId: sql`${row.sourceOperationId}::uuid`, abandonedOperationId: sql`${abandonedUploadOperationId(row)}::text`,
    sourceIssueId: sourceIssueId ? sql`${sourceIssueId}::uuid` : sql`null::uuid`,
    importedChild: sql`${JSON.stringify([{ workspaceId: row.executionWorkspaceId, snapshotId: row.id }])}::jsonb` };
}

function correlatedPinRow(source: PinSourceColumns): PinRow {
  return {
    companyId: sql`${source.companyId}`, id: sql`${source.id}`, workspaceId: sql`${source.executionWorkspaceId}`,
    sourceOperationId: sql`${source.sourceOperationId}`,
    abandonedOperationId: sql`(case when ${source.status} = 'delete_requested'
      and ${source.metadata}->'abandonedUpload'->>'operationId' = ${source.sourceOperationId}::text
      then ${source.sourceOperationId}::text end)`,
    sourceIssueId: sql`(select w.source_issue_id from ${executionWorkspaces} w
      where w.company_id = ${source.companyId} and w.id = ${source.executionWorkspaceId})`,
    importedChild: sql`jsonb_build_array(jsonb_build_object('workspaceId', ${source.executionWorkspaceId}::text, 'snapshotId', ${source.id}::text))`,
  };
}

/**
 * A preview's own copy of what it would have changed. It takes every step of a real run, and one step decides the next:
 * a save that stays can replace an older one, and a save that goes holds nothing any more. No change reaches the ledger.
 */
function previewLedger() {
  const workspaces = new Map<string, Map<string, Partial<Snapshot>>>(), released = new Set<string>();
  const scope = (row: Snapshot) => `${row.companyId}/${row.executionWorkspaceId}`;
  return {
    released: released as ReadonlySet<string>,
    clear() { workspaces.clear(); released.clear(); },
    see: (row: Snapshot): Snapshot => ({ ...row, ...workspaces.get(scope(row))?.get(row.id) }),
    write(row: Snapshot, change: Partial<Snapshot>) {
      const changes = workspaces.get(scope(row)) ?? new Map<string, Partial<Snapshot>>();
      workspaces.set(scope(row), changes.set(row.id, { ...changes.get(row.id), ...change }));
    },
    /** The save is gone. Remember whether it held another one. */
    remove(row: Snapshot) {
      this.write(row, { status: "deleted", deleteAfter: null, metadata: null });
      if ((unpublished(row) && row.parentSnapshotId) || Array.isArray(row.metadata?.importedWorkspaceChildren)) released.add(row.id);
    },
    /** The saves that count as committed now. */
    committed(row: Snapshot) {
      const changed = [...workspaces.get(scope(row)) ?? []].filter(([, change]) => change.status);
      if (!changed.length) return eq(snapshot.status, "committed");
      const now = changed.filter(([, change]) => change.status === "committed").map(([id]) => id);
      return or(and(eq(snapshot.status, "committed"), notInArray(snapshot.id, changed.map(([id]) => id))), now.length ? inArray(snapshot.id, now) : undefined);
    },
  };
}
type Preview = ReturnType<typeof previewLedger>;

/** Re-read the candidate in each transaction. Only a real write needs a row lock. */
async function readForChange(tx: Tx, preview: Preview | null, scope: SQL) {
  const read = tx.select().from(snapshot).where(scope);
  const [row] = await (preview ? read : read.for("update"));
  return row && preview ? preview.see(row) : row;
}

/** Every change of a row goes through here, and into the caller's copy of it, which the caller may still write back. */
async function change(tx: Tx, preview: Preview | null, row: Snapshot, values: Partial<Snapshot>) {
  Object.assign(row, values);
  if (preview) preview.write(row, values);
  else await tx.update(snapshot).set(values).where(and(eq(snapshot.companyId, row.companyId), eq(snapshot.id, row.id)));
}

/** Saves that a preview has listed: the real run would have deleted them, so they hold nothing any more. */
type Released = ReadonlySet<string>;
const stillHeld = (released?: Released) => released?.size ? notInArray(pinSource.id, [...released]) : undefined;

const importPin = (row: PinRow, released?: Released) => and(stillHeld(released), sql`${pinSource.companyId} = ${row.companyId}`, ne(pinSource.status, "deleted"),
  sql`${pinSource.metadata} ? 'importedWorkspaceChildren'`,
  sql`${pinSource.metadata}->'importedWorkspaceChildren' @> ${row.importedChild}`);

const operationPin = (row: PinRow) => and(sql`${workspaceOperations.companyId} = ${row.companyId}`,
  sql`${workspaceOperations.executionWorkspaceId} = ${row.workspaceId}`,
  or(inArray(workspaceOperations.status, ["running", "pending"]),
    sql`(${workspaceOperations.status} = 'failed' and ${workspaceOperations.metadata} ? 'lastFailure'
      and ${workspaceOperations.metadata}->'retiredSave' is null
      and ${workspaceOperations.id}::text is distinct from ${row.abandonedOperationId})`,
    sql`(${workspaceOperations.metadata}->'saveWork'->>'schema' = 'paperclip.remote-workspace-save-work.v1'
      and (${workspaceOperations.metadata}#>'{saveWork,unknown}' is distinct from 'false'::jsonb
        or case when jsonb_typeof(${workspaceOperations.metadata}#>'{saveWork,activeIds}') = 'array'
          then jsonb_array_length(${workspaceOperations.metadata}#>'{saveWork,activeIds}') <> 0 else true end))`),
  sql`(${workspaceOperations.id} = ${row.sourceOperationId}
    or ${workspaceOperations.metadata}->>'snapshotId' = ${row.id}::text
    or ${workspaceOperations.metadata}->>'parentSnapshotId' = ${row.id}::text)`);

const childPin = (row: PinRow, released?: Released) => and(stillHeld(released), sql`${pinSource.companyId} = ${row.companyId}`,
  sql`${pinSource.executionWorkspaceId} = ${row.workspaceId}`, sql`${pinSource.parentSnapshotId} = ${row.id}`,
  inArray(pinSource.status, ["pending", "uploaded"]));

const runReference = (row: PinRow) => and(sql`${heartbeatRuns.companyId} = ${row.companyId}`,
  sql`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'workspaceId' = ${row.workspaceId}::text`,
  sql`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'snapshotId' = ${row.id}::text`);

const runPin = (row: PinRow) => and(runReference(row), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]));

const recoveryPin = (row: PinRow) => and(sql`${issueRecoveryActions.companyId} = ${row.companyId}`,
  inArray(issueRecoveryActions.status, ["active", "escalated"]),
  sql`(${issueRecoveryActions.sourceIssueId} = ${row.sourceIssueId}
    or ${issueRecoveryActions.evidence}->>'snapshotId' = ${row.id}::text
    or ${issueRecoveryActions.evidence}->>'workspaceId' = ${row.workspaceId}::text
    or ${issueRecoveryActions.evidence}->'remoteWorkspace'->>'snapshotId' = ${row.id}::text)`);

async function pinned(db: ReadDb, row: Snapshot, released?: Released): Promise<Pin | null> {
  const [workspace] = await db.select({ sourceIssueId: executionWorkspaces.sourceIssueId, metadata: executionWorkspaces.metadata })
    .from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, row.companyId), eq(executionWorkspaces.id, row.executionWorkspaceId)));
  if ((workspace?.metadata?.remoteWorkspace as { snapshotId?: unknown } | undefined)?.snapshotId === row.id) return { kind: "workspace" };
  const ref = literalPinRow(row, workspace?.sourceIssueId);
  const [importedBy] = await db.select({ id: pinSource.id }).from(pinSource).where(importPin(ref, released)).limit(1);
  if (importedBy) return { kind: "import", snapshotId: importedBy.id };
  const [operation] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(operationPin(ref)).limit(1);
  if (operation) return { kind: "operation", operationId: operation.id };
  const [child] = await db.select({ id: pinSource.id }).from(pinSource).where(childPin(ref, released)).limit(1);
  if (child) return { kind: "child", snapshotId: child.id };
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(runPin(ref)).limit(1);
  if (run) return { kind: "run", runId: run.id };
  const saved = await db.select({ id: heartbeatRuns.id,
    issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId')` }).from(heartbeatRuns)
    .where(and(runReference(ref), sql`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'state' = 'saved'`));
  for (const source of saved) {
    if (source.issueId && await retainedRecoveryAncestor(db, row.companyId, source.issueId, source.id)) {
      return { kind: "run", runId: source.id };
    }
  }
  const [recovery] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(recoveryPin(ref)).limit(1);
  return recovery ? { kind: "recovery", actionId: recovery.id } : null;
}

function recordedPinId(source: PinSourceColumns, key: "snapshotId" | "operationId" | "runId" | "actionId") {
  const value = sql`${source.metadata}->${sql.raw(`'${RETENTION_PIN}'`)}->>${sql.raw(`'${key}'`)}`;
  return sql`(case when ${value} ~* ${UUID_PATTERN} then (${value})::uuid end)`;
}

function recordedPinHolds(db: Db, source: PinSourceColumns, released?: Released) {
  const row = correlatedPinRow(source);
  return sql`(case ${source.metadata}->${sql.raw(`'${RETENTION_PIN}'`)}->>'kind'
    when 'workspace' then exists (select 1 from ${executionWorkspaces} w where w.company_id = ${row.companyId}
      and w.id = ${row.workspaceId} and w.metadata->'remoteWorkspace'->>'snapshotId' = ${row.id}::text)
    when 'import' then ${exists(db.select({ id: pinSource.id }).from(pinSource).where(and(eq(pinSource.id, recordedPinId(source, "snapshotId")), importPin(row, released))))}
    when 'operation' then ${exists(db.select({ id: workspaceOperations.id }).from(workspaceOperations)
      .where(and(eq(workspaceOperations.id, recordedPinId(source, "operationId")), operationPin(row))))}
    when 'child' then ${exists(db.select({ id: pinSource.id }).from(pinSource).where(and(eq(pinSource.id, recordedPinId(source, "snapshotId")), childPin(row, released))))}
    when 'run' then ${exists(db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, recordedPinId(source, "runId")), runPin(row))))}
    when 'recovery' then ${exists(db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.id, recordedPinId(source, "actionId")), recoveryPin(row))))}
    else false end)`;
}

function samePin(value: unknown, pin: Pin) {
  if (!value || typeof value !== "object") return false;
  const recorded = value as Record<string, unknown>, entries = Object.entries(pin);
  return Object.keys(recorded).length === entries.length && entries.every(([key, item]) => recorded[key] === item);
}

/** For a save that gets a deadline: nothing holds it, and its checks have just passed. */
function settled(metadata: Snapshot["metadata"]) {
  if (!metadata || !Object.hasOwn(metadata, RETENTION_PIN) && !Object.hasOwn(metadata, RELEASE_RETRY)) return {};
  const { [RETENTION_PIN]: _released, [RELEASE_RETRY]: _ended, ...rest } = metadata;
  return { metadata: rest };
}

// Only these decisions of the cleanup leave the rest of a preview authoritative.
class RowRefusal extends Error {
  constructor(readonly code: "snapshot_upload_reference_invalid" | "snapshot_upload_scope_invalid" | typeof PROOF_LIMIT) {
    super(code);
  }
}

function cleanupErrorCode(error: unknown) {
  if (error instanceof RowRefusal) return error.code;
  const storage = recordedStorageFailureDiagnostics(error);
  if (storage) return storage.errorCode;
  // Our own refusals are a fixed text without a code: name the reason, such as a damaged file or a full disk.
  if (error instanceof Error && (error.message === "snapshot_object_still_present" || /^remote_workspace_[a-z_]{1,64}$/.test(error.message))) {
    return error.message;
  }
  const code = error instanceof Error
    ? Object.getOwnPropertyDescriptor(error, "code")?.value ?? Object.getOwnPropertyDescriptor(error, "name")?.value
    : undefined;
  return typeof code === "string" && /^[A-Za-z][A-Za-z0-9._-]{0,63}$/.test(code) ? code : "unknown";
}

// A delete claim is a fence, not proof of origin. Old workers used the same
// status for published archives and abandoned attempts. Treat ambiguity as
// published; only carry forward positive evidence of an unpublished capture.
function unpublished(row: Snapshot) {
  if (row.status === "pending" || row.status === "uploaded") return true;
  if (row.status !== "delete_requested") return false;
  const abandonment = row.metadata?.abandonedUpload as Record<string, unknown> | undefined;
  return row.metadata?.unpublishedClaim === row.id
    || (row.objectKey === null && abandonment?.schema === "paperclip.remote-snapshot-ledger-abandonment.v1"
      && abandonment.previousStatus === "pending" && abandonment.operationId === row.sourceOperationId
      && abandonment.runId === row.sourceRunId && abandonment.epoch === row.epoch);
}

async function explicitlyRetired(tx: Tx, row: Snapshot, lock: boolean) {
  const id = row.metadata?.retirementActivityId;
  if (typeof id !== "string" || !new RegExp(UUID_PATTERN, "i").test(id)) return false;
  const receipts = tx.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.id, id), eq(activityLog.companyId, row.companyId),
    eq(activityLog.action, "workspace.snapshot_retired"), eq(activityLog.actorType, "user"),
    ne(activityLog.actorId, ""), isNotNull(activityLog.createdAt),
    eq(activityLog.entityType, "execution_workspace_snapshot"), eq(activityLog.entityId, row.id),
    sql`${activityLog.details}->>'workspaceId' = ${row.executionWorkspaceId}`,
    sql`${activityLog.details}->>'snapshotId' = ${row.id}`,
  ));
  const [receipt] = await (lock ? receipts.for("share") : receipts);
  return !!receipt;
}

/** Leaves a transaction that has changed nothing yet: the replacement must be read back before it counts. */
class ProveFirst extends Error {
  constructor(readonly save: Snapshot, readonly object: string, readonly restores: boolean) { super("workspace_save_prove_first"); }
}
/** Leaves it the same way, to count outside it, where the replacement's row is not locked: the store does not show the replacement. */
class ReplacementMissing extends Error {
  constructor(readonly save: Snapshot) { super("workspace_save_replacement_missing"); }
}

// Every check that the cleanup would repeat by itself has a count in the ledger, so that a restart or a second server does not begin again:
// - restoreRefusal, on a replacement: the store does not show it, or it does not open.
// - releaseRefusal, on the older save: the store does not show it. A new decision of the owner to retire it gives it new tries.
// - releaseRetry, on the older save: its deletion did not get done, for example in an outage or without the permission.
//   That is about one replacement, or one decision of the owner. The next one gives it new tries.
type Part = "restoreRefusal" | "releaseRefusal" | typeof RELEASE_RETRY;
type Refusal = Pick<Snapshot, "sha256" | "manifestDigest"> & { count: number; retryAt: number | null; about?: unknown };
const aboutOf = (save: Snapshot, part: Part, reason: string | null) => part === "restoreRefusal" ? undefined
  : part === "releaseRefusal" ? save.metadata?.retirementActivityId : reason ?? undefined;

function refusalOf(save: Snapshot, part: Part, reason: string | null = null) {
  const refusal = save.metadata?.[part] as Refusal | undefined;
  return refusal && refusal.sha256 === save.sha256 && refusal.manifestDigest === save.manifestDigest
    && refusal.about === aboutOf(save, part, reason)
    && Number.isSafeInteger(refusal.count) && refusal.count > 0 ? refusal : undefined;
}

/** No try is left, or the next one is not due yet. */
function mustWait(save: Snapshot, part: Part, at: Date, reason: string | null = null) {
  const refusal = refusalOf(save, part, reason);
  return !!refusal && (refusal.count >= MAX_REFUSALS || refusal.retryAt === null || refusal.retryAt > at.getTime());
}

/** An outage or a stalled download says nothing about a replacement, so it costs it no try. */
const unanswered = (error: unknown) =>
  isStorageUnavailableError(error) || cleanupErrorCode(error) === "remote_workspace_snapshot_download_stalled";

const describe = (save: Pick<Snapshot, "id" | "companyId" | "executionWorkspaceId">) =>
  ({ companyId: save.companyId, workspaceId: save.executionWorkspaceId, snapshotId: save.id });

// Apply the deletion fence to replacement reads too. An invalid ledger key is not a store outage.
function inSnapshotScope(row: Snapshot, key: string) {
  const prefix = `${row.companyId}/workspace-snapshots/${row.executionWorkspaceId}/${row.id}/`;
  return key.startsWith(prefix) && !key.includes("..") && !key.includes("\\") && !key.split("/").includes(".");
}

/** Names the object that the store shows for this save now, or null. */
async function storedObject(storage: StorageService, save: Snapshot, signal?: AbortSignal) {
  if (save.objectKey && !inSnapshotScope(save, save.objectKey)) return null;
  return (await import("./remote-workspace-snapshot-storage.js")).storedRetentionObject(storage, save, signal);
}

/** The same, but null too when it is another object than the one that the claim to delete this save named. */
async function shownObject(storage: StorageService, row: Snapshot, signal?: AbortSignal) {
  const stored = await storedObject(storage, row, signal), claimed = claimedObject(row);
  return claimed === undefined || claimed === stored ? stored : null;
}
// Only a name written by storedRetentionObject is evidence of a prior sighting. In particular a
// null, a size alone, or an arbitrary metadata value must not authorize deleting hidden versions.
function claimedObject(row: Snapshot) {
  const value = row.status === "delete_requested" ? row.metadata?.claimedObject : undefined;
  if (typeof value !== "string") return undefined;
  try {
    const fields: unknown = JSON.parse(value);
    if (!Array.isArray(fields) || fields.length !== 4) return undefined;
    const [version, tag, modified, size] = fields;
    const label = (part: unknown) => part === null || (typeof part === "string" && part.length > 0);
    if (label(version) && label(tag) && (modified === null || Number.isSafeInteger(modified))
      && (version !== null || tag !== null || modified !== null) && size === row.byteSize) return value;
  } catch { /* An older or incomplete claim must pass the ordinary object check. */ }
  return undefined;
}

/** Why the save's own record can't be opened, or null. Asks the store nothing. */
async function recordFailure(save: Snapshot) {
  if (save.objectKey && !inSnapshotScope(save, save.objectKey)) return "snapshot_upload_scope_invalid";
  const { verifyRetentionRecord } = await import("./remote-workspace-snapshot-storage.js");
  try { await verifyRetentionRecord(save); return null; } catch (error) { return cleanupErrorCode(error); }
}

/** What the cleanup knows about saves, beside their rows: it counts what was refused, and remembers what a read has shown. */
function saveChecks({ db, storage, now, preview }: { db: Db; storage: StorageService; now: () => Date; preview: Preview | null }) {
  // A proof is about this company's save, these stored bytes and this list. It holds while the store shows the same object.
  const key = (save: Snapshot) => `${save.companyId}:${save.id}:${save.sha256}:${save.manifestDigest}`;
  const proved = new Map<string, { object: string; restores: boolean; until: number }>();
  // The store did not answer for these. Every save that they replaced would ask again.
  const silent = new Map<string, { error: unknown; until: number }>();
  const named = new Set<string>();
  const until = () => now().getTime() + REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS;

  /** Tells the operator about a save once. */
  const name = (save: Snapshot, code: string, detail: Record<string, unknown> = {}) => {
    if (named.has(`${code}:${save.id}`)) return;
    named.add(`${code}:${save.id}`);
    logger.error({ code, ...describe(save), ...detail }, "workspace save needs a look");
  };

  /** Counts on a row that this transaction has locked. */
  async function countRefusal(tx: Tx, row: Snapshot, part: Part, errorCode: string, reason: string | null = null) {
    const count = (refusalOf(row, part, reason)?.count ?? 0) + 1;
    if (count > MAX_REFUSALS) return null;
    const delay = REFUSAL_RETRY_MS[count - 1];
    const refusal: Refusal = { sha256: row.sha256, manifestDigest: row.manifestDigest, count,
      retryAt: delay === undefined ? null : now().getTime() + delay, about: aboutOf(row, part, reason) };
    await change(tx, preview, row, { metadata: { ...row.metadata, [part]: refusal } });
    if (count === MAX_REFUSALS) {
      logger.warn({ code: part === "restoreRefusal" ? "snapshot_restore_exhausted" : RELEASE_EXHAUSTED, ...describe(row), errorCode },
        part === "restoreRefusal" ? "workspace save failed six checks as a replacement; cleanup will not try it again"
          : "workspace save could not be released six times; cleanup will not try it again");
    }
    return refusal;
  }

  // Two first reads can already be in flight: add each refusal to the latest count, not the one
  // read before the download. Never carry a result onto different bytes.
  async function countReplacement(save: Snapshot, errorCode: string) {
    logger.warn({ ...describe(save), errorCode }, "workspace save verification failed");
    await db.transaction(async tx => {
      const current = await readForChange(tx, preview, and(eq(snapshot.companyId, save.companyId),
        eq(snapshot.executionWorkspaceId, save.executionWorkspaceId), eq(snapshot.id, save.id))!);
      if (!current || current.status === "deleted" || current.sha256 !== save.sha256 || current.manifestDigest !== save.manifestDigest) return;
      await countRefusal(tx, current, "restoreRefusal", errorCode);
    });
  }

  return {
    name, countRefusal, countReplacement,
    clearPreview() { proved.clear(); silent.clear(); named.clear(); },
    /** A real pass starts with what the last quarter of an hour has shown. A preview is one pass, and may take hours. */
    startPass() {
      silent.clear();
      if (!preview) for (const [id, proof] of proved) if (proof.until <= now().getTime()) proved.delete(id);
    },
    /** Call with the rows locked. It asks the store for the object's name only, never for its bytes. Any other answer than yes is thrown. */
    async holds(save: Snapshot, restores: boolean, signal?: AbortSignal) {
      const quiet = silent.get(key(save));
      if (quiet && quiet.until > now().getTime()) throw quiet.error;
      const object = await storedObject(storage, save, signal);
      if (!object) throw new ReplacementMissing(save);
      // Fork: the row keeps the proof, so that a restart, another server or the next old save does not fetch it again.
      if (![proved.get(key(save)), fullReadOf(storage, save, now())].some(proof => proof?.object === object && (proof.restores || !restores))) {
        throw new ProveFirst(save, object, restores);
      }
    },
    /** Reads the whole replacement, outside every transaction. */
    async prove({ save, object, restores }: ProveFirst, signal?: AbortSignal) {
      const { verifyRetentionSnapshot } = await import("./remote-workspace-snapshot-storage.js");
      const prior = preview ? undefined : refusalOf(save, "restoreRefusal");
      // Reserve a retry with one conditional write, not a lock held across the read. Even if the
      // worker disappears, the reservation expires without spending a try. First successes write nothing.
      const deadline = prior && AbortSignal.timeout(PROOF_RETRY_BUDGET_MS);
      const claim = prior && { ...prior, retryAt: now().getTime() + PROOF_RETRY_BUDGET_MS + REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS };
      const replace = (expected: Refusal, next: Refusal, status: SQL) => db.update(snapshot).set({
        metadata: sql`jsonb_set(${snapshot.metadata}, '{restoreRefusal}', ${JSON.stringify(next)}::jsonb)`,
      }).where(and(eq(snapshot.companyId, save.companyId), eq(snapshot.executionWorkspaceId, save.executionWorkspaceId),
        eq(snapshot.id, save.id), status,
        sql`${snapshot.sha256} is not distinct from ${save.sha256} and ${snapshot.manifestDigest} is not distinct from ${save.manifestDigest}`,
        sql`${snapshot.metadata}->'restoreRefusal' = ${JSON.stringify(expected)}::jsonb`)).returning({ id: snapshot.id });
      // Another worker is at it: its reservation is on the row that the caller reads next.
      if (prior && claim && !(await replace(prior, claim, eq(snapshot.status, "committed"))).length) return;
      let read: string;
      const giveBack = async () => { if (prior && claim) await replace(claim, prior, ne(snapshot.status, "deleted")); };
      try {
        const stop = deadline && signal ? AbortSignal.any([deadline, signal]) : deadline ?? signal;
        read = await verifyRetentionSnapshot(storage, save, restores ? "restore" : "read", stop);
      } catch (error) {
        // A rejected GET (including access denied) cannot prove that the replacement is bad.
        if (preview && recordedStorageFailureDiagnostics(error)) throw error;
        // Its own time limit is no outage: a retry that never gets done in time must end too.
        const noAnswer = !deadline?.aborted && unanswered(error);
        if (signal?.aborted || noAnswer) await giveBack();
        signal?.throwIfAborted();
        if (noAnswer) { silent.set(key(save), { error, until: until() }); throw error; }
        return countReplacement(save, cleanupErrorCode(error));
      }
      await giveBack();
      proved.set(key(save), { object, restores, until: until() });
      // The name comes from the read itself, not from the question before it. A preview changes no row.
      if (!preview) await recordFullRead(db, storage, save, { object: read, restores }, now());
    },
    /** A deletion behind this replacement ends its count. A read alone does not: the store can still show another object. */
    async forgetRefusals(save: Snapshot) {
      const refusal = refusalOf(save, "restoreRefusal");
      if (!refusal) return;
      if (preview) {
        const { restoreRefusal: _ended, ...metadata } = save.metadata ?? {};
        return preview.write(save, { metadata });
      }
      await db.update(snapshot).set({ metadata: sql`${snapshot.metadata} - 'restoreRefusal'` })
        .where(and(eq(snapshot.companyId, save.companyId), eq(snapshot.id, save.id),
          sql`${snapshot.metadata}->'restoreRefusal' = ${JSON.stringify(refusal)}::jsonb`));
    },
  };
}
type Checks = ReturnType<typeof saveChecks>;

/** `release` is the replacement that lets the save go, true when it needs none, or false. `shown` is the object that the
 * store shows for it now. It is null when the store shows none, or another one than the claim named, or was not asked:
 * then the row must not say that the save is there. `reason` is for the row in that case. */
type Verdict = { release: Snapshot | boolean; shown: string | null; reason?: string };
/** `because` is what would let the save go: its replacement, or its owner's decision. The caller counts a failure for that. */
type Test = { at: Date; preview: Preview | null; signal?: AbortSignal; because: string | null };

async function releaseTest(tx: Tx, storage: StorageService, checks: Checks, row: Snapshot, test: Test): Promise<Verdict> {
  const { at, preview, signal } = test;
  if (unpublished(row)) return { release: true, shown: null };
  const retired = await explicitlyRetired(tx, row, !preview);
  // Older generations can already be tombstones. Walk the ledger, not just
  // live objects. Strictly increasing generations also rule out cycles.
  const descendants = tx.select().from(snapshot).where(and(
    eq(snapshot.companyId, row.companyId), eq(snapshot.executionWorkspaceId, row.executionWorkspaceId),
    preview ? preview.committed(row) : eq(snapshot.status, "committed"), gt(snapshot.generation, row.generation),
    sql`${snapshot.id} in (
      with recursive lineage(id, generation) as (
        select ${row.id}::uuid, ${row.generation}::integer
        union all
        select s.id, s.generation from ${snapshot} s join lineage l on s.parent_snapshot_id = l.id
        where s.company_id = ${row.companyId} and s.execution_workspace_id = ${row.executionWorkspaceId}
          and s.generation > l.generation and s.status in ('committed', 'superseded', 'delete_requested', 'deleted')
      ) select id from lineage
    )`,
  )).orderBy(desc(snapshot.generation));
  // Look at the rows before asking the store. Leave out what can't release this save now.
  let waiting = mustWait(row, "releaseRefusal", at), replacement: Snapshot | null = null;
  if (!retired && !waiting) for (const found of await (preview ? descendants : descendants.for("share"))) {
    const successor = preview ? preview.see(found) : found;
    if (mustWait(successor, "restoreRefusal", at) || await explicitlyRetired(tx, successor, !preview)) continue;
    const errorCode = await recordFailure(successor);
    if (errorCode) { checks.name(successor, "snapshot_unreadable", { errorCode }); continue; }
    replacement = successor;
    break;
  }
  test.because = retired ? row.metadata?.retirementActivityId as string : replacement?.id ?? null;
  waiting ||= mustWait(row, RELEASE_RETRY, at, test.because);
  const unreadable = retired || replacement ? await recordFailure(row) : null;
  if (unreadable) checks.name(row, "snapshot_unreadable", { errorCode: unreadable });
  if (waiting || unreadable || !retired && !replacement) {
    // It stays. Ask the store only if the row doesn't tell yet whether the save is there, and a try is left.
    if (waiting) return { release: false, shown: null, reason: row.lastError ?? RELEASE_EXHAUSTED };
    if (row.status === "committed" || row.lastError === OBJECT_MISSING && !row.deleteAfter) return { release: false, shown: null, reason: OBJECT_MISSING };
    const shown = await shownObject(storage, row, signal);
    if (!shown) checks.name(row, OBJECT_MISSING);
    return { release: false, shown, reason: OBJECT_MISSING };
  }
  const shown = await shownObject(storage, row, signal);
  // A missing HEAD can hide historical versions. Never interpret it as
  // evidence that an all-versions delete is harmless. Only a claim that named
  // the object goes on without it: that claim passed this check, and its delete
  // may have been done and its answer lost.
  if (!shown && claimedObject(row) === undefined) {
    checks.name(row, OBJECT_MISSING);
    await checks.countRefusal(tx, row, "releaseRefusal", OBJECT_MISSING);
    return { release: false, shown, reason: OBJECT_MISSING };
  }
  if (!replacement) return { release: true, shown };
  await checks.holds(replacement, row.format !== WORKSPACE_ARCHIVE_FORMAT || replacement.format !== WORKSPACE_ARCHIVE_FORMAT, signal);
  return { release: replacement, shown };
}

/** The save stays. It counts as committed again only if the store has just shown its object. */
async function keep(tx: Tx, preview: Preview | null, row: Snapshot, { shown, reason = OBJECT_MISSING }: Pick<Verdict, "shown" | "reason">) {
  if (!shown && row.status !== "committed") {
    if (row.lastError === reason && !row.deleteAfter) return;
    return change(tx, preview, row, { deleteAfter: null, lastError: reason,
      ...(row.status === "superseded" && row.deleteAfter
        ? { metadata: { ...row.metadata, retentionDueAt: row.deleteAfter.toISOString() } } : {}) });
  }
  const { retentionPin, retentionDueAt, unpublishedClaim, claimedObject: claimed, ...metadata } = row.metadata ?? {};
  if (row.status === "committed" && !row.deleteAfter && !row.lastError && !retentionPin && !retentionDueAt && !unpublishedClaim && !claimed) return;
  await change(tx, preview, row, { status: "committed", deleteAfter: null, lastError: null, metadata });
}

/** A reference holds the save. That gives up a claim, unless the claim's object may be gone already. */
async function hold(tx: Tx, preview: Preview | null, row: Snapshot, pin: Pin, shown: string | null) {
  const { claimedObject: _claimed, ...kept } = row.metadata ?? {};
  const claimed = row.status === "delete_requested" && !unpublished(row), readable = claimed && shown !== null;
  const metadata: Record<string, unknown> = { ...(readable ? kept : row.metadata), [RETENTION_PIN]: pin };
  if ((row.status === "superseded" || row.status === "delete_requested") && row.deleteAfter) metadata.retentionDueAt = row.deleteAfter.toISOString();
  if (row.status === "committed") delete metadata.retentionDueAt;
  if (!row.deleteAfter && !readable && samePin(row.metadata?.[RETENTION_PIN], pin)) return;
  await change(tx, preview, row, { deleteAfter: null, metadata, ...(readable ? { status: "superseded" as const } : {}),
    ...(claimed && !readable ? { lastError: OBJECT_MISSING } : {}) });
}

/** Every key that belongs to this save, each one under the save's own prefix. */
function objectKeys(row: Snapshot) {
  const uploads = Array.isArray(row.metadata?.uploads) ? row.metadata.uploads : [];
  const keys = new Set<string>();
  for (const value of uploads) {
    if (!value || typeof value !== "object" || typeof (value as { objectKey?: unknown }).objectKey !== "string") throw new RowRefusal("snapshot_upload_reference_invalid");
    keys.add((value as { objectKey: string }).objectKey);
  }
  if (row.objectKey) keys.add(row.objectKey);
  for (const key of keys) {
    if (!inSnapshotScope(row, key)) throw new RowRefusal("snapshot_upload_scope_invalid");
  }
  return keys;
}

/** From when on this save may be deleted. The claim and the retry after an error must agree: a retry time that is
 * written on a save before this moment would become its deadline, days too early. */
function deletionDeadline(row: Snapshot, at: Date) {
  if (row.deleteAfter) return row.deleteAfter;
  if (row.status === "delete_requested") return at;
  const unfinished = row.status === "pending" || row.status === "uploaded";
  return (row.status === "superseded" ? date(row.metadata?.retentionDueAt) : null)
    ?? new Date((unfinished ? row.createdAt : at).getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS);
}

/** Producers wake this owner; pinned history carries no speculative retry. */
export function remoteWorkspaceSnapshotRetentionService(db: Db, options: Partial<RemoteWorkspaceSnapshotRetentionConfig> & {
  storage: StorageService; now?: () => Date; batchSize?: number;
}) {
  const now = options.now ?? (() => new Date()), batch = options.batchSize ?? 50;
  const { mode = "off", excludedCompanyIds = [], excludedWorkspaces = [], storage } = options;
  const allowed = and(excludedCompanyIds.length ? notInArray(snapshot.companyId, excludedCompanyIds) : undefined,
    excludedWorkspaces.length ? not(inWorkspaces(excludedWorkspaces)!) : undefined);
  let after: string | null = null;
  let scanning = false;
  let rescanRequested = false;
  // A preview lists once. If the store does not answer, it starts again later, as often as any other check.
  const preview = mode === "dry-run" ? previewLedger() : null;
  let previewTries = 0, previewAt: number | null = 0, listed = { saves: 0, bytes: 0 };
  const checks = saveChecks({ db, storage, now, preview });
  function stopPreview(error: unknown, candidate?: ReturnType<typeof describe>) {
    // Never continue a partial list at the next candidate, or use a proof from an earlier attempt.
    const delay = REFUSAL_RETRY_MS[previewTries++];
    previewAt = delay === undefined ? null : now().getTime() + delay;
    logger.warn({ code: "snapshot_preview_incomplete", mode, attempt: previewTries, ...listed, ...candidate,
      errorCode: cleanupErrorCode(error), nextTryAt: previewAt === null ? null : new Date(previewAt) },
      "remote workspace snapshot retention preview stopped: discard this attempt's list");
    preview?.clear();
    checks.clearPreview();
    listed = { saves: 0, bytes: 0 };
    after = null; rescanRequested = false;
  }
  async function tick(signal?: AbortSignal) {
    scanning = true;
    let active: ReturnType<typeof describe> | undefined;
    try {
    const at = now(), result = { checked: 0, pinned: 0, scheduled: 0, deleted: 0, failed: 0, truncated: false };
    if (mode === "off" || preview && (previewAt === null || previewAt > at.getTime())) return result;
    if (after === null) checks.startPass();
    const wouldClaim: { companyId: string; workspaceId: string; snapshotId: string; byteSize: number | null }[] = [];
    const afterFilter = after ? sql`${executionWorkspaceSnapshots.id} > ${after}::uuid` : undefined;
    // Carry the identity from the page, even if the transaction reading the full row fails.
    const identity = { id: snapshot.id, companyId: snapshot.companyId, executionWorkspaceId: snapshot.executionWorkspaceId };
    const pinColumns = {
      ...identity,
      sourceOperationId: executionWorkspaceSnapshots.sourceOperationId,
      status: executionWorkspaceSnapshots.status,
      metadata: executionWorkspaceSnapshots.metadata,
    };
    const orphanedCommitted = db.$with("orphaned_committed").as(
      db.select(pinColumns).from(executionWorkspaceSnapshots).where(and(
        allowed,
        eq(executionWorkspaceSnapshots.status, "committed"),
        isNull(executionWorkspaceSnapshots.deleteAfter),
        afterFilter,
        sql`not exists (select 1 from ${executionWorkspaces} w
          where w.company_id = ${executionWorkspaceSnapshots.companyId}
            and w.id = ${executionWorkspaceSnapshots.executionWorkspaceId}
            and w.metadata->'remoteWorkspace'->>'snapshotId' = ${executionWorkspaceSnapshots.id}::text)`,
      )).offset(0),
    );
    const unscheduledCandidates = db.$with("unscheduled_candidates").as(
      unionAll(
        db.select(pinColumns).from(executionWorkspaceSnapshots).where(and(
          allowed,
          inArray(executionWorkspaceSnapshots.status, [...NON_COMMITTED_ACTIVE_STATUSES]),
          isNull(executionWorkspaceSnapshots.deleteAfter),
          afterFilter,
        )),
        db.select({
          id: orphanedCommitted.id,
          companyId: orphanedCommitted.companyId,
          executionWorkspaceId: orphanedCommitted.executionWorkspaceId,
          sourceOperationId: orphanedCommitted.sourceOperationId,
          status: orphanedCommitted.status,
          metadata: orphanedCommitted.metadata,
        }).from(orphanedCommitted),
      ),
    );
    const candidates = db.$with("candidates").as(
      unionAll(
        db.select(identity).from(executionWorkspaceSnapshots).where(and(
          allowed,
          inArray(executionWorkspaceSnapshots.status, [...NON_COMMITTED_ACTIVE_STATUSES]),
          lte(executionWorkspaceSnapshots.deleteAfter, at),
          afterFilter,
        )),
        db.select(identity).from(executionWorkspaceSnapshots).where(and(
          allowed,
          eq(executionWorkspaceSnapshots.status, "committed"),
          isNotNull(executionWorkspaceSnapshots.deleteAfter),
          afterFilter,
        )),
        db.select({ id: unscheduledCandidates.id, companyId: unscheduledCandidates.companyId,
          executionWorkspaceId: unscheduledCandidates.executionWorkspaceId }).from(unscheduledCandidates)
          .where(sql`not ${recordedPinHolds(db, unscheduledCandidates, preview?.released)}`),
      ),
    );
    const rows = await db.with(orphanedCommitted, unscheduledCandidates, candidates)
      .select({ id: candidates.id, companyId: candidates.companyId, executionWorkspaceId: candidates.executionWorkspaceId })
      .from(candidates)
      .orderBy(asc(candidates.id))
      .limit(batch + 1);
    result.truncated = rows.length > batch;
    // The replacement is read between two transactions, so that the workspace's next save, which updates the row that
    // releaseTest locks, does not wait for it. Allow one change of replacement. A further
    // miss defers this candidate, whether we're trying to claim it or rechecking a claim.
    const transact = async <T>(work: (tx: Tx) => Promise<T>): Promise<T> => {
      for (let reads = 0; ;) {
        try { return await db.transaction(work); }
        catch (error) {
          if (error instanceof ReplacementMissing) { await checks.countReplacement(error.save, "snapshot_replacement_missing"); continue; }
          if (!(error instanceof ProveFirst)) throw error;
          if (reads++ >= MAX_PROOFS_PER_CHECK) throw new RowRefusal(PROOF_LIMIT);
          await checks.prove(error, signal);
        }
      }
    };
    const test: Test = { at, preview, signal, because: null };
    for (const candidate of rows.slice(0, batch)) {
      active = describe(candidate);
      signal?.throwIfAborted(); result.checked++; after = candidate.id;
      // A stale page is not authority to claim a row in another company or workspace.
      const scope = and(eq(snapshot.id, candidate.id), eq(snapshot.companyId, candidate.companyId),
        eq(snapshot.executionWorkspaceId, candidate.executionWorkspaceId), allowed)!;
      let removed: Snapshot | void;
      let release = false as Verdict["release"];
      test.because = null;
      try {
        const claimed = await transact(async tx => {
          const row = await readForChange(tx, preview, scope);
          if (!row || row.status === "deleted") return null;
          // This preview or another worker may already have deferred this candidate.
          if (row.status !== "committed" && row.deleteAfter && row.deleteAfter > at) return null;
          if (unpublished(row) && mustWait(row, RELEASE_RETRY, at)) return null;
          const pin = await pinned(tx, row, preview?.released);
          if (!pin) {
            try { objectKeys(row); }
            catch (error) {
              // This check precedes releaseTest's retry gate. Don't charge a parked row
              // again on every scan, but let a repaired list through immediately.
              if (error instanceof RowRefusal && !row.deleteAfter && mustWait(row, RELEASE_RETRY, at)) return null;
              throw error;
            }
          }
          // A held save stays whatever its replacement is like, so don't ask for either. Two do need the test: a claim, whose
          // object may be gone, and a workspace's current save, which must count as committed again.
          const verdict: Verdict = pin && (row.status === "committed" || row.status === "superseded" && pin.kind !== "workspace")
            ? { release: true, shown: null } : await releaseTest(tx, storage, checks, row, test);
          if (!verdict.release) {
            await keep(tx, preview, row, verdict);
            return null;
          }
          if (pin) {
            result.pinned++;
            await hold(tx, preview, row, pin, verdict.shown);
            return null;
          }
          const deadline = deletionDeadline(row, at);
          if (deadline > at) {
            if (row.status === "delete_requested") return null;
            result.scheduled++;
            await change(tx, preview, row, { deleteAfter: deadline, lastError: null, ...settled(row.metadata),
              ...(row.status === "committed" ? { status: "superseded" as const } : {}) });
            return null;
          }
          const { retentionPin: _pin, unpublishedClaim: _claim, ...metadata } = row.metadata ?? {};
          await change(tx, preview, row, { status: "delete_requested", deleteAfter: at, lastError: null,
            metadata: unpublished(row) ? { ...metadata, unpublishedClaim: row.id }
              : { ...metadata, ...(verdict.shown ? { claimedObject: verdict.shown } : {}) } });
          return row;
        });
        if (!claimed) continue;
        // New readers cannot adopt a delete_requested record. Recheck all
        // durable references immediately before any irreversible object I/O.
        // The preview must take this second look too: even a successful read can lose its replacement.
        removed = await transact(async tx => {
          const current = await readForChange(tx, preview, scope);
          if (!current || current.status !== "delete_requested" || (current.deleteAfter && current.deleteAfter > at)) return;
          const keys = objectKeys(current);
          // Keep the claim and the verified successor locked through object I/O.
          const verdict = await releaseTest(tx, storage, checks, current, test);
          if (!verdict.release) {
            await keep(tx, preview, current, verdict);
            return;
          }
          const pin = await pinned(tx, current, preview?.released);
          if (pin) {
            await hold(tx, preview, current, pin, verdict.shown);
            result.pinned++;
            return;
          }
          if (preview) preview.remove(current);
          else {
            await abortSnapshotAttemptUploads(storage, current.companyId, keys, signal);
            for (const key of keys) {
              signal?.throwIfAborted();
              await storage.deleteObject(current.companyId, key, { signal, allVersions: true });
              if ((await storage.headObject(current.companyId, key, { signal })).exists) throw new Error("snapshot_object_still_present");
            }
            await tx.update(snapshot).set({ status: "deleted", deleteAfter: null, lastError: null, updatedAt: at }).where(scope);
          }
          // Remember only the proof used for the final write, even if its COMMIT reply is lost.
          release = verdict.release;
          return current;
        });
      } catch (error) {
        if (signal?.aborted) throw error;
        const errorCode = cleanupErrorCode(error);
        const failed = () => {
          result.failed++;
          logger.warn({ code: "snapshot_cleanup_failed", count: 1, errorCode, mode, ...active }, "remote workspace snapshot retention failed");
        };
        // A row refusal tells us this save stays. A failed store or database call leaves a gap.
        if (preview && !(error instanceof RowRefusal)) {
          failed();
          stopPreview(error, active);
          return { ...result, truncated: false };
        }
        // Read the row again: this pass can have claimed it, and a publication can have given it a new deadline.
        // Without a retry time a save waits for a later scan. Its deadline, if any, lies ahead, so no pass follows at once.
        removed = await db.transaction(async tx => {
          const row = await readForChange(tx, preview, scope);
          // A lost acknowledgement isn't a rollback. Finish the same bookkeeping as on a clean commit.
          if (row?.status === "deleted") return row;
          if (!row) return;
          const due = deletionDeadline(row, at) <= at;
          // Unfinished uploads also cost LIST and DELETE requests. Stop them on the same schedule,
          // but never read one back or turn its claim into a published save.
          const retry = await checks.countRefusal(tx, row, RELEASE_RETRY, errorCode, test.because);
          if (due && retry?.retryAt == null) {
            const shown = retry && !unpublished(row) ? await shownObject(storage, row, signal).catch(error => {
              if (preview || signal?.aborted) throw error;
              return null;
            }) : null;
            return keep(tx, preview, row, { shown, reason: RELEASE_EXHAUSTED });
          }
          await change(tx, preview, row, { lastError: "snapshot_cleanup_failed", ...(due && retry?.retryAt != null ? { deleteAfter: new Date(retry.retryAt) } : {}) });
        });
        if (!removed) failed();
      }
      if (!removed) continue;
      // A parent or imported child may have lost its last pin, even if the page omitted it entirely.
      if (removed.parentSnapshotId || Array.isArray(removed.metadata?.importedWorkspaceChildren)
        && removed.metadata.importedWorkspaceChildren.length > 0) rescanRequested = true;
      if (preview) {
        listed = { saves: listed.saves + 1, bytes: listed.bytes + (removed.byteSize ?? 0) };
        wouldClaim.push({ ...describe(removed), byteSize: removed.byteSize });
      } else if (release) result.deleted++;
      if (typeof release === "object") await checks.forgetRefusals(release);
    }
    active = undefined;
    if (wouldClaim.length) logger.info({ mode, attempt: previewTries + 1, wouldClaim }, "remote workspace snapshot retention preview");
    if (!result.truncated) {
      after = null;
      // Finish the current ordered scan before revisiting a producer that may
      // have inserted a lower UUID. Repeated hints cannot starve later pages.
      if (rescanRequested) { rescanRequested = false; result.truncated = true; }
      else if (preview) {
        previewAt = null;
        logger.info({ code: "snapshot_preview_finished", mode, attempt: previewTries + 1, ...listed }, "remote workspace snapshot retention preview finished: this is the whole list");
        preview.clear();
        checks.clearPreview();
      }
    }
    return result;
    } catch (error) {
      if (preview) stopPreview(error, active);
      throw error;
    } finally {
      scanning = false;
    }
  }
  async function nextDeadlineAt() {
    if (mode === "off") return null;
    if (preview) return previewAt;
    const [firstStatus, secondStatus, ...restStatuses] = ACTIVE_SNAPSHOT_STATUSES;
    const perStatusQuery = (status: (typeof ACTIVE_SNAPSHOT_STATUSES)[number]) =>
      db.select({ at: executionWorkspaceSnapshots.deleteAfter })
        .from(executionWorkspaceSnapshots)
        .where(and(allowed, eq(executionWorkspaceSnapshots.status, status), isNotNull(executionWorkspaceSnapshots.deleteAfter)))
        .orderBy(asc(executionWorkspaceSnapshots.deleteAfter))
        .limit(1);
    const earliestDeadlines = db.$with("earliest_deadlines").as(
      unionAll(perStatusQuery(firstStatus), perStatusQuery(secondStatus), ...restStatuses.map(perStatusQuery)),
    );
    const [row] = await db.with(earliestDeadlines)
      .select({ at: sql<Date | null>`min(${earliestDeadlines.at})` })
      .from(earliestDeadlines);
    return row?.at ? new Date(row.at).getTime() : null;
  }
  // A preview is about the moment it started in, so a new save doesn't send it back to the start.
  return { tick, nextDeadlineAt, resetCursor: () => { if (!preview && (scanning || after !== null)) rescanRequested = true; } };
}

const inWorkspaces = (workspaces: RemoteWorkspaceSnapshotRetentionConfig["excludedWorkspaces"]) =>
  or(...workspaces.map(({ companyId, workspaceId }) => and(eq(snapshot.companyId, companyId), eq(snapshot.executionWorkspaceId, workspaceId))));

/** Check the whole exclusion list before registering any work. A valid UUID
 * from the wrong instance must not silently enable cleanup everywhere. */
export async function canRegisterSnapshotRetention(db: Pick<Db, "select" | "selectDistinct">, settings: RemoteWorkspaceSnapshotRetentionConfig) {
  const { excludedCompanyIds, excludedWorkspaces } = settings;
  const matchedCompanyCount = excludedCompanyIds.length
    ? (await db.select({ id: companies.id }).from(companies).where(inArray(companies.id, excludedCompanyIds))).length
    : 0;
  const unknownCompanyCount = excludedCompanyIds.length - matchedCompanyCount;
  // A deleted workspace can still have saves, so ask the ledger, and only the company that the setting names with it.
  const matchedWorkspaceCount = excludedWorkspaces.length
    ? (await db.selectDistinct({ companyId: snapshot.companyId, id: snapshot.executionWorkspaceId }).from(snapshot)
      .where(inWorkspaces(excludedWorkspaces))).length
    : 0;
  const unknownWorkspaceCount = excludedWorkspaces.length - matchedWorkspaceCount;
  logger.info({ ...settings, matchedCompanyCount, matchedWorkspaceCount }, "remote workspace snapshot retention configured");
  if (unknownCompanyCount) {
    logger.error({ code: "snapshot_retention_unknown_company", unknownCompanyCount },
      "remote workspace snapshot retention disabled: unknown company exclusions");
    return false;
  }
  if (unknownWorkspaceCount) {
    logger.error({ code: "snapshot_retention_unknown_workspace", unknownWorkspaceCount },
      "remote workspace snapshot retention disabled: unknown workspace exclusions");
    return false;
  }
  return settings.mode !== "off";
}

export function registerRemoteWorkspaceSnapshotRetentionWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, service: ReturnType<typeof remoteWorkspaceSnapshotRetentionService>,
  onResult: (result: Awaited<ReturnType<typeof service.tick>>) => void,
) {
  let next: number | null = null;
  return coordinator.register(DELIVERY_QUEUES.remoteWorkspaceSnapshots, {
    retryMs: REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS, coalesceMs: REMOTE_WORKSPACE_SNAPSHOT_COALESCE_MS, pausePassiveMaintenance: true,
    onSettled: () => service.resetCursor(),
    run: async signal => { next = null; const result = await service.tick(signal); onResult(result);
      next = result.truncated ? Date.now() + 1000 : await service.nextDeadlineAt(); },
    hasPending: async () => false, nextRunAt: () => next,
  });
}

/** Called in the lease-release transaction; an absent PID/timeout grants no authority. */
export async function clearRemoteWorkspaceLocationForReleasedLease(input: { db: Db | Tx; lease: EnvironmentLease }) {
  if (!hasRemoteTerminationReceipt(input.lease)
    || (input.lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state !== "destroyed") return;
  const workspaces = await input.db.select().from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, input.lease.companyId),
    sql`${executionWorkspaces.metadata}->'remoteWorkspace'->'location'->>'leaseId' = ${input.lease.id}`,
  )).for("update");
  for (const workspace of workspaces) {
    const authority = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!authority?.location || authority.dirty || !authority.snapshotId || authority.writerRunId
      || authority.location.providerLeaseId !== input.lease.providerLeaseId || authority.location.environmentId !== input.lease.environmentId) continue;
    const [saved] = await input.db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
      eq(executionWorkspaceSnapshots.id, authority.snapshotId), eq(executionWorkspaceSnapshots.status, "committed")));
    if (!saved) continue;
    await notifyRemoteWorkspaceSnapshots(input.db, `workspace:${workspace.id}`);
    await input.db.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspace: { ...authority, location: null } }, updatedAt: new Date() })
      .where(and(eq(executionWorkspaces.id, workspace.id),
        sql`${executionWorkspaces.metadata}->'remoteWorkspace' = ${JSON.stringify(authority)}::jsonb`));
  }
}

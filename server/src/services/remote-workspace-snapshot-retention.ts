import { and, asc, eq, exists, gt, inArray, isNotNull, isNull, lte, ne, not, notInArray, or, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { alias, unionAll } from "drizzle-orm/pg-core";
import { activityLog, afterTransactionCommit, companies, executionWorkspaceSnapshots, executionWorkspaces, heartbeatRuns, issueRecoveryActions, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import type { RemoteWorkspaceSnapshotRetentionConfig } from "../storage/config.js";
import type { StorageService } from "../storage/types.js";
import { storageFailureDiagnosticsFor } from "../storage/failure-diagnostics.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { STORAGE_FAILURE_CLEANUP_MS } from "../storage/failure-cleanup.js";
import { retainedRecoveryAncestor } from "./recovery-run-ancestry.js";
import { WORKSPACE_ARCHIVE_FORMAT } from "./remote-workspace-archive-io.js";
import { logger } from "../middleware/logger.js";

export const REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS = 7 * 86400_000;
/** How long an unfinished upload that needs a base is kept before the operator is told, when its run saved nothing newer. */
export const REMOTE_WORKSPACE_UNFINISHED_UPLOAD_MS = 90 * 86400_000;
export const REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS = 15 * 60_000;
export const REMOTE_WORKSPACE_SNAPSHOT_COALESCE_MS = 1_000;
export const REMOTE_WORKSPACE_SNAPSHOT_GLOBAL_ORPHAN_SWEEP_MS = 10 * 60_000;
const SNAPSHOT_ABORT_CONCURRENCY = 8;
const MAX_RESTORES_PER_CHECK = 2;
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
const RETENTION_PIN = "retentionPin";
const UUID_PATTERN = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";
const NON_COMMITTED_ACTIVE_STATUSES = ["pending", "uploaded", "superseded", "delete_requested"] as const;
const ACTIVE_SNAPSHOT_STATUSES = ["pending", "uploaded", "committed", "superseded", "delete_requested"] as const;
const pinSource = alias(executionWorkspaceSnapshots, "retention_pin_source");
const snapshot = executionWorkspaceSnapshots;

/**
 * An unfinished save that names a base is finished by its own run, if that comes back. Until then its upload can hold the only copy
 * of a file: a newer save of the same run may have been made while its sandbox lacked that file, or be lost itself. So only
 * the operator's report lets it go. Without an upload there is nothing to keep once the run has ended. An upload is on record
 * before its first byte is sent.
 */
const unfinishedUpload = (save: string) => `(${save}.base_snapshot_id is not null and ${save}.status in ('pending', 'uploaded')
  and (${save}.object_key is not null or coalesce(${save}.metadata->'uploads', '[]'::jsonb) <> '[]'::jsonb
    or exists (select 1 from heartbeat_runs run where run.id = ${save}.source_run_id and run.company_id = ${save}.company_id
      and run.status not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted'))))`;
export const keptUnfinishedUpload = () => sql.raw(unfinishedUpload("execution_workspace_snapshots"));

/** The operator was told that the upload goes. Written with the report, in one transaction. */
const UPLOAD_REPORT = "unfinishedUploadReport";
const unreportedUpload = sql.raw(`(${unfinishedUpload("execution_workspace_snapshots")}
  and not coalesce(execution_workspace_snapshots.metadata ? '${UPLOAD_REPORT}', false))`);

/** The failed operation of such a save holds the save and its base only until the save may go. */
const operationOfEndedUpload = sql.raw(`exists (select 1 from execution_workspace_snapshots ended
  where ended.company_id = workspace_operations.company_id and ended.execution_workspace_id = workspace_operations.execution_workspace_id
    and ended.source_operation_id = workspace_operations.id and ended.base_snapshot_id is not null
    and (ended.status = 'deleted' or ended.status in ('pending', 'uploaded', 'delete_requested')
      and coalesce(ended.metadata ? '${UPLOAD_REPORT}', false)))`);

function literalPinRow(row: Snapshot, sourceIssueId: string | null | undefined, exceptOperationId = abandonedUploadOperationId(row)): PinRow {
  return { companyId: sql`${row.companyId}::uuid`, id: sql`${row.id}::uuid`, workspaceId: sql`${row.executionWorkspaceId}::uuid`,
    sourceOperationId: sql`${row.sourceOperationId}::uuid`, abandonedOperationId: sql`${exceptOperationId}::text`,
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

const importPin = (row: PinRow) => and(sql`${pinSource.companyId} = ${row.companyId}`, ne(pinSource.status, "deleted"),
  sql`${pinSource.metadata} ? 'importedWorkspaceChildren'`,
  sql`${pinSource.metadata}->'importedWorkspaceChildren' @> ${row.importedChild}`);

const operationPin = (row: PinRow) => and(sql`${workspaceOperations.companyId} = ${row.companyId}`,
  sql`${workspaceOperations.executionWorkspaceId} = ${row.workspaceId}`,
  or(inArray(workspaceOperations.status, ["running", "pending"]),
    sql`(${workspaceOperations.status} = 'failed' and ${workspaceOperations.metadata} ? 'lastFailure'
      and ${workspaceOperations.metadata}->'retiredSave' is null
      and ${workspaceOperations.id}::text is distinct from ${row.abandonedOperationId}
      and not ${operationOfEndedUpload})`,
    sql`(${workspaceOperations.metadata}->'saveWork'->>'schema' = 'paperclip.remote-workspace-save-work.v1'
      and (${workspaceOperations.metadata}#>'{saveWork,unknown}' is distinct from 'false'::jsonb
        or case when jsonb_typeof(${workspaceOperations.metadata}#>'{saveWork,activeIds}') = 'array'
          then jsonb_array_length(${workspaceOperations.metadata}#>'{saveWork,activeIds}') <> 0 else true end))`),
  sql`(${workspaceOperations.id} = ${row.sourceOperationId}
    or ${workspaceOperations.metadata}->>'snapshotId' = ${row.id}::text
    or ${workspaceOperations.metadata}->>'parentSnapshotId' = ${row.id}::text)`);

// A parent is only needed until its child is committed. A base is needed until the save that names it is deleted.
const namesBase = (row: PinRow) => and(sql`${pinSource.baseSnapshotId} = ${row.id}`, ne(pinSource.status, "deleted"));

const childPin = (row: PinRow) => and(sql`${pinSource.companyId} = ${row.companyId}`,
  sql`${pinSource.executionWorkspaceId} = ${row.workspaceId}`,
  or(and(sql`${pinSource.parentSnapshotId} = ${row.id}`, inArray(pinSource.status, ["pending", "uploaded"])), namesBase(row)));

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

/** A save that can't be read without this one. While there is one, the database refuses to delete this save. */
async function neededAsBase(db: ReadDb, row: Snapshot): Promise<Pin | null> {
  const ref = literalPinRow(row, null);
  const [save] = await db.select({ id: pinSource.id }).from(pinSource).where(and(sql`${pinSource.companyId} = ${ref.companyId}`,
    sql`${pinSource.executionWorkspaceId} = ${ref.workspaceId}`, namesBase(ref))).limit(1);
  return save ? { kind: "child", snapshotId: save.id } : null;
}

async function pinned(db: ReadDb, row: Snapshot, exceptOperationId?: string): Promise<Pin | null> {
  const [workspace] = await db.select({ sourceIssueId: executionWorkspaces.sourceIssueId, metadata: executionWorkspaces.metadata })
    .from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, row.companyId), eq(executionWorkspaces.id, row.executionWorkspaceId)));
  if ((workspace?.metadata?.remoteWorkspace as { snapshotId?: unknown } | undefined)?.snapshotId === row.id) return { kind: "workspace" };
  const ref = literalPinRow(row, workspace?.sourceIssueId, exceptOperationId);
  const [importedBy] = await db.select({ id: pinSource.id }).from(pinSource).where(importPin(ref)).limit(1);
  if (importedBy) return { kind: "import", snapshotId: importedBy.id };
  const [operation] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(operationPin(ref)).limit(1);
  if (operation) return { kind: "operation", operationId: operation.id };
  const [child] = await db.select({ id: pinSource.id }).from(pinSource).where(childPin(ref)).limit(1);
  if (child) return { kind: "child", snapshotId: child.id };
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(runPin(ref)).limit(1);
  if (run) return { kind: "run", runId: run.id };
  if (row.baseSnapshotId && row.sourceRunId && unpublished(row)) {
    // No run names an unfinished upload. A Retry points only at the run before it, and a recovery can name its run and no
    // save, on a task that is not the workspace's own. So both are looked for from the save's own run on.
    const later = sql`(with recursive later(id) as (select ${row.sourceRunId}::uuid union select next.id from heartbeat_runs next
      join later on next.retry_of_run_id = later.id where next.company_id = ${row.companyId}::uuid) select id from later)`;
    const [open] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, row.companyId),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`${issueRecoveryActions.evidence}->>'runId' in (select id::text from ${later} named)`)).limit(1);
    if (open) return { kind: "recovery", actionId: open.id };
    const [retry] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, row.companyId),
      ne(heartbeatRuns.id, row.sourceRunId), sql`${heartbeatRuns.id} in ${later}`, inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]))).limit(1);
    if (retry) return { kind: "run", runId: retry.id };
  }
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

function recordedPinHolds(db: Db, source: PinSourceColumns = snapshot) {
  const row = correlatedPinRow(source);
  return sql`(case ${source.metadata}->${sql.raw(`'${RETENTION_PIN}'`)}->>'kind'
    when 'workspace' then exists (select 1 from ${executionWorkspaces} w where w.company_id = ${row.companyId}
      and w.id = ${row.workspaceId} and w.metadata->'remoteWorkspace'->>'snapshotId' = ${row.id}::text)
    when 'import' then ${exists(db.select({ id: pinSource.id }).from(pinSource).where(and(eq(pinSource.id, recordedPinId(source, "snapshotId")), importPin(row))))}
    when 'operation' then ${exists(db.select({ id: workspaceOperations.id }).from(workspaceOperations)
      .where(and(eq(workspaceOperations.id, recordedPinId(source, "operationId")), operationPin(row))))}
    when 'child' then ${exists(db.select({ id: pinSource.id }).from(pinSource).where(and(eq(pinSource.id, recordedPinId(source, "snapshotId")), childPin(row))))}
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

function withoutPin(metadata: Snapshot["metadata"]) {
  if (!metadata || !Object.hasOwn(metadata, RETENTION_PIN)) return {};
  const { [RETENTION_PIN]: _released, ...rest } = metadata;
  return { metadata: rest };
}

function cleanupErrorCode(error: unknown) {
  const storage = storageFailureDiagnosticsFor(error);
  if (storage) return storage.errorCode;
  // Our own refusals are a fixed text without a code: name the reason, such as a damaged file or a full disk.
  if (error instanceof Error && /^remote_workspace_[a-z_]{1,64}$/.test(error.message)) return error.message;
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

async function explicitlyRetired(tx: Tx, row: Snapshot) {
  const id = row.metadata?.retirementActivityId;
  if (typeof id !== "string" || !new RegExp(UUID_PATTERN, "i").test(id)) return false;
  const [receipt] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.id, id), eq(activityLog.companyId, row.companyId),
    eq(activityLog.action, "workspace.snapshot_retired"), eq(activityLog.actorType, "user"),
    ne(activityLog.actorId, ""), isNotNull(activityLog.createdAt),
    eq(activityLog.entityType, "execution_workspace_snapshot"), eq(activityLog.entityId, row.id),
    sql`${activityLog.details}->>'workspaceId' = ${row.executionWorkspaceId}`,
    sql`${activityLog.details}->>'snapshotId' = ${row.id}`,
  )).for("share");
  return !!receipt;
}

/** Leaves a transaction that has changed nothing yet: the replacement must restore before it counts. */
class RestoreFirst extends Error {
  constructor(readonly save: Snapshot) { super("workspace_save_restore_first"); }
}
/** The proof is about this company's save, these stored bytes and this list. Every later check reads the bytes again. */
const restoreKey = (save: Snapshot) => `${save.companyId}:${save.id}:${save.sha256}:${save.manifestDigest}`;

async function passes(storage: StorageService, save: Snapshot, role: "candidate" | "successor" | "restore", signal?: AbortSignal) {
  const { verifyRetentionSnapshot } = await import("./remote-workspace-snapshot-storage.js");
  try {
    await verifyRetentionSnapshot(storage, save, role, signal);
    return true;
  } catch (error) {
    signal?.throwIfAborted();
    logger.warn({ snapshotId: save.id, role, errorCode: cleanupErrorCode(error) }, "workspace save verification failed");
    return false;
  }
}

async function canRelease(tx: Tx, storage: StorageService, row: Snapshot, restored: Map<string, { passed: boolean }>, signal?: AbortSignal) {
  if (unpublished(row)) return true;
  const retired = await explicitlyRetired(tx, row);
  // Older generations can already be tombstones. Walk the ledger, not just
  // live objects. Strictly increasing generations also rule out cycles.
  const successors = retired ? [] : await tx.select().from(snapshot).where(and(
    eq(snapshot.companyId, row.companyId), eq(snapshot.executionWorkspaceId, row.executionWorkspaceId),
    eq(snapshot.status, "committed"), gt(snapshot.generation, row.generation),
    sql`${snapshot.id} in (
      with recursive lineage(id, generation) as (
        select ${row.id}::uuid, ${row.generation}::integer
        union all
        select s.id, s.generation from ${snapshot} s join lineage l on s.parent_snapshot_id = l.id
        where s.company_id = ${row.companyId} and s.execution_workspace_id = ${row.executionWorkspaceId}
          and s.generation > l.generation and s.status in ('committed', 'superseded', 'delete_requested', 'deleted')
      ) select id from lineage
    )`,
  )).for("share");
  if (!retired && !successors.length) return false;
  // A missing HEAD can hide historical versions. Never interpret it as
  // evidence that an all-versions delete is harmless.
  if (!await passes(storage, row, "candidate", signal)) return false;
  if (retired) return true;
  for (const successor of successors) {
    if (await explicitlyRetired(tx, successor)) continue;
    if (row.format !== WORKSPACE_ARCHIVE_FORMAT || successor.format !== WORKSPACE_ARCHIVE_FORMAT) {
      const proof = restored.get(restoreKey(successor));
      if (!proof) throw new RestoreFirst(successor);
      if (!proof.passed) continue;
    }
    if (await passes(storage, successor, "successor", signal)) return true;
  }
  return false;
}

async function restoreCommitted(tx: Tx, row: Snapshot) {
  const { retentionPin, retentionDueAt, unpublishedClaim, ...metadata } = row.metadata ?? {};
  if (row.status === "committed" && !row.deleteAfter && !row.lastError && !retentionPin && !retentionDueAt && !unpublishedClaim) return;
  await tx.update(snapshot).set({ status: "committed", deleteAfter: null, lastError: null, metadata })
    .where(and(eq(snapshot.companyId, row.companyId), eq(snapshot.id, row.id)));
}

/** Tells the operator that an unfinished upload goes, and starts its grace. If the report can't be saved, the upload stays. */
async function reportUnfinishedUpload(tx: Tx, row: Snapshot, at: Date) {
  const { persistActivity, publishActivity } = await import("./activity-log.js");
  const [run] = row.sourceRunId ? await tx.select({ issueId: sql<string | null>`coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId})` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, row.companyId), eq(heartbeatRuns.id, row.sourceRunId))) : [];
  const uploads = row.metadata?.uploads as Array<{ byteSize?: unknown }> | undefined;
  const deleteAfter = new Date(at.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS);
  const details = { snapshotId: row.id, baseSnapshotId: row.baseSnapshotId, workspaceId: row.executionWorkspaceId, issueId: run?.issueId ?? null,
    sourceRunId: row.sourceRunId, byteSize: row.byteSize ?? uploads?.at(-1)?.byteSize ?? null, begunAt: row.createdAt.toISOString(), deleteAfter: deleteAfter.toISOString() };
  const { activity, publication } = await persistActivity(tx as unknown as Db, { companyId: row.companyId, actorType: "system",
    actorId: "workspace-snapshot-retention", action: "workspace.unfinished_upload_expiring", entityType: "execution_workspace_snapshot", entityId: row.id, details });
  const { [RETENTION_PIN]: _pin, ...metadata } = row.metadata ?? {};
  await tx.update(snapshot).set({ deleteAfter, lastError: null, metadata: { ...metadata,
    [UPLOAD_REPORT]: { activityId: activity!.id, reportedAt: at.toISOString() } } })
    .where(and(eq(snapshot.companyId, row.companyId), eq(snapshot.id, row.id)));
  afterTransactionCommit(() => {
    publishActivity(publication);
    logger.warn({ code: "workspace_unfinished_upload_expiring", companyId: row.companyId, ...details },
      "an unfinished workspace upload is kept for seven more days; see doc/workspace-storage.md for how to get its files back");
  });
}

/** From when on this save may be deleted. The claim and the retry after an error must agree: a retry time that is
 * written on a save before this moment would become its deadline, days too early. */
function deletionDeadline(row: Snapshot, at: Date) {
  if (row.deleteAfter) return row.deleteAfter;
  if (row.status === "delete_requested") return at;
  const unfinished = row.status === "pending" || row.status === "uploaded";
  const reportedAt = unfinished ? date((row.metadata?.[UPLOAD_REPORT] as { reportedAt?: unknown } | undefined)?.reportedAt) : null;
  return (row.status === "superseded" ? date(row.metadata?.retentionDueAt) : null)
    ?? new Date((unfinished ? reportedAt ?? row.createdAt : at).getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS);
}

/** Producers wake this owner; pinned history carries no speculative retry. */
export function remoteWorkspaceSnapshotRetentionService(db: Db, options: Partial<RemoteWorkspaceSnapshotRetentionConfig> & {
  storage: StorageService; now?: () => Date; batchSize?: number;
}) {
  const now = options.now ?? (() => new Date()), batch = options.batchSize ?? 50;
  const { mode = "off", excludedCompanyIds = [] } = options;
  const included = excludedCompanyIds.length ? notInArray(snapshot.companyId, excludedCompanyIds) : undefined;
  // The operator has to be told before an unfinished upload that needs a base goes for its age.
  const allowed = and(included, not(unreportedUpload), sql`not coalesce(${snapshot.metadata} ? 'keptBeforeShrink', false)`);
  // The database counts microseconds and the worker's clock milliseconds.
  const begunAt = sql`date_trunc('milliseconds', ${snapshot.createdAt})`;
  const unreportedSince = (at: Date) => and(included, unreportedUpload,
    sql`${begunAt} <= ${new Date(at.getTime() - REMOTE_WORKSPACE_UNFINISHED_UPLOAD_MS).toISOString()}::timestamptz`);
  const dryRun = mode === "dry-run";
  let scanStartedAt: Date | null = null;
  let after: string | null = null;
  let scanning = false;
  let rescanRequested = false;
  // A restore can take many seconds, and every save on the server can start a pass. So its answer, a refusal too,
  // can serve other candidates. Expire answers at page entry; this cache does not schedule a retry.
  const restored = new Map<string, { passed: boolean; until: number }>();
  async function tick(
    signal?: AbortSignal,
    scope?: { workspaceIds?: readonly string[]; includeOrphanedCommitted?: boolean },
  ) {
    const result = { checked: 0, pinned: 0, scheduled: 0, deleted: 0, failed: 0, truncated: false };
    if (mode === "off") return result;
    const requestedWorkspaceIds = scope?.workspaceIds?.length ? [...new Set(scope.workspaceIds)] : null;
    let workspaceScopeFilter: SQL | undefined;
    let isScoped = false;
    if (requestedWorkspaceIds) {
      const resolvedWorkspaces = await db.select({
        id: executionWorkspaces.id,
        companyId: executionWorkspaces.companyId,
      }).from(executionWorkspaces).where(inArray(executionWorkspaces.id, requestedWorkspaceIds));
      // Only use the indexed (company_id, execution_workspace_id) fast path when
      // every hinted workspace still exists in execution_workspaces; if any was
      // hard-deleted, fall through to a full scan so orphaned snapshots are not missed.
      if (resolvedWorkspaces.length === requestedWorkspaceIds.length) {
        const companyIds = [...new Set(resolvedWorkspaces.map((row) => row.companyId))];
        workspaceScopeFilter = and(
          inArray(executionWorkspaceSnapshots.companyId, companyIds),
          inArray(executionWorkspaceSnapshots.executionWorkspaceId, requestedWorkspaceIds),
        );
        isScoped = true;
      }
    }
    const includeOrphanedCommitted = isScoped || scope?.includeOrphanedCommitted !== false;
    const trackGlobalCursor = !isScoped && includeOrphanedCommitted;
    const candidateScope = and(allowed, workspaceScopeFilter);
    const failures = new Map<string, number>();
    if (trackGlobalCursor) scanning = true;
    try {
    const at = now();
    for (const [key, proof] of restored) if (proof.until <= at.getTime()) restored.delete(key);
    // A pass over some workspaces only says nothing about the reports that are due elsewhere.
    if (!isScoped && after === null) scanStartedAt = at;
    const wouldClaim: { companyId: string; snapshotId: string }[] = [], wouldReport: typeof wouldClaim = [];
    const afterFilter = trackGlobalCursor && after ? sql`${executionWorkspaceSnapshots.id} > ${after}::uuid` : undefined;
    const pinColumns = {
      id: executionWorkspaceSnapshots.id,
      companyId: executionWorkspaceSnapshots.companyId,
      executionWorkspaceId: executionWorkspaceSnapshots.executionWorkspaceId,
      sourceOperationId: executionWorkspaceSnapshots.sourceOperationId,
      status: executionWorkspaceSnapshots.status,
      metadata: executionWorkspaceSnapshots.metadata,
    };
    const orphanedCommitted = db.$with("orphaned_committed").as(
      db.select(pinColumns).from(executionWorkspaceSnapshots).where(and(
        candidateScope,
        eq(executionWorkspaceSnapshots.status, "committed"),
        isNull(executionWorkspaceSnapshots.deleteAfter),
        afterFilter,
        sql`not exists (select 1 from ${executionWorkspaces} w
          where w.company_id = ${executionWorkspaceSnapshots.companyId}
            and w.id = ${executionWorkspaceSnapshots.executionWorkspaceId}
            and w.metadata->'remoteWorkspace'->>'snapshotId' = ${executionWorkspaceSnapshots.id}::text)`,
      )).offset(0),
    );
    const unscheduled = db.select(pinColumns).from(executionWorkspaceSnapshots).where(and(
      candidateScope,
      inArray(executionWorkspaceSnapshots.status, [...NON_COMMITTED_ACTIVE_STATUSES]),
      isNull(executionWorkspaceSnapshots.deleteAfter),
      afterFilter,
    ));
    const unscheduledCandidates = db.$with("unscheduled_candidates").as(
      includeOrphanedCommitted ? unionAll(
        unscheduled,
        db.select({
          id: orphanedCommitted.id,
          companyId: orphanedCommitted.companyId,
          executionWorkspaceId: orphanedCommitted.executionWorkspaceId,
          sourceOperationId: orphanedCommitted.sourceOperationId,
          status: orphanedCommitted.status,
          metadata: orphanedCommitted.metadata,
        }).from(orphanedCommitted),
      ) : unscheduled,
    );
    const candidates = db.$with("candidates").as(
      unionAll(
        db.select({ id: executionWorkspaceSnapshots.id, companyId: executionWorkspaceSnapshots.companyId }).from(executionWorkspaceSnapshots).where(and(
          candidateScope,
          inArray(executionWorkspaceSnapshots.status, [...NON_COMMITTED_ACTIVE_STATUSES]),
          lte(executionWorkspaceSnapshots.deleteAfter, at),
          afterFilter,
        )),
        db.select({ id: executionWorkspaceSnapshots.id, companyId: executionWorkspaceSnapshots.companyId }).from(executionWorkspaceSnapshots).where(and(
          candidateScope,
          eq(executionWorkspaceSnapshots.status, "committed"),
          isNotNull(executionWorkspaceSnapshots.deleteAfter),
          afterFilter,
        )),
        db.select({ id: unscheduledCandidates.id, companyId: unscheduledCandidates.companyId }).from(unscheduledCandidates)
          .where(sql`not ${recordedPinHolds(db, unscheduledCandidates)}`),
        // Its own failed operation holds it until the report, so a recorded pin doesn't keep it from being reported.
        db.select({ id: snapshot.id, companyId: snapshot.companyId }).from(snapshot).where(and(unreportedSince(at), workspaceScopeFilter, afterFilter)),
      ),
    );
    const rows = await db.with(...(includeOrphanedCommitted ? [orphanedCommitted] : []), unscheduledCandidates, candidates)
      .select({ id: candidates.id, companyId: candidates.companyId })
      .from(candidates)
      .orderBy(asc(candidates.id))
      .limit(batch + 1);
    result.truncated = rows.length > batch;
    // The restore runs between two transactions, so that the workspace's next save, which updates the row that
    // canRelease locks, does not wait for it. Allow one change of replacement. A further
    // miss defers this candidate, whether we're trying to claim it or rechecking a claim.
    const transact = async <T>(work: (tx: Tx) => Promise<T>): Promise<T> => {
      for (let restores = 0; ; restores++) {
        try { return await db.transaction(work); }
        catch (error) {
          if (!(error instanceof RestoreFirst)) throw error;
          if (restores >= MAX_RESTORES_PER_CHECK) throw new Error("remote_workspace_snapshot_restore_limit");
          restored.set(restoreKey(error.save), { passed: await passes(options.storage, error.save, "restore", signal),
            until: at.getTime() + REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS });
        }
      }
    };
    for (const candidate of rows.slice(0, batch)) {
      signal?.throwIfAborted(); result.checked++;
      if (trackGlobalCursor) after = candidate.id;
      // A candidate is not authority to claim a row that has changed company.
      const byId = eq(snapshot.id, candidate.id);
      const own = and(byId, eq(snapshot.companyId, candidate.companyId)), scope = and(own, workspaceScopeFilter, or(allowed, unreportedSince(at)));
      try {
        const claimed = await transact(async tx => {
          const read = tx.select().from(snapshot).where(scope);
          const [row] = await (dryRun ? read : read.for("update"));
          if (!row || row.status === "deleted") return null;
          // A base that a save still names is not up for deletion, so nothing has to replace it.
          const [unreported] = row.baseSnapshotId ? await tx.select({ id: snapshot.id }).from(snapshot).where(and(own, unreportedUpload)) : [];
          const needed = await neededAsBase(tx, row), pin = needed ?? await pinned(tx, row, unreported ? row.sourceOperationId : undefined);
          if (!dryRun && !needed && !(pin && row.status === "committed")
            && !await canRelease(tx, options.storage, row, restored, signal)) {
            await restoreCommitted(tx, row);
            return null;
          }
          if (pin) {
            result.pinned++;
            if (dryRun) return null;
            const metadata: Record<string, unknown> = { ...row.metadata, [RETENTION_PIN]: pin };
            if ((row.status === "superseded" || row.status === "delete_requested") && row.deleteAfter) metadata.retentionDueAt = row.deleteAfter.toISOString();
            if (row.status === "committed") delete metadata.retentionDueAt;
            if (row.deleteAfter || !samePin(row.metadata?.[RETENTION_PIN], pin)) {
              await tx.update(executionWorkspaceSnapshots).set({ deleteAfter: null, metadata,
                ...(row.status === "delete_requested" && !unpublished(row) ? { status: "superseded" as const } : {}) }).where(scope);
            }
            return null;
          }
          if (unreported) {
            if (dryRun) wouldReport.push({ companyId: row.companyId, snapshotId: row.id });
            else { await reportUnfinishedUpload(tx, row, at); result.scheduled++; }
            return null;
          }
          const deadline = deletionDeadline(row, at);
          if (deadline > at) {
            if (dryRun || row.status === "delete_requested") return null;
            result.scheduled++;
            await tx.update(executionWorkspaceSnapshots).set({ deleteAfter: deadline, lastError: null, ...withoutPin(row.metadata),
              ...(row.status === "committed" ? { status: "superseded" as const } : {}) }).where(scope);
            return null;
          }
          if (dryRun) {
            wouldClaim.push({ companyId: row.companyId, snapshotId: row.id });
            return null;
          }
          const { retentionPin: _pin, unpublishedClaim: _claim, ...metadata } = row.metadata ?? {};
          const [saved] = await tx.update(snapshot).set({ status: "delete_requested", deleteAfter: at, lastError: null,
            metadata: unpublished(row) ? { ...metadata, unpublishedClaim: row.id } : metadata })
            .where(scope).returning();
          return saved!;
        });
        if (!claimed) continue;
        // New readers cannot adopt a delete_requested record. Recheck all
        // durable references immediately before any irreversible object I/O.
        const deleted = await transact(async tx => {
          const [current] = await tx.select().from(snapshot).where(scope).for("update");
          if (!current || current.status !== "delete_requested" || (current.deleteAfter && current.deleteAfter > at)) return false;
          const uploads = Array.isArray(current.metadata?.uploads) ? current.metadata.uploads : [];
          const keys = new Set<string>();
          for (const value of uploads) {
            if (!value || typeof value !== "object" || typeof (value as { objectKey?: unknown }).objectKey !== "string") throw new Error("snapshot_upload_reference_invalid");
            keys.add((value as { objectKey: string }).objectKey);
          }
          if (current.objectKey) keys.add(current.objectKey);
          const prefix = `${current.companyId}/workspace-snapshots/${current.executionWorkspaceId}/${current.id}/`;
          for (const key of keys) {
            if (!key.startsWith(prefix) || key.includes("..") || key.includes("\\")) throw new Error("snapshot_upload_scope_invalid");
          }
          const needed = await neededAsBase(tx, current);
          // Keep the claim and the verified successor locked through object I/O.
          if (!needed && !await canRelease(tx, options.storage, current, restored, signal)) {
            await restoreCommitted(tx, current);
            return false;
          }
          const pin = needed ?? await pinned(tx, current);
          if (pin) {
            const published = !unpublished(current);
            await tx.update(snapshot).set({ deleteAfter: null, ...(published ? { status: "superseded" as const } : {}),
              metadata: { ...current.metadata, [RETENTION_PIN]: pin,
                ...(published ? { retentionDueAt: at.toISOString() } : {}) } }).where(scope);
            result.pinned++;
            return false;
          }
          await abortSnapshotAttemptUploads(options.storage, current.companyId, keys, signal);
          for (const key of keys) {
            signal?.throwIfAborted();
            await options.storage.deleteObject(current.companyId, key, { signal, allVersions: true });
            if ((await options.storage.headObject(current.companyId, key, { signal })).exists) throw new Error("snapshot_object_still_present");
          }
          await tx.update(snapshot).set({ status: "deleted", deleteAfter: null, lastError: null, updatedAt: at }).where(scope);
          return true;
        });
        if (!deleted) continue;
        // A parent inspected earlier in this page can now lose its last pin.
        // Revisit it once instead of waiting for an unrelated execution event.
        if (claimed.parentSnapshotId || Array.isArray(claimed.metadata?.importedWorkspaceChildren)
          && claimed.metadata.importedWorkspaceChildren.length > 0) rescanRequested = true;
        result.deleted++;
      } catch (error) {
        if (signal?.aborted) throw error;
        result.failed++;
        const errorCode = cleanupErrorCode(error);
        failures.set(errorCode, (failures.get(errorCode) ?? 0) + 1);
        // Read the row again: this pass can have claimed it, and a publication can have given it a new deadline.
        // Without a retry time a save waits for a later scan. Its deadline, if any, lies ahead, so no pass follows at once.
        if (!dryRun) await db.transaction(async tx => {
          const [row] = await tx.select().from(snapshot).where(scope).for("update");
          if (!row || row.status === "deleted") return;
          await tx.update(snapshot).set({ lastError: "snapshot_cleanup_failed", ...(deletionDeadline(row, at) <= at
            ? { deleteAfter: new Date(at.getTime() + REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS) } : {}) }).where(scope);
        });
      }
    }
    if (wouldClaim.length || wouldReport.length) logger.info({ mode, wouldClaim, ...(wouldReport.length ? { wouldReport } : {}) }, "remote workspace snapshot retention preview");
    if (trackGlobalCursor) {
      if (!result.truncated) {
        after = null;
        // Finish the current ordered scan before revisiting a producer that may
        // have inserted a lower UUID. Repeated hints cannot starve later pages.
        if (rescanRequested) { rescanRequested = false; result.truncated = true; }
      }
    } else if (rescanRequested) {
      rescanRequested = false;
      result.truncated = true;
    }
    return result;
    } finally {
      if (trackGlobalCursor) scanning = false;
      for (const [errorCode, count] of failures) {
        logger.warn({ code: "snapshot_cleanup_failed", count, errorCode, mode }, "remote workspace snapshot retention failed");
      }
    }
  }
  async function resolveHintedWorkspaceIds(input: {
    issueHints: ReadonlyArray<{ companyId: string; issueId: string }>;
    runHints: ReadonlyArray<{ companyId: string; runId: string }>;
  }): Promise<string[]> {
    const workspaceIds = new Set<string>();
    const issueCompanyIds = [...new Set(input.issueHints.map(h => h.companyId))];
    const issueIds = [...new Set(input.issueHints.map(h => h.issueId))];
    if (issueIds.length > 0) {
      const [wsRows, recoveryRows] = await Promise.all([
        db.select({ id: executionWorkspaces.id })
          .from(executionWorkspaces)
          .where(and(
            inArray(executionWorkspaces.companyId, issueCompanyIds),
            inArray(executionWorkspaces.sourceIssueId, issueIds),
          )),
        db.select({ workspaceId: sql<string | null>`${issueRecoveryActions.evidence}->>'workspaceId'` })
          .from(issueRecoveryActions)
          .where(and(
            inArray(issueRecoveryActions.companyId, issueCompanyIds),
            inArray(issueRecoveryActions.sourceIssueId, issueIds),
            sql`${issueRecoveryActions.evidence}->>'workspaceId' ~* ${UUID_PATTERN}`,
          )),
      ]);
      for (const row of wsRows) workspaceIds.add(row.id);
      for (const row of recoveryRows) if (row.workspaceId) workspaceIds.add(row.workspaceId);
    }
    const runCompanyIds = [...new Set(input.runHints.map(h => h.companyId))];
    const runIds = [...new Set(input.runHints.map(h => h.runId))];
    if (runIds.length > 0) {
      const runRows = await db.select({
        workspaceId: sql<string | null>`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'workspaceId'`,
      })
        .from(heartbeatRuns)
        .where(and(
          inArray(heartbeatRuns.companyId, runCompanyIds),
          inArray(heartbeatRuns.id, runIds),
          sql`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'workspaceId' ~* ${UUID_PATTERN}`,
        ));
      for (const row of runRows) if (row.workspaceId) workspaceIds.add(row.workspaceId);
    }
    return [...workspaceIds];
  }
  async function nextDeadlineAt() {
    if (mode === "off") return null;
    // A preview leaves due deadlines untouched. Don't wake immediately for the
    // same rows, but keep deadlines that fell due while paging through the scan.
    const [firstStatus, secondStatus, ...restStatuses] = ACTIVE_SNAPSHOT_STATUSES;
    const perStatusQuery = (status: (typeof ACTIVE_SNAPSHOT_STATUSES)[number]) =>
      db.select({ at: executionWorkspaceSnapshots.deleteAfter })
        .from(executionWorkspaceSnapshots)
        .where(and(allowed, eq(executionWorkspaceSnapshots.status, status), isNotNull(executionWorkspaceSnapshots.deleteAfter),
          dryRun && scanStartedAt ? gt(snapshot.deleteAfter, scanStartedAt) : undefined))
        .orderBy(asc(executionWorkspaceSnapshots.deleteAfter))
        .limit(1);
    // When an unfinished upload has to be reported, or the report tried again. One that is overdue and held wakes nobody.
    const reportAt = sql<Date | null>`greatest(${begunAt} + ${REMOTE_WORKSPACE_UNFINISHED_UPLOAD_MS / 1000} * interval '1 second', ${snapshot.deleteAfter})`;
    const earliestDeadlines = db.$with("earliest_deadlines").as(
      unionAll(perStatusQuery(firstStatus), perStatusQuery(secondStatus), ...restStatuses.map(perStatusQuery),
        db.select({ at: reportAt.as("at") }).from(snapshot).where(and(included, unreportedUpload,
          scanStartedAt ? sql`${reportAt} > ${scanStartedAt.toISOString()}::timestamptz` : undefined)).orderBy(sql`1`).limit(1)),
    );
    const [row] = await db.with(earliestDeadlines)
      .select({ at: sql<Date | null>`min(${earliestDeadlines.at})` })
      .from(earliestDeadlines);
    return row?.at ? new Date(row.at).getTime() : null;
  }
  return {
    tick,
    nextDeadlineAt,
    resolveHintedWorkspaceIds,
    resetCursor: () => { if (scanning || after !== null) rescanRequested = true; },
  };
}

/** Check the whole exclusion list before registering any work. A valid UUID
 * from the wrong instance must not silently enable cleanup everywhere. */
export async function canRegisterSnapshotRetention(db: Pick<Db, "select">, settings: RemoteWorkspaceSnapshotRetentionConfig) {
  const { excludedCompanyIds } = settings;
  const matchedCompanyCount = excludedCompanyIds.length
    ? (await db.select({ id: companies.id }).from(companies).where(inArray(companies.id, excludedCompanyIds))).length
    : 0;
  const unknownCompanyCount = excludedCompanyIds.length - matchedCompanyCount;
  logger.info({ ...settings, matchedCompanyCount }, "remote workspace snapshot retention configured");
  if (unknownCompanyCount) {
    logger.error({ code: "snapshot_retention_unknown_company", unknownCompanyCount },
      "remote workspace snapshot retention disabled: unknown company exclusions");
    return false;
  }
  return settings.mode !== "off";
}

const UUID_CAPTURE = "([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})";
const WORKSPACE_HINT_UUID_RE = new RegExp(`^workspace:${UUID_CAPTURE}$`, "i");
const ISSUE_HINT_UUID_RE = new RegExp(`^issue:${UUID_CAPTURE}:${UUID_CAPTURE}$`, "i");
const RUN_HINT_UUID_RE = new RegExp(`^run:${UUID_CAPTURE}:${UUID_CAPTURE}$`, "i");
const MAX_SCOPED_WORKSPACE_HINTS = 50;

export function registerRemoteWorkspaceSnapshotRetentionWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, service: ReturnType<typeof remoteWorkspaceSnapshotRetentionService>,
  onResult: (result: Awaited<ReturnType<typeof service.tick>>) => void,
  options?: { globalOrphanSweepIntervalMs?: number; coalesceMs?: number },
) {
  const globalOrphanSweepIntervalMs = options?.globalOrphanSweepIntervalMs ?? REMOTE_WORKSPACE_SNAPSHOT_GLOBAL_ORPHAN_SWEEP_MS;
  const coalesceMs = options?.coalesceMs ?? REMOTE_WORKSPACE_SNAPSHOT_COALESCE_MS;
  let next: number | null = null;
  let deadlineTimerAt: number | null = null;
  let fullScanPending = true;
  let deferredGlobalOrphanSweep = false;
  let lastGlobalOrphanSweepAt: number | null = null;
  let orphanSweepInProgress = false;
  const pendingWorkspaceIds = new Set<string>();
  const pendingIssueHints = new Map<string, { companyId: string; issueId: string }>();
  const pendingRunHints = new Map<string, { companyId: string; runId: string }>();
  const nextScheduledAt = (nowMs: number) => {
    const orphanDueAt = deferredGlobalOrphanSweep && lastGlobalOrphanSweepAt !== null
      ? Math.max(nowMs, lastGlobalOrphanSweepAt + globalOrphanSweepIntervalMs)
      : null;
    if (deadlineTimerAt === null) return orphanDueAt;
    if (orphanDueAt === null) return deadlineTimerAt;
    return Math.min(deadlineTimerAt, orphanDueAt);
  };
  return coordinator.register(DELIVERY_QUEUES.remoteWorkspaceSnapshots, {
    retryMs: REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS, coalesceMs, pausePassiveMaintenance: true,
    onSettled: hints => {
      if (!hints || hints.size === 0) {
        fullScanPending = true;
        service.resetCursor();
        return;
      }
      for (const hint of hints) {
        const wsMatch = WORKSPACE_HINT_UUID_RE.exec(hint);
        if (wsMatch) { pendingWorkspaceIds.add(wsMatch[1]!); continue; }
        const issueMatch = ISSUE_HINT_UUID_RE.exec(hint);
        if (issueMatch) { pendingIssueHints.set(`${issueMatch[1]}:${issueMatch[2]}`, { companyId: issueMatch[1]!, issueId: issueMatch[2]! }); continue; }
        const runMatch = RUN_HINT_UUID_RE.exec(hint);
        if (runMatch) { pendingRunHints.set(`${runMatch[1]}:${runMatch[2]}`, { companyId: runMatch[1]!, runId: runMatch[2]! }); continue; }
        fullScanPending = true;
        service.resetCursor();
      }
    },
    run: async signal => {
      next = null;
      const nowMs = Date.now();
      const timerDue = deadlineTimerAt !== null && nowMs >= deadlineTimerAt;
      const globalOrphanSweepDue = lastGlobalOrphanSweepAt === null
        || (nowMs - lastGlobalOrphanSweepAt) >= globalOrphanSweepIntervalMs;
      if (deferredGlobalOrphanSweep && globalOrphanSweepDue) {
        fullScanPending = true;
      }
      if (!fullScanPending && !timerDue && (pendingIssueHints.size > 0 || pendingRunHints.size > 0)) {
        const issueEntries = [...pendingIssueHints.entries()];
        const runEntries = [...pendingRunHints.entries()];
        if (issueEntries.length + runEntries.length > MAX_SCOPED_WORKSPACE_HINTS) {
          fullScanPending = true;
        } else {
          // Separate in-flight hints from newly arriving hints, and restore
          // in-flight hints on failure so neither concurrent wakes nor retries are lost.
          pendingIssueHints.clear();
          pendingRunHints.clear();
          let resolvedIds: string[];
          try {
            resolvedIds = await service.resolveHintedWorkspaceIds({
              issueHints: issueEntries.map(([, hint]) => hint),
              runHints: runEntries.map(([, hint]) => hint),
            });
          } catch (error) {
            for (const [key, hint] of issueEntries) pendingIssueHints.set(key, hint);
            for (const [key, hint] of runEntries) pendingRunHints.set(key, hint);
            throw error;
          }
          for (const id of resolvedIds) pendingWorkspaceIds.add(id);
          if (pendingWorkspaceIds.size === 0) {
            next = nextScheduledAt(Date.now());
            return;
          }
        }
      }
      const runScoped = !fullScanPending && !timerDue
        && pendingWorkspaceIds.size > 0 && pendingWorkspaceIds.size <= MAX_SCOPED_WORKSPACE_HINTS;
      if (runScoped) {
        const workspaceIds = [...pendingWorkspaceIds];
        pendingWorkspaceIds.clear();
        let result: Awaited<ReturnType<typeof service.tick>>;
        try {
          result = await service.tick(signal, { workspaceIds });
        } catch (error) {
          for (const id of workspaceIds) pendingWorkspaceIds.add(id);
          throw error;
        }
        onResult(result);
        if (result.truncated) {
          fullScanPending = true;
          next = Date.now() + 1000;
        } else if (result.scheduled > 0 || result.deleted > 0 || result.failed > 0) {
          deadlineTimerAt = await service.nextDeadlineAt();
          next = nextScheduledAt(Date.now());
        } else {
          next = nextScheduledAt(Date.now());
        }
        return;
      }
      const wasFullScanPending = fullScanPending;
      const hadPendingHints = pendingWorkspaceIds.size > 0 || pendingIssueHints.size > 0 || pendingRunHints.size > 0;
      const includeOrphanedCommitted = orphanSweepInProgress
        || ((wasFullScanPending || deferredGlobalOrphanSweep || pendingWorkspaceIds.size > MAX_SCOPED_WORKSPACE_HINTS)
          && globalOrphanSweepDue);
      if (wasFullScanPending || pendingWorkspaceIds.size > MAX_SCOPED_WORKSPACE_HINTS) {
        fullScanPending = false;
        if (includeOrphanedCommitted) {
          pendingIssueHints.clear();
          pendingRunHints.clear();
          if (pendingWorkspaceIds.size > 0) {
            service.resetCursor();
            pendingWorkspaceIds.clear();
          }
        } else {
          // A global orphan pass was requested during cooldown; schedule one
          // deferred orphan pass at cooldown expiry so released committed rows
          // are never forgotten.
          deferredGlobalOrphanSweep = true;
          pendingIssueHints.clear();
          pendingRunHints.clear();
          if (pendingWorkspaceIds.size > 0) {
            service.resetCursor();
            pendingWorkspaceIds.clear();
          }
        }
      }
      const result = includeOrphanedCommitted
        ? await service.tick(signal)
        : await service.tick(signal, { includeOrphanedCommitted: false });
      onResult(result);
      if (result.truncated) {
        fullScanPending = true;
        if (includeOrphanedCommitted) orphanSweepInProgress = true;
        next = Date.now() + 1000;
      } else {
        if (includeOrphanedCommitted) {
          orphanSweepInProgress = false;
          deferredGlobalOrphanSweep = false;
          lastGlobalOrphanSweepAt = Date.now();
        }
        deadlineTimerAt = await service.nextDeadlineAt();
        // If timerDue ran a fast non-orphan pass while scoped hints were queued,
        // run those scoped hints right away instead of dropping them.
        const stillHasScopedHints = !wasFullScanPending && hadPendingHints
          && (pendingWorkspaceIds.size > 0 || pendingIssueHints.size > 0 || pendingRunHints.size > 0);
        next = stillHasScopedHints ? Date.now() : nextScheduledAt(Date.now());
      }
    },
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

import { and, asc, desc, eq, exists, gt, inArray, isNotNull, isNull, lte, ne, notInArray, or, sql, type SQL, type SQLWrapper } from "drizzle-orm";
import { alias, unionAll } from "drizzle-orm/pg-core";
import { activityLog, companies, executionWorkspaceSnapshots, executionWorkspaces, heartbeatRuns, issueRecoveryActions, workspaceOperations, type Db } from "@paperclipai/db";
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
export const REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS = 15 * 60_000;
export const REMOTE_WORKSPACE_SNAPSHOT_COALESCE_MS = 1_000;
const SNAPSHOT_ABORT_CONCURRENCY = 8;
const MAX_PROOFS_PER_CHECK = 2;
/** A replacement that fails this often is reported by name and not read again while the store shows the same object. */
const MAX_PROOF_TRIES = 3;
const OBJECT_MISSING = "snapshot_object_missing";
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
  constructor(readonly save: Snapshot, readonly restores: boolean) { super("workspace_save_prove_first"); }
}

/** What reading one replacement in full has shown. It holds while the store shows the same object. */
type Proof = { object: string; restores: boolean; passed: boolean; tries: number; retryAt: number };

/** Reads replacements in full, outside every transaction, and remembers what that showed. */
function replacementProofs(storage: StorageService) {
  // The proof is about this company's save, these stored bytes and this list.
  const key = (save: Snapshot) => `${save.companyId}:${save.id}:${save.sha256}:${save.manifestDigest}`;
  const known = new Map<string, Proof>();
  const named = new Set<string>();
  const name = (save: Snapshot, code: string, detail: Record<string, unknown> = {}) => {
    if (named.has(`${code}:${save.id}`)) return;
    named.add(`${code}:${save.id}`);
    logger.error({ code, companyId: save.companyId, workspaceId: save.executionWorkspaceId, snapshotId: save.id, ...detail },
      "workspace save needs a look");
  };
  return {
    name,
    /** One good replacement is remembered for one pass. A failed one keeps its count, so that passes cannot read it for ever. */
    forgetPassed() { for (const [id, proof] of known) if (proof.passed) known.delete(id); },
    /** Call with the rows locked. It asks the store for the object's name only, never for its bytes. */
    async holds(save: Snapshot, restores: boolean, at: Date, signal?: AbortSignal) {
      const stored = await storedObject(storage, save, signal);
      if (!stored) { name(save, "snapshot_replacement_missing"); return false; }
      const unreadable = await recordFailure(save);
      if (unreadable) { name(save, "snapshot_replacement_unverified", { errorCode: unreadable }); return false; }
      const proof = known.get(key(save));
      if (proof?.object !== stored || (proof.passed ? restores && !proof.restores
        : proof.tries < MAX_PROOF_TRIES && proof.retryAt <= at.getTime())) throw new ProveFirst(save, restores);
      return proof.passed;
    },
    async prove({ save, restores }: ProveFirst, at: Date, signal?: AbortSignal) {
      const stored = await storedObject(storage, save, signal);
      if (!stored) return;
      const before = known.get(key(save));
      const tries = before && !before.passed && before.object === stored ? before.tries + 1 : 1;
      let passed = false;
      try {
        const { verifyRetentionSnapshot } = await import("./remote-workspace-snapshot-storage.js");
        await verifyRetentionSnapshot(storage, save, restores ? "restore" : "read", signal);
        passed = true;
      } catch (error) {
        signal?.throwIfAborted();
        const errorCode = cleanupErrorCode(error);
        logger.warn({ snapshotId: save.id, restores, tries, errorCode }, "workspace save verification failed");
        if (tries >= MAX_PROOF_TRIES) name(save, "snapshot_replacement_unverified", { tries, errorCode });
      }
      known.set(key(save), { object: stored, restores, passed, tries, retryAt: at.getTime() + REMOTE_WORKSPACE_SNAPSHOT_RETRY_MS });
    },
  };
}

async function storedObject(storage: StorageService, save: Snapshot, signal?: AbortSignal) {
  return (await import("./remote-workspace-snapshot-storage.js")).storedRetentionObject(storage, save, signal);
}

async function recordFailure(save: Snapshot) {
  const { verifyRetentionRecord } = await import("./remote-workspace-snapshot-storage.js");
  try { await verifyRetentionRecord(save); return null; } catch (error) { return cleanupErrorCode(error); }
}

/** Whether this save may go, and which object the store shows for it now. `shown` is null when it shows none, or
 * another one than the claim named: then the save may be gone, and its row must not say that it is there. */
async function releaseTest(tx: Tx, storage: StorageService, proofs: ReturnType<typeof replacementProofs>, row: Snapshot,
  { at, lock, signal }: { at: Date; lock: boolean; signal?: AbortSignal }): Promise<{ release: boolean; shown: string | null }> {
  if (unpublished(row)) return { release: true, shown: null };
  const retired = await explicitlyRetired(tx, row, lock);
  // Older generations can already be tombstones. Walk the ledger, not just
  // live objects. Strictly increasing generations also rule out cycles.
  const descendants = tx.select().from(snapshot).where(and(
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
  )).orderBy(desc(snapshot.generation));
  const successors = retired ? [] : await (lock ? descendants.for("share") : descendants);
  // Nothing replaces it and it says so already. A last save is looked at in every pass, so it must not cost a request.
  if (row.status === "committed" && !retired && !successors.length) return { release: false, shown: null };
  const stored = await storedObject(storage, row, signal);
  const claimed = row.status === "delete_requested" ? row.metadata?.claimedObject : undefined;
  const shown = claimed === undefined || claimed === stored ? stored : null;
  // A missing HEAD can hide historical versions. Never interpret it as
  // evidence that an all-versions delete is harmless. Only a claim goes on
  // without it: its delete may have been done and its answer lost. The
  // replacement below is the evidence then, as it was for the claim.
  if (!shown && row.status !== "delete_requested") {
    proofs.name(row, OBJECT_MISSING);
    return { release: false, shown };
  }
  const unreadable = shown ? await recordFailure(row) : null;
  if (unreadable) {
    proofs.name(row, "snapshot_unreadable", { errorCode: unreadable });
    return { release: false, shown };
  }
  if (retired) return { release: true, shown };
  for (const successor of successors) {
    if (await explicitlyRetired(tx, successor, lock)) continue;
    const restores = row.format !== WORKSPACE_ARCHIVE_FORMAT || successor.format !== WORKSPACE_ARCHIVE_FORMAT;
    if (await proofs.holds(successor, restores, at, signal)) return { release: true, shown };
  }
  if (!shown) proofs.name(row, OBJECT_MISSING);
  return { release: false, shown };
}

/** The save stays. It counts as committed again only if the store has just shown its object. */
async function keep(tx: Tx, row: Snapshot, shown: string | null) {
  const scope = and(eq(snapshot.companyId, row.companyId), eq(snapshot.id, row.id));
  if (!shown && row.status !== "committed") {
    if (row.lastError === OBJECT_MISSING && !row.deleteAfter) return;
    await tx.update(snapshot).set({ deleteAfter: null, lastError: OBJECT_MISSING,
      ...(row.status === "superseded" && row.deleteAfter
        ? { metadata: { ...row.metadata, retentionDueAt: row.deleteAfter.toISOString() } } : {}) }).where(scope);
    return;
  }
  const { retentionPin, retentionDueAt, unpublishedClaim, claimedObject, ...metadata } = row.metadata ?? {};
  if (row.status === "committed" && !row.deleteAfter && !row.lastError && !retentionPin && !retentionDueAt && !unpublishedClaim
    && !claimedObject) return;
  await tx.update(snapshot).set({ status: "committed", deleteAfter: null, lastError: null, metadata }).where(scope);
}

/** A reference holds the save. That gives up a claim, unless the claim's object may be gone already. */
async function hold(tx: Tx, row: Snapshot, pin: Pin, shown: string | null) {
  const { claimedObject, ...kept } = row.metadata ?? {};
  const claimed = row.status === "delete_requested" && !unpublished(row), readable = claimed && shown !== null;
  const metadata: Record<string, unknown> = { ...(readable ? kept : row.metadata), [RETENTION_PIN]: pin };
  if ((row.status === "superseded" || row.status === "delete_requested") && row.deleteAfter) metadata.retentionDueAt = row.deleteAfter.toISOString();
  if (row.status === "committed") delete metadata.retentionDueAt;
  if (!row.deleteAfter && !readable && samePin(row.metadata?.[RETENTION_PIN], pin)) return;
  await tx.update(snapshot).set({ deleteAfter: null, metadata, ...(readable ? { status: "superseded" as const } : {}),
    ...(claimed && !readable ? { lastError: OBJECT_MISSING } : {}) })
    .where(and(eq(snapshot.companyId, row.companyId), eq(snapshot.id, row.id)));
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
  const { mode = "off", excludedCompanyIds = [], excludedWorkspaceIds = [] } = options;
  const allowed = and(excludedCompanyIds.length ? notInArray(snapshot.companyId, excludedCompanyIds) : undefined,
    excludedWorkspaceIds.length ? notInArray(snapshot.executionWorkspaceId, excludedWorkspaceIds) : undefined);
  const dryRun = mode === "dry-run";
  let previewStartedAt: Date | null = null;
  let after: string | null = null;
  let scanning = false;
  let rescanRequested = false;
  const proofs = replacementProofs(options.storage);
  // One pass of a preview: what it has listed, and which of those held another save.
  const listed = new Set<string>(), released = new Set<string>();
  async function tick(signal?: AbortSignal) {
    scanning = true;
    const failures = new Map<string, number>();
    try {
    const at = now(), result = { checked: 0, pinned: 0, scheduled: 0, deleted: 0, failed: 0, truncated: false };
    if (mode === "off") return result;
    if (after === null) {
      // A preview deletes nothing, so the same saves are due in every pass. It keeps what it has read, or it would read it all again each time.
      if (!dryRun) proofs.forgetPassed();
      else { previewStartedAt = at; listed.clear(); released.clear(); }
    }
    const wouldClaim: { companyId: string; workspaceId: string; snapshotId: string; byteSize: number | null }[] = [];
    const afterFilter = after ? sql`${executionWorkspaceSnapshots.id} > ${after}::uuid` : undefined;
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
        db.select({ id: executionWorkspaceSnapshots.id, companyId: executionWorkspaceSnapshots.companyId }).from(executionWorkspaceSnapshots).where(and(
          allowed,
          inArray(executionWorkspaceSnapshots.status, [...NON_COMMITTED_ACTIVE_STATUSES]),
          lte(executionWorkspaceSnapshots.deleteAfter, at),
          afterFilter,
        )),
        db.select({ id: executionWorkspaceSnapshots.id, companyId: executionWorkspaceSnapshots.companyId }).from(executionWorkspaceSnapshots).where(and(
          allowed,
          eq(executionWorkspaceSnapshots.status, "committed"),
          isNotNull(executionWorkspaceSnapshots.deleteAfter),
          afterFilter,
        )),
        db.select({ id: unscheduledCandidates.id, companyId: unscheduledCandidates.companyId }).from(unscheduledCandidates)
          .where(sql`not ${recordedPinHolds(db, unscheduledCandidates)}`),
      ),
    );
    const rows = await db.with(orphanedCommitted, unscheduledCandidates, candidates)
      .select({ id: candidates.id, companyId: candidates.companyId })
      .from(candidates)
      .orderBy(asc(candidates.id))
      .limit(batch + 1);
    result.truncated = rows.length > batch;
    // The replacement is read between two transactions, so that the workspace's next save, which updates the row that
    // releaseTest locks, does not wait for it. Allow one change of replacement. A further
    // miss defers this candidate, whether we're trying to claim it or rechecking a claim.
    const transact = async <T>(work: (tx: Tx) => Promise<T>): Promise<T> => {
      for (let reads = 0; ; reads++) {
        try { return await db.transaction(work); }
        catch (error) {
          if (!(error instanceof ProveFirst)) throw error;
          if (reads >= MAX_PROOFS_PER_CHECK) throw new Error("remote_workspace_snapshot_restore_limit");
          await proofs.prove(error, at, signal);
        }
      }
    };
    const page = rows.slice(0, batch);
    let unscanned = page.length;
    for (const candidate of page) {
      signal?.throwIfAborted();
      if (unscanned-- > 0) after = candidate.id;
      if (listed.has(candidate.id)) continue;
      result.checked++;
      // A candidate is not authority to claim a row that has changed company.
      const byId = eq(snapshot.id, candidate.id);
      const scope = and(byId, eq(snapshot.companyId, candidate.companyId), allowed);
      try {
        const claimed = await transact(async tx => {
          const read = tx.select().from(snapshot).where(scope);
          const [row] = await (dryRun ? read : read.for("update"));
          if (!row || row.status === "deleted") return null;
          const pin = await pinned(tx, row, released);
          // A held save stays whatever its replacement is like, so don't read that. Two do need the test: a claim, whose
          // object may be gone, and a workspace's current save, which must count as committed again.
          const { release, shown } = pin && (row.status === "committed" || row.status === "superseded" && pin.kind !== "workspace")
            ? { release: true, shown: null } : await releaseTest(tx, options.storage, proofs, row, { at, lock: !dryRun, signal });
          if (!release) {
            if (!dryRun) await keep(tx, row, shown);
            return null;
          }
          if (pin) {
            result.pinned++;
            if (!dryRun) await hold(tx, row, pin, shown);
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
            listed.add(row.id);
            wouldClaim.push({ companyId: row.companyId, workspaceId: row.executionWorkspaceId, snapshotId: row.id, byteSize: row.byteSize });
            // Once this save is gone it holds nothing, and the real run comes back for what it held. So look at that again.
            const imported = Array.isArray(row.metadata?.importedWorkspaceChildren)
              ? row.metadata.importedWorkspaceChildren as Array<{ snapshotId: string }> : [];
            const held = [...imported.map(child => child.snapshotId), ...(unpublished(row) && row.parentSnapshotId ? [row.parentSnapshotId] : [])];
            if (held.length) { released.add(row.id); page.push(...held.map(id => ({ id, companyId: row.companyId }))); }
            return null;
          }
          const { retentionPin: _pin, unpublishedClaim: _claim, ...metadata } = row.metadata ?? {};
          const [saved] = await tx.update(snapshot).set({ status: "delete_requested", deleteAfter: at, lastError: null,
            metadata: unpublished(row) ? { ...metadata, unpublishedClaim: row.id } : { ...metadata, ...(shown ? { claimedObject: shown } : {}) } })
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
          // Keep the claim and the verified successor locked through object I/O.
          const { release, shown } = await releaseTest(tx, options.storage, proofs, current, { at, lock: true, signal });
          if (!release) {
            await keep(tx, current, shown);
            return false;
          }
          const pin = await pinned(tx, current);
          if (pin) {
            await hold(tx, current, pin, shown);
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
    if (wouldClaim.length) logger.info({ mode, wouldClaim }, "remote workspace snapshot retention preview");
    if (!result.truncated) {
      after = null;
      // Finish the current ordered scan before revisiting a producer that may
      // have inserted a lower UUID. Repeated hints cannot starve later pages.
      if (rescanRequested) { rescanRequested = false; result.truncated = true; }
    }
    return result;
    } finally {
      scanning = false;
      for (const [errorCode, count] of failures) {
        logger.warn({ code: "snapshot_cleanup_failed", count, errorCode, mode }, "remote workspace snapshot retention failed");
      }
    }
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
          previewStartedAt ? gt(snapshot.deleteAfter, previewStartedAt) : undefined))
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
  return { tick, nextDeadlineAt, resetCursor: () => { if (scanning || after !== null) rescanRequested = true; } };
}

/** Check the whole exclusion list before registering any work. A valid UUID
 * from the wrong instance must not silently enable cleanup everywhere. */
export async function canRegisterSnapshotRetention(db: Pick<Db, "select" | "selectDistinct">, settings: RemoteWorkspaceSnapshotRetentionConfig) {
  const { excludedCompanyIds, excludedWorkspaceIds } = settings;
  const matchedCompanyCount = excludedCompanyIds.length
    ? (await db.select({ id: companies.id }).from(companies).where(inArray(companies.id, excludedCompanyIds))).length
    : 0;
  const unknownCompanyCount = excludedCompanyIds.length - matchedCompanyCount;
  // A deleted workspace can still have saves, so ask the ledger.
  const matchedWorkspaceCount = excludedWorkspaceIds.length
    ? (await db.selectDistinct({ id: snapshot.executionWorkspaceId }).from(snapshot)
      .where(inArray(snapshot.executionWorkspaceId, excludedWorkspaceIds))).length
    : 0;
  const unknownWorkspaceCount = excludedWorkspaceIds.length - matchedWorkspaceCount;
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

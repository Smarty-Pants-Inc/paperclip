import { createHash, randomUUID } from "node:crypto";
import { sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import type { StorageService } from "../../storage/types.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import {
  compactSettledNativeRunnerCheckpoints,
  type NativeRunnerCheckpointCompactionResult,
} from "./native-runner-checkpoint-compaction.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import type { NativeCheckpointKeepSweepMode } from "./native-checkpoint-keep-sweep-setting.js";

export {
  NATIVE_CHECKPOINT_KEEP_SWEEP_SETTING,
  readNativeCheckpointKeepSweepMode,
  type NativeCheckpointKeepSweepMode,
} from "./native-checkpoint-keep-sweep-setting.js";

/*
 * Per native session, the sweep keeps the checkpoint rows of the newest two runs with a complete header and of every
 * run that a later read may still need. It copies each older run's rows to the durable object store, reads the copy
 * back and compares it with the rows, and only then deletes the rows, in the transaction that verified the copy.
 *
 * A session is (company, agent, native issue, native session), the scope the resume selector reads. Beyond the
 * newest two, a run is kept when:
 *  - its finalization is not settled, it is not settled itself, or any run of its issue is the issue's live run;
 *  - any run of its session is live (a live run may be reading its source, or fall back past itself);
 *  - it is the run the resume selector would resume from, or the newest complete run older than that run (a box
 *    whose runner last ran there names it), or the newest committed complete run of the session;
 *  - a task session names it as its last run;
 *  - a later run inherits its process identity, or it holds a live or reusable environment lease;
 *  - its session has a filesystem-independence receipt, which binds the stored bytes of older runs' headers.
 * Retirement headers never count as complete, and a retired run is left to checkpoint expiration, its owner.
 */

export const NATIVE_CHECKPOINT_KEEP_NEWEST_COMPLETE_RUNS = 2;
export const NATIVE_CHECKPOINT_ARCHIVE_SCHEMA = "paperclip.native-runner-checkpoint-archive.v1";
/**
 * Versioned key prefix under the company prefix: `<companyId>/<prefix>/<nativeSessionId>/<runId>/<attemptId>.json`.
 * Each export attempt has its own key, so a failed upload, which the storage service cleans up, can never remove a
 * copy that another attempt (for example another server during a deploy) wrote and verified.
 */
export const NATIVE_CHECKPOINT_ARCHIVE_PREFIX = "native-runner-checkpoint-archive/v1";

const SETTLED_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out"] as const;
const SETTLED_FINALIZATION_PHASES = ["committed", "terminal_failure"] as const;
const HELD_LEASE_STATUSES = ["active", "retained", "pending_cleanup"] as const;
const REUSABLE_LEASE_POLICIES = ["reuse_by_environment", "reuse_by_execution_workspace"] as const;
/** A retirement header holds at most 100 run ids, far below this size; a larger header is never one. */
const RETIREMENT_HEADER_MAX_STORED_BYTES = 16 * 1024;
const DEFAULT_MAX_RUNS = 100;
const MAX_RUNS_PER_PASS = 200;
const DEFAULT_TIME_BUDGET_MS = 60_000;
/** A run is copied in memory, so a larger one is left in place and counted. */
const DEFAULT_MAX_RUN_BYTES = 128 * 1024 * 1024;
const STORAGE_TIMEOUT_MS = 120_000;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function nativeCheckpointArchiveObjectKey(binding: {
  companyId: string; nativeSessionId: string; runId: string; attemptId: string;
}) {
  for (const id of [binding.companyId, binding.nativeSessionId, binding.runId, binding.attemptId]) {
    if (!UUID.test(id)) throw new SweepFailure("native_checkpoint_archive_key_invalid");
  }
  return `${binding.companyId}/${NATIVE_CHECKPOINT_ARCHIVE_PREFIX}/${binding.nativeSessionId}/${binding.runId}/${binding.attemptId}.json`;
}

export type NativeCheckpointArchivePart = { part: string; bytes: number; sha256: string };
export type NativeCheckpointArchive = {
  schema: typeof NATIVE_CHECKPOINT_ARCHIVE_SCHEMA;
  companyId: string;
  agentId: string;
  issueId: string;
  runId: string;
  nativeSessionId: string;
  exportedAt: string;
  /** One entry per stored row; `bytes` and `sha256` cover the row's material as Postgres jsonb text (UTF-8). */
  manifest: { partCount: number; totalBytes: number; parts: NativeCheckpointArchivePart[] };
  /** Each row's material exactly as stored, the encrypted envelope, never decrypted. */
  parts: Array<{ part: string; updatedAt: string; material: string }>;
};

export type NativeCheckpointKeepSweepOptions = {
  mode: NativeCheckpointKeepSweepMode;
  storage?: StorageService | null;
  maxRuns?: number;
  afterRunId?: string;
  /** Cursor for the compaction that runs after the deletes. */
  compactionAfterRunId?: string;
  /** Run only the compaction page: the keep sweep already walked its backlog this pass. */
  compactionOnly?: boolean;
  timeBudgetMs?: number;
  maxRunBytes?: number;
  signal?: AbortSignal;
  now?: () => Date;
};

export type NativeCheckpointKeepSweepResult = {
  mode: NativeCheckpointKeepSweepMode;
  inspectedRuns: number;
  /** dry: the runs, rows and stored bytes that `on` would export and delete. */
  eligibleRuns: number;
  eligibleRows: number;
  eligibleBytes: number;
  exportedRuns: number;
  exportedBytes: number;
  deletedRuns: number;
  deletedRows: number;
  /** Stored size (pg_column_size) of the deleted rows. */
  deletedBytes: number;
  /** Runs left in place because a keep condition held, by condition. */
  kept: Record<string, number>;
  /** Runs left in place because their export was not written or not verified, by reason. */
  notDeleted: Record<string, number>;
  nextCursor: string | null;
  /** The page reached the end of the backlog: no candidate after it, and every candidate on it was looked at. */
  walked: boolean;
  /** The page stopped at its time budget or signal before it looked at every candidate. */
  truncated: boolean;
  /** The existing settled-checkpoint compaction, run after the deletes in `on`; its bytes are its own. */
  compaction: NativeRunnerCheckpointCompactionResult | null;
};

type Executor = Pick<Db, "execute">;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Candidate = { runId: string; companyId: string; agentId: string; issueId: string; sessionId: string };
type StoredRow = { part: string; material: string; updatedAt: string; storedBytes: number };
type ResumeProtection = { sourceId: string | null; sourcePredecessorId: string | null };

class KeptRun extends Error {
  constructor(readonly reason: string) { super(reason); }
}

/** A failure the sweep names itself. Its code is its whole message, and it holds no outside text. */
class SweepFailure extends Error {
  constructor(readonly code: string) { super(code); this.name = "SweepFailure"; }
}

function count(target: Record<string, number>, key: string) {
  target[key] = (target[key] ?? 0) + 1;
}

function sha256(value: string | Buffer) {
  return createHash("sha256").update(value).digest("hex");
}

/**
 * A short code that names a failure. It never reads the message, which may carry query text or storage details:
 * only the error's code (the sweep's own codes, a driver's or the store's) and its class name.
 */
function safeCode(error: unknown): string {
  if (error instanceof KeptRun) return error.reason;
  if (error && typeof error === "object" && "code" in error && typeof (error as { code?: unknown }).code === "string") {
    const code = (error as { code: string }).code;
    if (/^[a-z0-9_:.-]{1,80}$/i.test(code)) return code;
  }
  return error instanceof Error && /^[A-Za-z]{1,60}$/.test(error.name) ? error.name : "unknown";
}

const list = (values: readonly string[]) => sql.join(values.map(value => sql`${value}`), sql`, `);

/** A header row that is a real checkpoint header, not a retirement marker. */
function completeHeader(alias: string): SQL {
  return sql.raw(`(${alias}.part = 'header' and case when pg_column_size(${alias}.material) > ${RETIREMENT_HEADER_MAX_STORED_BYTES} then true
    else coalesce(${alias}.material->>'schema', '') not like 'paperclip.native-runner-checkpoint-retirement.%' end)`);
}

/** Complete-header runs of the candidate's session; `r` is the run and `c` its header row. */
function sessionCompleteRuns(candidate: Candidate): SQL {
  return sql`native_runner_checkpoints c
    join heartbeat_runs r on r.id = c.run_id and r.company_id = c.company_id
    where r.company_id = ${candidate.companyId}::uuid and r.agent_id = ${candidate.agentId}::uuid
      and c.issue_id = ${candidate.issueId}::uuid and r.native_session_id = ${candidate.sessionId}::uuid
      and ${completeHeader("c")}`;
}

async function selectCandidates(db: Executor, afterRunId: string | undefined, limit: number): Promise<Candidate[]> {
  // Rank every complete header of a session, live runs included, so the newest two count whatever their state.
  return [...await db.execute<Candidate>(sql`
    with complete as (
      select c.run_id, c.company_id, r.agent_id, c.issue_id, r.native_session_id, r.created_at
      from native_runner_checkpoints c
      join heartbeat_runs r on r.id = c.run_id and r.company_id = c.company_id
      where ${completeHeader("c")} and r.native_session_id is not null
    ), ranked as (
      select complete.*, row_number() over (
        partition by company_id, agent_id, issue_id, native_session_id order by created_at desc, run_id desc) as newer
      from complete
    )
    select ranked.run_id::text as "runId", ranked.company_id::text as "companyId", ranked.agent_id::text as "agentId",
      ranked.issue_id::text as "issueId", ranked.native_session_id::text as "sessionId"
    from ranked
    join heartbeat_runs r on r.id = ranked.run_id
    join native_run_finalizations f on f.run_id = ranked.run_id and f.company_id = ranked.company_id
    where ranked.newer > ${NATIVE_CHECKPOINT_KEEP_NEWEST_COMPLETE_RUNS}
      ${afterRunId ? sql`and ranked.run_id > ${afterRunId}::uuid` : sql``}
      and r.status in (${list(SETTLED_RUN_STATUSES)}) and r.finished_at is not null
      and f.phase in (${list(SETTLED_FINALIZATION_PHASES)}) and f.lease_owner is null and f.recovery_state is null
    order by ranked.run_id
    limit ${limit}`)];
}

/** The run a new turn of this session resumes from, as the resume selector picks it, and the run before it. */
async function resumeProtection(db: Db, candidate: Candidate, now: Date): Promise<ResumeProtection> {
  const source = await findNativeSessionResumeRun(db, {
    companyId: candidate.companyId,
    agentId: candidate.agentId,
    issueId: candidate.issueId,
    normalizedSessionId: candidate.sessionId,
    beforeCreatedAt: now,
    includeProgressBarrier: true,
  });
  if (!source) return { sourceId: null, sourcePredecessorId: null };
  const [predecessor] = await db.execute<{ runId: string }>(sql`
    select r.id::text as "runId" from ${sessionCompleteRuns(candidate)}
      and (r.created_at, r.id) < (select created_at, id from heartbeat_runs where id = ${source.id}::uuid)
    order by r.created_at desc, r.id desc limit 1`);
  return { sourceId: source.id, sourcePredecessorId: predecessor?.runId ?? null };
}

/**
 * Every keep condition, read again for one run. With `lock`, the finalization row is taken FOR UPDATE SKIP LOCKED
 * first, as the compaction does, and a locked row keeps the run.
 */
async function assertDeletable(db: Db | Tx, candidate: Candidate, input: {
  lock: boolean; now: Date; resumeCache?: Map<string, Promise<ResumeProtection>>;
}) {
  const [finalization] = await db.execute<{ phase: string; leaseOwner: string | null; recoveryState: string | null }>(sql`
    select phase, lease_owner as "leaseOwner", recovery_state as "recoveryState"
    from native_run_finalizations
    where company_id = ${candidate.companyId}::uuid and issue_id = ${candidate.issueId}::uuid and run_id = ${candidate.runId}::uuid
    ${input.lock ? sql`for update skip locked` : sql``}`);
  if (!finalization) {
    const [present] = await db.execute<{ present: boolean }>(sql`
      select true as present from native_run_finalizations where run_id = ${candidate.runId}::uuid`);
    throw new KeptRun(present ? "finalization_locked" : "finalization_missing");
  }
  if (!(SETTLED_FINALIZATION_PHASES as readonly string[]).includes(finalization.phase)
    || finalization.leaseOwner !== null || finalization.recoveryState !== null) throw new KeptRun("finalization_unsettled");

  const [run] = await db.execute<{ status: string; finished: boolean; sessionId: string | null; agentId: string; issueId: string | null }>(sql`
    select status, finished_at is not null as finished, native_session_id::text as "sessionId",
      agent_id::text as "agentId", issue_id::text as "issueId"
    from heartbeat_runs
    where id = ${candidate.runId}::uuid and company_id = ${candidate.companyId}::uuid`);
  if (!run || run.sessionId !== candidate.sessionId || run.agentId !== candidate.agentId) throw new KeptRun("session_changed");
  if (!(SETTLED_RUN_STATUSES as readonly string[]).includes(run.status) || !run.finished) throw new KeptRun("run_not_settled");

  const [facts] = await db.execute<{
    liveIssue: boolean; liveRun: boolean; independence: boolean; lastRunPointer: boolean;
    inheritedIdentity: boolean; heldLease: boolean; newerComplete: number; newestCommitted: string | null;
  }>(sql`
    select
      exists (select 1 from issues i where i.company_id = ${candidate.companyId}::uuid and i.execution_run_id is not null
        and i.id in (${candidate.issueId}::uuid, ${run.issueId ?? candidate.issueId}::uuid)) as "liveIssue",
      exists (select 1 from heartbeat_runs s
        where s.company_id = ${candidate.companyId}::uuid and s.native_session_id = ${candidate.sessionId}::uuid
          and (s.status not in (${list(SETTLED_RUN_STATUSES)}) or s.finished_at is null)) as "liveRun",
      exists (select 1 from heartbeat_runs s
        where s.company_id = ${candidate.companyId}::uuid and s.native_session_id = ${candidate.sessionId}::uuid
          and coalesce(s.runner_profile_json, '{}'::jsonb) ? 'nativeHarnessFilesystemIndependence') as "independence",
      exists (select 1 from agent_task_sessions t
        where t.company_id = ${candidate.companyId}::uuid and t.last_run_id = ${candidate.runId}::uuid) as "lastRunPointer",
      -- A run that took over this run's process reads this run's rows only while it is live or not yet settled
      -- (executor reattachment, controller recovery, successor admission). It is also held while it is one of the
      -- session's newest two, as a margin. An inheritor settled behind two newer complete runs protects nothing.
      exists (select 1 from heartbeat_runs s
        left join native_run_finalizations sf on sf.run_id = s.id and sf.company_id = s.company_id
        where s.company_id = ${candidate.companyId}::uuid and s.native_session_id = ${candidate.sessionId}::uuid
          and s.runner_profile_json->>'inheritedProcessIdentityRunId' = ${candidate.runId}::text
          and (s.status not in (${list(SETTLED_RUN_STATUSES)}) or s.finished_at is null
            or sf.run_id is null or sf.phase not in (${list(SETTLED_FINALIZATION_PHASES)})
            or sf.lease_owner is not null or sf.recovery_state is not null
            or (select count(*) from ${sessionCompleteRuns(candidate)} and (r.created_at, r.id) > (s.created_at, s.id))
              < ${NATIVE_CHECKPOINT_KEEP_NEWEST_COMPLETE_RUNS})) as "inheritedIdentity",
      exists (select 1 from environment_leases l
        where l.company_id = ${candidate.companyId}::uuid and l.heartbeat_run_id = ${candidate.runId}::uuid
          and (l.status in (${list(HELD_LEASE_STATUSES)})
            or (l.status = 'released' and l.lease_policy in (${list(REUSABLE_LEASE_POLICIES)})))) as "heldLease",
      (select count(*)::int from ${sessionCompleteRuns(candidate)}
        and (r.created_at, r.id) > (select created_at, id from heartbeat_runs where id = ${candidate.runId}::uuid)) as "newerComplete",
      (select r.id::text from ${sessionCompleteRuns(candidate)}
        and exists (select 1 from native_run_finalizations f where f.run_id = r.id and f.phase = 'committed')
        order by r.created_at desc, r.id desc limit 1) as "newestCommitted"`);
  if (!facts) throw new KeptRun("facts_unavailable");
  if (facts.liveIssue) throw new KeptRun("issue_has_live_run");
  if (facts.liveRun) throw new KeptRun("session_has_live_run");
  if (facts.newerComplete < NATIVE_CHECKPOINT_KEEP_NEWEST_COMPLETE_RUNS) throw new KeptRun("within_newest_complete");
  if (facts.independence) throw new KeptRun("filesystem_independence_session");
  if (facts.lastRunPointer) throw new KeptRun("task_session_last_run");
  if (facts.inheritedIdentity) throw new KeptRun("inherited_process_identity");
  if (facts.heldLease) throw new KeptRun("held_environment_lease");

  const key = JSON.stringify([candidate.companyId, candidate.agentId, candidate.issueId, candidate.sessionId]);
  let protection = input.resumeCache?.get(key);
  if (!protection) {
    protection = resumeProtection(db as Db, candidate, input.now);
    input.resumeCache?.set(key, protection);
  }
  const resume = await protection;
  if (resume.sourceId === candidate.runId) throw new KeptRun("resume_source");
  if (resume.sourcePredecessorId === candidate.runId) throw new KeptRun("resume_source_predecessor");
  if (facts.newestCommitted === candidate.runId) throw new KeptRun("newest_committed");
}

type RowSize = { part: string; storedBytes: number };

/** Part names and stored sizes only, for the first look and the dry run; no material is read. */
async function readRowSizes(db: Executor, candidate: Candidate): Promise<RowSize[]> {
  const rows = [...await db.execute<RowSize & { retired: boolean }>(sql`
    select part, pg_column_size(material)::int as "storedBytes",
      (part = 'header' and not ${completeHeader("native_runner_checkpoints")}) as retired
    from native_runner_checkpoints
    where company_id = ${candidate.companyId}::uuid and issue_id = ${candidate.issueId}::uuid and run_id = ${candidate.runId}::uuid
    order by part`)];
  if (!rows.some(row => row.part === "header")) throw new KeptRun("header_missing");
  if (rows.some(row => row.retired)) throw new KeptRun("retired");
  return rows.map(row => ({ part: row.part, storedBytes: row.storedBytes }));
}

async function readStoredRows(db: Executor, candidate: Candidate, lock: boolean): Promise<StoredRow[]> {
  const rows = [...await db.execute<StoredRow>(sql`
    select part, material::text as material,
      to_char(updated_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as "updatedAt",
      pg_column_size(material)::int as "storedBytes"
    from native_runner_checkpoints
    where company_id = ${candidate.companyId}::uuid and issue_id = ${candidate.issueId}::uuid and run_id = ${candidate.runId}::uuid
    order by part
    ${lock ? sql`for update skip locked` : sql``}`)];
  if (lock) {
    const [all] = await db.execute<{ rows: number }>(sql`
      select count(*)::int as rows from native_runner_checkpoints where run_id = ${candidate.runId}::uuid`);
    if ((all?.rows ?? 0) !== rows.length) throw new KeptRun("checkpoint_rows_locked");
  }
  const header = rows.find(row => row.part === "header");
  if (!header) throw new KeptRun("header_missing");
  const schema = (JSON.parse(header.material) as { schema?: unknown }).schema;
  if (typeof schema === "string" && schema.startsWith("paperclip.native-runner-checkpoint-retirement.")) throw new KeptRun("retired");
  return rows;
}

function manifestOf(rows: ReadonlyArray<{ part: string; material: string }>): NativeCheckpointArchive["manifest"] {
  const parts = rows.map(row => ({ part: row.part, bytes: Buffer.byteLength(row.material, "utf8"), sha256: sha256(row.material) }));
  return { partCount: parts.length, totalBytes: parts.reduce((sum, part) => sum + part.bytes, 0), parts };
}

function sameManifest(left: NativeCheckpointArchive["manifest"], right: unknown) {
  const other = right as NativeCheckpointArchive["manifest"] | null;
  if (!other || !Array.isArray(other.parts) || left.partCount !== other.partCount || left.totalBytes !== other.totalBytes
    || left.parts.length !== other.parts.length) return false;
  const byPart = new Map(other.parts.map(part => [part.part, part]));
  return byPart.size === other.parts.length && left.parts.every(part => {
    const entry = byPart.get(part.part);
    return entry !== undefined && entry.bytes === part.bytes && entry.sha256 === part.sha256;
  });
}

async function readObject(storage: StorageService, companyId: string, objectKey: string, maxBytes: number, signal: AbortSignal) {
  const object = await storage.getObject(companyId, objectKey, { signal });
  const chunks: Buffer[] = [];
  let bytes = 0;
  for await (const chunk of object.stream) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
    bytes += buffer.length;
    if (bytes > maxBytes) {
      object.stream.destroy();
      throw new SweepFailure("export_verification_mismatch");
    }
    chunks.push(buffer);
  }
  return Buffer.concat(chunks);
}

/**
 * The object read back must hold exactly the rows about to be deleted: the same part count, total bytes and sha256
 * of every part, both in its manifest and in the material it carries, and the bytes the store acknowledged.
 */
async function verifyExport(input: {
  storage: StorageService; candidate: Candidate; objectKey: string; rows: readonly StoredRow[];
  put: { byteSize: number; sha256: string }; signal: AbortSignal;
}) {
  const head = await input.storage.headObject(input.candidate.companyId, input.objectKey, { signal: input.signal });
  if (!head.exists || (head.contentLength !== undefined && head.contentLength !== input.put.byteSize)) {
    throw new SweepFailure("export_verification_mismatch");
  }
  const body = await readObject(input.storage, input.candidate.companyId, input.objectKey, input.put.byteSize, input.signal);
  if (body.length !== input.put.byteSize || sha256(body) !== input.put.sha256) throw new SweepFailure("export_verification_mismatch");
  let archive: NativeCheckpointArchive;
  try { archive = JSON.parse(body.toString("utf8")) as NativeCheckpointArchive; }
  catch { throw new SweepFailure("export_verification_mismatch"); }
  const expected = manifestOf(input.rows);
  const carried = Array.isArray(archive.parts) && archive.parts.every(part => typeof part?.part === "string" && typeof part.material === "string")
    ? manifestOf(archive.parts) : null;
  if (archive.schema !== NATIVE_CHECKPOINT_ARCHIVE_SCHEMA || archive.companyId !== input.candidate.companyId
    || archive.agentId !== input.candidate.agentId || archive.issueId !== input.candidate.issueId
    || archive.runId !== input.candidate.runId || archive.nativeSessionId !== input.candidate.sessionId
    || !sameManifest(expected, archive.manifest) || !sameManifest(expected, carried)) {
    throw new SweepFailure("export_verification_mismatch");
  }
}

export type NativeCheckpointArchiveRestoreResult = { runId: string; parts: number; bytes: number };

/**
 * Puts one exported run's rows back exactly as they were stored, from its archive object. It refuses an archive
 * whose manifest does not match the parts it carries, a run that no longer exists, and a run that has rows now, and
 * it reads the restored rows back and compares them with the manifest before it commits. Set the sweep to `off`
 * first; otherwise the next server start may export and delete the restored run again.
 */
export async function restoreNativeRunnerCheckpointArchive(db: Db, storage: StorageService, input: {
  companyId: string; objectKey: string; signal?: AbortSignal;
}): Promise<NativeCheckpointArchiveRestoreResult> {
  if (!UUID.test(input.companyId) || !input.objectKey.startsWith(`${input.companyId}/${NATIVE_CHECKPOINT_ARCHIVE_PREFIX}/`)) {
    throw new SweepFailure("native_checkpoint_archive_key_invalid");
  }
  const signal = storageSignal(input.signal ?? new AbortController().signal);
  const head = await storage.headObject(input.companyId, input.objectKey, { signal });
  if (!head.exists) throw new SweepFailure("native_checkpoint_archive_missing");
  const body = await readObject(storage, input.companyId, input.objectKey, head.contentLength ?? 2 * DEFAULT_MAX_RUN_BYTES, signal);
  let archive: NativeCheckpointArchive;
  try { archive = JSON.parse(body.toString("utf8")) as NativeCheckpointArchive; }
  catch { throw new SweepFailure("native_checkpoint_archive_invalid"); }
  const carried = Array.isArray(archive.parts) && archive.parts.every(part => typeof part?.part === "string"
    && typeof part.material === "string" && typeof part.updatedAt === "string") ? archive.parts : null;
  if (archive.schema !== NATIVE_CHECKPOINT_ARCHIVE_SCHEMA || archive.companyId !== input.companyId || !carried
    || ![archive.agentId, archive.issueId, archive.runId, archive.nativeSessionId].every(id => typeof id === "string" && UUID.test(id))
    || !sameManifest(manifestOf(carried), archive.manifest)) {
    throw new SweepFailure("native_checkpoint_archive_invalid");
  }
  const run: Candidate = { runId: archive.runId, companyId: archive.companyId, agentId: archive.agentId,
    issueId: archive.issueId, sessionId: archive.nativeSessionId };
  await db.transaction(async (tx: Tx) => {
    const [owner] = await tx.execute<{ id: string }>(sql`
      select id from heartbeat_runs
      where id = ${run.runId}::uuid and company_id = ${run.companyId}::uuid and agent_id = ${run.agentId}::uuid
        and native_issue_id = ${run.issueId}::uuid and native_session_id = ${run.sessionId}::uuid
      for share`);
    if (!owner) throw new SweepFailure("native_checkpoint_archive_run_missing");
    const [present] = await tx.execute<{ rows: number }>(sql`
      select count(*)::int as rows from native_runner_checkpoints
      where company_id = ${run.companyId}::uuid and run_id = ${run.runId}::uuid`);
    if ((present?.rows ?? 0) > 0) throw new SweepFailure("native_checkpoint_archive_restore_conflict");
    for (const part of carried) {
      await tx.execute(sql`
        insert into native_runner_checkpoints (company_id, issue_id, run_id, part, material, updated_at)
        values (${run.companyId}::uuid, ${run.issueId}::uuid, ${run.runId}::uuid, ${part.part}, ${part.material}::jsonb,
          ${part.updatedAt}::timestamptz)`);
    }
    const restored = [...await tx.execute<{ part: string; material: string }>(sql`
      select part, material::text as material from native_runner_checkpoints
      where company_id = ${run.companyId}::uuid and run_id = ${run.runId}::uuid order by part`)];
    if (!sameManifest(manifestOf(restored), archive.manifest)) throw new SweepFailure("native_checkpoint_archive_restore_mismatch");
  });
  return { runId: run.runId, parts: carried.length, bytes: archive.manifest.totalBytes };
}

function archiveBody(candidate: Candidate, rows: readonly StoredRow[], exportedAt: Date): Buffer {
  const archive: NativeCheckpointArchive = {
    schema: NATIVE_CHECKPOINT_ARCHIVE_SCHEMA,
    companyId: candidate.companyId,
    agentId: candidate.agentId,
    issueId: candidate.issueId,
    runId: candidate.runId,
    nativeSessionId: candidate.sessionId,
    exportedAt: exportedAt.toISOString(),
    manifest: manifestOf(rows),
    parts: rows.map(row => ({ part: row.part, updatedAt: row.updatedAt, material: row.material })),
  };
  return Buffer.from(JSON.stringify(archive), "utf8");
}

function storageSignal(signal: AbortSignal) {
  return AbortSignal.any([signal, AbortSignal.timeout(STORAGE_TIMEOUT_MS)]);
}

/**
 * After a failure that follows a good upload, removes that attempt's object, best effort. The delete of a run's
 * rows is all or nothing, so rows still present mean it did not commit and the object copies nothing that is gone.
 * With no rows (a commit that failed after it applied, or another writer's delete) or no answer, the object stays.
 * It has its own time limit, so a page that ran out of time still cleans up.
 */
async function removeUnusedExport(db: Db, storage: StorageService, candidate: Candidate, objectKey: string) {
  try {
    const [present] = await db.execute<{ rows: number }>(sql`
      select count(*)::int as rows from native_runner_checkpoints
      where company_id = ${candidate.companyId}::uuid and issue_id = ${candidate.issueId}::uuid and run_id = ${candidate.runId}::uuid`);
    if ((present?.rows ?? 0) === 0) {
      logger.warn({ code: "export_attempt_kept_rows_absent", runId: candidate.runId, objectKey },
        "native checkpoint keep sweep kept an unused export because the run's rows are gone");
      return;
    }
    await storage.deleteObject(candidate.companyId, objectKey, { signal: AbortSignal.timeout(STORAGE_TIMEOUT_MS) });
  } catch (error) {
    logger.warn({ code: "export_attempt_cleanup_failed", cause: safeCode(error), runId: candidate.runId, objectKey },
      "native checkpoint keep sweep could not remove an unused export");
  }
}

async function sweepOneRun(db: Db, candidate: Candidate, options: {
  mode: "dry" | "on"; storage: StorageService | null; maxRunBytes: number; now: Date; signal: AbortSignal;
  resumeCache: Map<string, Promise<ResumeProtection>>;
}, result: NativeCheckpointKeepSweepResult) {
  let sizes: RowSize[];
  try {
    // An unlocked first look: a run that is kept is never exported.
    await assertDeletable(db, candidate, { lock: false, now: options.now, resumeCache: options.resumeCache });
    sizes = await readRowSizes(db, candidate);
  } catch (error) {
    if (error instanceof KeptRun) { count(result.kept, error.reason); return; }
    count(result.notDeleted, "assessment_failed");
    logger.warn({ code: safeCode(error), runId: candidate.runId }, "native checkpoint keep sweep could not assess a run; it is kept");
    return;
  }
  const storedBytes = sizes.reduce((sum, row) => sum + row.storedBytes, 0);
  if (storedBytes > options.maxRunBytes) { count(result.notDeleted, "export_too_large"); return; }
  if (options.mode === "dry") {
    result.eligibleRuns += 1;
    result.eligibleRows += sizes.length;
    result.eligibleBytes += storedBytes;
    return;
  }
  if (!options.storage) { count(result.notDeleted, "export_store_unavailable"); return; }
  let rows: StoredRow[];
  try { rows = await readStoredRows(db, candidate, false); }
  catch (error) {
    if (error instanceof KeptRun) { count(result.kept, error.reason); return; }
    count(result.notDeleted, "assessment_failed");
    return;
  }
  const objectKey = nativeCheckpointArchiveObjectKey({ companyId: candidate.companyId, nativeSessionId: candidate.sessionId,
    runId: candidate.runId, attemptId: randomUUID() });
  const body = archiveBody(candidate, rows, options.now);
  if (body.length > options.maxRunBytes) { count(result.notDeleted, "export_too_large"); return; }

  let put: { byteSize: number; sha256: string };
  try {
    const written = await options.storage.putFile({
      companyId: candidate.companyId, namespace: NATIVE_CHECKPOINT_ARCHIVE_PREFIX, objectKey,
      originalFilename: `${candidate.runId}.json`, contentType: "application/json", body, signal: storageSignal(options.signal),
    });
    if (written.objectKey !== objectKey || written.byteSize !== body.length || written.sha256 !== sha256(body)) {
      count(result.notDeleted, "export_put_receipt_mismatch");
      await removeUnusedExport(db, options.storage, candidate, objectKey);
      return;
    }
    put = { byteSize: written.byteSize, sha256: written.sha256 };
  } catch (error) {
    count(result.notDeleted, "export_put_failed");
    logger.warn({ code: safeCode(error), runId: candidate.runId }, "native checkpoint keep sweep could not export a run; it is kept");
    return;
  }
  result.exportedRuns += 1;
  result.exportedBytes += put.byteSize;

  // Set by the last statement of the transaction body. Once it is set, an error can only come from COMMIT or later,
  // so the delete may have applied and the object must stay.
  let bodyDone = false;
  try {
    const deleted = await db.transaction(async (tx: Tx) => {
      await assertDeletable(tx, candidate, { lock: true, now: options.now });
      const locked = await readStoredRows(tx, candidate, true);
      if (!sameManifest(manifestOf(rows), manifestOf(locked))) throw new SweepFailure("export_rows_changed");
      await verifyExport({ storage: options.storage!, candidate, objectKey, rows: locked, put, signal: storageSignal(options.signal) });
      const removed = [...await tx.execute<{ part: string }>(sql`
        delete from native_runner_checkpoints
        where company_id = ${candidate.companyId}::uuid and issue_id = ${candidate.issueId}::uuid and run_id = ${candidate.runId}::uuid
        returning part`)];
      if (removed.length !== locked.length) throw new SweepFailure("delete_count_mismatch");
      const done = { rows: locked.length, bytes: locked.reduce((sum, row) => sum + row.storedBytes, 0) };
      bodyDone = true;
      return done;
    });
    result.deletedRuns += 1;
    result.deletedRows += deleted.rows;
    result.deletedBytes += deleted.bytes;
  } catch (error) {
    if (bodyDone) {
      count(result.notDeleted, "delete_commit_unknown");
      logger.warn({ code: "export_attempt_kept_commit_unknown", cause: safeCode(error), runId: candidate.runId, objectKey },
        "native checkpoint keep sweep could not confirm a run's delete; its export is kept");
      return;
    }
    if (error instanceof KeptRun) count(result.kept, error.reason);
    else {
      const reason = error instanceof SweepFailure && /^(export_[a-z_]+|delete_count_mismatch)$/.test(error.code)
        ? error.code : "export_verification_failed";
      count(result.notDeleted, reason);
      logger.warn({ code: safeCode(error), runId: candidate.runId }, "native checkpoint keep sweep did not verify a run's export; it is kept");
    }
    await removeUnusedExport(db, options.storage, candidate, objectKey);
  }
}

/**
 * One bounded pass: at most `maxRuns` candidates after the cursor, within the time budget, then, in `on`, the
 * existing settled-checkpoint compaction over what remains. `off` reads and changes nothing.
 */
export async function sweepNativeRunnerCheckpointsKeepNewest(
  db: Db,
  options: NativeCheckpointKeepSweepOptions,
): Promise<NativeCheckpointKeepSweepResult> {
  const result: NativeCheckpointKeepSweepResult = {
    mode: options.mode, inspectedRuns: 0, eligibleRuns: 0, eligibleRows: 0, eligibleBytes: 0,
    exportedRuns: 0, exportedBytes: 0, deletedRuns: 0, deletedRows: 0, deletedBytes: 0,
    kept: {}, notDeleted: {}, nextCursor: null, walked: false, truncated: false, compaction: null,
  };
  if (options.mode !== "dry" && options.mode !== "on") return result;
  const mode = options.mode;
  const maxRuns = Math.max(1, Math.min(options.maxRuns ?? DEFAULT_MAX_RUNS, MAX_RUNS_PER_PASS));
  const budget = AbortSignal.timeout(Math.max(1, options.timeBudgetMs ?? DEFAULT_TIME_BUDGET_MS));
  const signal = options.signal ? AbortSignal.any([options.signal, budget]) : budget;
  const now = options.now?.() ?? new Date();

  const candidates = options.compactionOnly ? [] : await selectCandidates(db, options.afterRunId, maxRuns + 1);
  const page = candidates.slice(0, maxRuns);
  result.nextCursor = candidates.length > maxRuns ? page.at(-1)?.runId ?? null : null;
  result.walked = candidates.length <= maxRuns;
  let lastProcessed: string | null = options.afterRunId ?? null;
  const resumeCache = new Map<string, Promise<ResumeProtection>>();
  for (const candidate of page) {
    if (signal.aborted) {
      // Not walked: the next page starts after the last run looked at, or from the start if none was.
      result.nextCursor = lastProcessed;
      result.walked = false;
      result.truncated = true;
      break;
    }
    result.inspectedRuns += 1;
    await sweepOneRun(db, candidate, {
      mode, storage: options.storage ?? null, maxRunBytes: options.maxRunBytes ?? DEFAULT_MAX_RUN_BYTES, now, signal, resumeCache,
    }, result);
    lastProcessed = candidate.runId;
  }

  if (mode === "on" && !signal.aborted) {
    result.compaction = await compactSettledNativeRunnerCheckpoints(db, {
      maxRuns, afterRunId: options.compactionAfterRunId, signal,
    });
  }
  return result;
}

export type NativeCheckpointKeepSweepWalkTotals = Omit<NativeCheckpointKeepSweepResult, "nextCursor" | "walked" | "truncated" | "compaction"> & {
  pages: number;
  failedPages: number;
  /** False when the walk stopped after failed pages, before the end of the backlog. */
  complete: boolean;
  compaction: Pick<NativeRunnerCheckpointCompactionResult,
    "inspectedRuns" | "compactedRuns" | "skippedRuns" | "failedRuns" | "beforeBytes" | "afterBytes">;
};

function emptyWalkTotals(mode: NativeCheckpointKeepSweepMode): NativeCheckpointKeepSweepWalkTotals {
  return {
    mode, pages: 0, failedPages: 0, complete: false, inspectedRuns: 0, eligibleRuns: 0, eligibleRows: 0, eligibleBytes: 0,
    exportedRuns: 0, exportedBytes: 0, deletedRuns: 0, deletedRows: 0, deletedBytes: 0, kept: {}, notDeleted: {},
    compaction: { inspectedRuns: 0, compactedRuns: 0, skippedRuns: 0, failedRuns: 0, beforeBytes: 0, afterBytes: 0 },
  };
}

function addPage(totals: NativeCheckpointKeepSweepWalkTotals, page: NativeCheckpointKeepSweepResult) {
  totals.pages += 1;
  for (const key of ["inspectedRuns", "eligibleRuns", "eligibleRows", "eligibleBytes", "exportedRuns", "exportedBytes",
    "deletedRuns", "deletedRows", "deletedBytes"] as const) totals[key] += page[key];
  for (const [reason, runs] of Object.entries(page.kept)) totals.kept[reason] = (totals.kept[reason] ?? 0) + runs;
  for (const [reason, runs] of Object.entries(page.notDeleted)) totals.notDeleted[reason] = (totals.notDeleted[reason] ?? 0) + runs;
  if (page.compaction) {
    for (const key of ["inspectedRuns", "compactedRuns", "skippedRuns", "failedRuns", "beforeBytes", "afterBytes"] as const) {
      totals.compaction[key] += page.compaction[key];
    }
  }
}

/**
 * Walks the backlog once after each server start, one bounded page per coordinator turn, the cadence of the startup
 * checkpoint expiration. A run kept or not verified this time is looked at again on the next start. Each page logs
 * its own counts; when the walk ends, one line logs the totals of every page.
 */
export function registerNativeCheckpointKeepSweepWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  db: Db,
  options: {
    mode: NativeCheckpointKeepSweepMode; storage: () => StorageService | null;
    maxRuns?: number; timeBudgetMs?: number; pageDelayMs?: number;
  },
) {
  let pending = options.mode === "dry" || options.mode === "on";
  let cursor: string | undefined;
  let compactionCursor: string | undefined;
  let sweepWalked = false;
  let failedPasses = 0;
  let stalledPages = 0;
  const totals = emptyWalkTotals(options.mode);
  const finish = (complete: boolean) => {
    totals.complete = complete;
    logger.info(totals, options.mode === "dry"
      ? "native checkpoint keep sweep finished, dry run: nothing changed" : "native checkpoint keep sweep finished");
  };
  return coordinator.register(DELIVERY_QUEUES.nativeCheckpointKeepSweep, {
    retryMs: options.pageDelayMs ?? 1000,
    pausePassiveMaintenance: true,
    run: async signal => {
      if (!pending) return;
      try {
        const result = await sweepNativeRunnerCheckpointsKeepNewest(db, {
          mode: options.mode, storage: options.mode === "on" ? options.storage() : null,
          maxRuns: options.maxRuns, timeBudgetMs: options.timeBudgetMs, afterRunId: cursor,
          compactionAfterRunId: compactionCursor, compactionOnly: sweepWalked, signal,
        });
        cursor = result.nextCursor ?? undefined;
        sweepWalked ||= result.walked;
        compactionCursor = result.compaction?.nextCursor ?? undefined;
        // A page that ran out of time before it looked at one run made no progress; three in a row end the walk.
        stalledPages = result.truncated && result.inspectedRuns === 0 ? stalledPages + 1 : 0;
        pending = (!sweepWalked || compactionCursor !== undefined) && stalledPages < 3;
        addPage(totals, result);
        logger.info({
          ...result,
          compaction: result.compaction && {
            inspectedRuns: result.compaction.inspectedRuns, compactedRuns: result.compaction.compactedRuns,
            failedRuns: result.compaction.failedRuns, beforeBytes: result.compaction.beforeBytes, afterBytes: result.compaction.afterBytes,
          },
        }, options.mode === "dry" ? "native checkpoint keep sweep, dry run: nothing changed" : "native checkpoint keep sweep");
        if (!pending) finish(stalledPages < 3 && sweepWalked);
      } catch (err) {
        totals.failedPages += 1;
        pending = ++failedPasses < 3;
        logger.warn({ code: safeCode(err), failedPasses }, "native checkpoint keep sweep pass failed");
        if (!pending) finish(false);
      }
    },
    hasPending: async () => pending,
  });
}

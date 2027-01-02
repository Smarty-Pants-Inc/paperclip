import { setTimeout as delay } from "node:timers/promises";
import { addAbortSignal } from "node:stream";
import { sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { openingExpired } from "./checkpoint-notices.fork.js";
import { getStorageService } from "../../storage/index.js";
import { digest, listing, MovedCheckpoint, openCheckpointPiece, UnreadCheckpoint, type Listing, type SavedRun } from "./checkpoint-file.fork.js";

export type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];
export function bounded<T>(db: Db, work: (tx: Tx) => Promise<T>) {
  return db.transaction(async tx => {
    await tx.execute(sql`select set_config('lock_timeout','5s',true), set_config('statement_timeout','30s',true),
      set_config('idle_in_transaction_session_timeout','30s',true)`);
    return work(tx);
  });
}

export async function movedRuns(tx: Tx, scope: SQL) {
  return tx.execute<SavedRun>(sql`select m.company_id as "companyId", m.issue_id as "issueId", m.run_id as "runId"
    from heartbeat_runs r join native_runner_checkpoints m on m.run_id=r.id and m.company_id=r.company_id
    where m.part='moved' and ${scope}
      -- Do not prefetch a long journal's entire history. The latest
      -- successful writer is needed for admission. A stale local journal or
      -- a prior attachment can name an older run; those readers restore by id.
      and not exists (select from heartbeat_runs newer
        join native_runner_checkpoints h on h.run_id=newer.id and h.part='header'
        where newer.company_id=r.company_id and newer.native_session_id=r.native_session_id
          and newer.agent_id=r.agent_id and newer.native_issue_id=r.native_issue_id
          and newer.status='succeeded' and newer.finished_at is not null
          and (newer.created_at,newer.id)>(r.created_at,r.id))
    order by m.run_id`);
}

function failure(error: unknown) {
  if (error instanceof UnreadCheckpoint) return error;
  const e = error as { $metadata?: { httpStatusCode?: number }; status?: number; code?: string; name?: string } | null;
  const status = e?.$metadata?.httpStatusCode ?? e?.status;
  if (status === 403 || status === 401 || e?.name === "AccessDenied") return new UnreadCheckpoint("refused");
  if (status === 404 || e?.code === "ENOENT" || e?.name === "NoSuchKey") return new UnreadCheckpoint();
  return new UnreadCheckpoint("away");
}

export async function fetchPiece(run: SavedRun, piece: Listing["pieces"][number]) {
  const signal = AbortSignal.timeout(30_000);
  try {
    const { stream } = await getStorageService().getObject(run.companyId, piece.name, { signal });
    const bytes = Buffer.alloc(piece.bytes);
    let offset = 0;
    for await (const chunk of addAbortSignal(signal, stream)) {
      if (offset + chunk.length > bytes.length) throw new UnreadCheckpoint();
      offset += Buffer.from(chunk).copy(bytes, offset);
    }
    if (offset !== bytes.length || digest(bytes) !== piece.sha256) throw new UnreadCheckpoint();
    return bytes;
  } catch (error) { throw failure(error); }
}

function owner(run: SavedRun) {
  return sql`run_id=${run.runId}::uuid and company_id=${run.companyId}::uuid and issue_id=${run.issueId}::uuid`;
}

async function readListing(tx: Tx, run: SavedRun) {
  const [row] = await tx.execute<{ index: Listing }>(sql`select material - 'key' - 'removed' as index
    from native_runner_checkpoints where ${owner(run)} and part='moved'`);
  return row && listing(run, row.index);
}

async function processPiece(tx: Tx, run: SavedRun, index: Listing, n: number, bytes: Buffer,
  check: boolean, seen: Set<string>) {
  const [finalization] = await tx.execute(sql`select 1 from native_run_finalizations where ${owner(run)} for update`);
  const [header] = await tx.execute(sql`select 1 from native_runner_checkpoints where ${owner(run)} and part='header'
    and coalesce(material->>'schema','') not like 'paperclip.native-runner-checkpoint-retirement.%' for update`);
  if (!header || !finalization) return "retired";
  const [current] = await tx.execute<{ index: Listing; wrapped: Record<string, unknown>; removed: string[] }>(sql`
    select material - 'key' - 'removed' as index, material->'key' as wrapped, material->'removed' as removed
    from native_runner_checkpoints where ${owner(run)} and part='moved' for update`);
  if (!current || current.index?.id !== index.id) return "changed";
  if (JSON.stringify(listing(run, current.index)) !== JSON.stringify(index)
    || !Array.isArray(current.removed) || current.removed.some(p => typeof p !== "string")) throw new UnreadCheckpoint();
  const removed = new Set(current.removed);
  const rows = (() => {
    try { return openCheckpointPiece(run, index, index.pieces[n]!, current.wrapped, bytes); }
    catch { throw new UnreadCheckpoint(); }
  })();
  for (const row of rows) {
    if (seen.has(row.part)) throw new UnreadCheckpoint();
    seen.add(row.part);
  }
  if (check) return "ok";
  // The same locks still cover the authenticated version and the latest
  // removals. A loose record may have been rewritten after any earlier piece.
  const rest = rows.filter(row => !removed.has(row.part));
  if (rest.length) await tx.execute(sql`
    insert into native_runner_checkpoints(company_id, issue_id, run_id, part, material, updated_at)
    select ${run.companyId}::uuid, ${run.issueId}::uuid, ${run.runId}::uuid, v.part, v.material::jsonb, (v.at||'Z')::timestamptz
    from jsonb_to_recordset(${JSON.stringify(rest)}::jsonb) as v(part text, at text, material text)
    on conflict (run_id, part) do nothing`);
  if (n === index.pieces.length - 1) {
    const [deleted] = await tx.execute(sql`delete from native_runner_checkpoints where ${owner(run)}
      and part='moved' and material->>'id'=${index.id} returning 1`);
    if (!deleted) throw new UnreadCheckpoint();
  }
  return "ok";
}

export async function readMovedRun(db: Db, run: SavedRun, check = false,
  report?: (name: string, reason: UnreadCheckpoint["kind"]) => void) {
  // A manual restore may race another restore followed by a second move.
  // Restart from piece zero, never count the old copy towards the new one.
  retry: for (let attempt = 0; attempt < 4; attempt++) {
    const index = await bounded(db, tx => readListing(tx, run));
    if (!index) return;
    const seen = new Set<string>();
    for (const [n, piece] of index.pieces.entries()) {
      try {
        const bytes = await fetchPiece(run, piece);
        const outcome = await bounded(db, tx => processPiece(tx, run, index, n, bytes, check, seen));
        if (outcome === "changed") continue retry;
        if (outcome === "retired") {
          if (!check && !await bounded(db, tx => readListing(tx, run))) return;
          throw new UnreadCheckpoint();
        }
      } catch (error) {
        const current = await bounded(db, tx => readListing(tx, run));
        if (current?.id !== index.id) continue retry;
        if (!check || !report) throw error;
        report(piece.name, failure(error).kind);
      }
    }
    return;
  }
  throw new UnreadCheckpoint("away");
}

// One in flight per server. A cancelled caller releases only its own wait.
let tail = Promise.resolve();
const pending = new WeakMap<Db, Map<string, Promise<void>>>();
export function restoreMovedRun(db: Db, run: SavedRun, signal?: AbortSignal) {
  signal?.throwIfAborted();
  const jobs = pending.get(db) ?? new Map<string, Promise<void>>();
  pending.set(db, jobs);
  const name = [run.companyId, run.issueId, run.runId].join("/");
  let job = jobs.get(name);
  if (!job) {
    job = tail.then(() => readMovedRun(db, run)).catch(error => { throw failure(error); }).finally(() => jobs.delete(name));
    jobs.set(name, job);
    tail = job.catch(() => {});
  }
  if (!signal) return job;
  return new Promise<void>((resolve, reject) => {
    const stop = () => reject(signal.reason);
    signal.addEventListener("abort", stop, { once: true });
    job.then(resolve, reject).finally(() => signal.removeEventListener("abort", stop));
  });
}

// A predecessor may be learned only from the local journal. Retry the read,
// not the launch. In particular, wrap the *entire* projection transaction:
// the exception must release the source locks before any request to storage.
export async function withRestoredCheckpoint<T>(db: Db, read: () => Promise<T>, signal?: AbortSignal) {
  for (;;) {
    signal?.throwIfAborted();
    try { return await read(); }
    catch (error) {
      if (!(error instanceof MovedCheckpoint)) throw error;
      await waitForCheckpoint(stop => restoreMovedRun(db, error.run, stop), signal);
    }
  }
}

export class CheckpointWaitExpired extends UnreadCheckpoint {
  constructor() { super("away"); this.message = openingExpired; }
}

// Bound the whole opening, including time spent behind a different restore.
// Abandon only this caller, never the shared download or the session pointer.
export async function waitForCheckpoint(open: (stop?: AbortSignal) => Promise<void>, signal?: AbortSignal) {
  if (!signal) return open();
  signal.throwIfAborted();
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(new CheckpointWaitExpired()), 600_000);
  const stop = AbortSignal.any([signal, deadline.signal]);
  let reject!: (reason: unknown) => void;
  const cancelled = new Promise<never>((_, fail) => { reject = fail; });
  const abort = () => reject(stop.reason);
  stop.addEventListener("abort", abort, { once: true });
  try {
    for (;;) {
      try { return await Promise.race([cancelled, open(stop)]); }
      catch (error) {
        stop.throwIfAborted();
        if (!(error instanceof UnreadCheckpoint)) throw error;
        await Promise.race([cancelled, delay(error.kind === "away" ? 10_000 : 60_000, undefined, { signal: stop })]);
      }
    }
  } finally {
    clearTimeout(timer);
    stop.removeEventListener("abort", abort);
  }
}

export async function restoreSession(db: Db, companyId: string, session: string, signal?: AbortSignal) {
  const runs = await bounded(db, async tx => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${"runner-checkpoints:" + session}, 0))`);
    return movedRuns(tx, sql`r.company_id=${companyId}::uuid and r.native_session_id=${session}::uuid`);
  });
  for (const run of runs) await restoreMovedRun(db, run, signal);
}

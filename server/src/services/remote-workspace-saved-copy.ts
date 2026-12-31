import { setTimeout as delay } from "node:timers/promises";
import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { getStorageService } from "../storage/index.js";
import type { StorageService } from "../storage/types.js";
import { MISSING_SAVES, readMissingSaves } from "./remote-workspace-missing-save.fork.js";
import { SavedCopyLimit, withSavedCopySlot } from "./remote-workspace-saved-copy-limit.js";
import { committedWorkspaceSnapshot, storedWorkspaceSnapshotReadable } from "./remote-workspace-snapshot-storage.js";

const INTERACTIVE_WAIT_MS = 10_000;

/** One acquisition shares its store budget. Stops have their own deadline,
 * starting only when a lost save first makes the start ask for one. */
export function startSaveDeadline() {
  let remaining = INTERACTIVE_WAIT_MS;
  let stopBy: number | undefined;
  const check = async <T>(ask: (signal: AbortSignal) => Promise<T>) => {
    const start = performance.now();
    const signal = remaining < 1 ? AbortSignal.abort() : AbortSignal.timeout(Math.floor(remaining));
    try { return await ask(signal); }
    finally { remaining = signal.aborted ? 0 : remaining - (performance.now() - start); }
  };
  return { check, stopDeadline: () => stopBy ??= performance.now() + 60_000 };
}

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type ReadDb = Pick<Db, "select"> | Pick<Transaction, "select">;
type SnapshotRow = typeof executionWorkspaceSnapshots.$inferSelect;
export interface SavedCopyRef { companyId: string; workspaceId: string; snapshotId: string;
  /** The box has this save's files, and the workspace has gone on without it. A later save can have superseded it before that. */
  onlyHere?: true;
  /** `onlyHere`, and the workspace isn't in this box now. */
  leftBehind?: true }

/**
 * Whether a workspace's save can still be read back.
 * - `there`: the box may be given up.
 * - `gone`: it can't be read any more. Keep the box; a later run elsewhere may not have these files.
 * - `unknown`: the store can't answer now. Keep what is left and ask again later.
 */
export type SavedCopyState = "there" | "gone" | "unknown";
interface SavedCopyAnswer { state: SavedCopyState; row: SnapshotRow | null; limited?: boolean }

/** Bound changes of the set under us, not the number of workspaces sharing a box. */
const MAX_QUESTION_ROUNDS = 4;

const insideTransaction = (db: object) => typeof (db as { rollback?: unknown }).rollback === "function";

interface CheckOptions { storage?: StorageService; signal?: AbortSignal; closing?: boolean; starting?: "first" | "retry" }

async function readSave(db: Db, ref: SavedCopyRef, options: CheckOptions): Promise<SavedCopyAnswer> {
  try {
    options.signal?.throwIfAborted();
    const row = await committedWorkspaceSnapshot(db, ref);
    if (row && await storedWorkspaceSnapshotReadable(db, options.storage ?? getStorageService(), row, options.signal, options.starting === "first")) {
      return { state: "there", row };
    }
    logger.info(ref, "a workspace's save can't be read back; what is left of it is kept");
    return { state: "gone", row };
  } catch (error) {
    if (error instanceof SavedCopyLimit) return { state: "unknown", row: null, limited: true };
    if (!options.closing) options.signal?.throwIfAborted();
    if (!options.starting) logger.warn(ref, "a workspace's save could not be checked; what is left of it is kept for now");
    return { state: "unknown", row: null };
  }
}

async function askStore(db: Db, ref: SavedCopyRef, options: CheckOptions = {}): Promise<SavedCopyAnswer> {
  if (insideTransaction(db)) throw new Error("remote_workspace_saved_copy_inside_transaction");
  try {
    return await withSavedCopySlot(ref.companyId, options.closing ? "close" : "background", () => readSave(db, ref, options));
  } catch (error) {
    if (error instanceof SavedCopyLimit) return { state: "unknown", row: null, limited: true };
    throw error;
  }
}

/** Asks the store, so never inside a database transaction. See `savedCopyTransaction` for a decision made in one. */
export async function savedWorkspaceCopy(db: Db, ref: SavedCopyRef, options: CheckOptions = {}) {
  return (await askStore(db, ref, options.closing ? { ...options, signal: AbortSignal.timeout(INTERACTIVE_WAIT_MS) } : options)).state;
}

const sameObject = (left: SnapshotRow | null, right: SnapshotRow | null) => left !== null && right !== null && left.id === right.id
  && left.objectKey === right.objectKey && left.sha256 === right.sha256 && left.byteSize === right.byteSize
  && left.manifestDigest === right.manifestDigest;

class SavedCopyQuestion extends Error {
  constructor(readonly refs: SavedCopyRef[]) { super("remote_workspace_saved_copy_question"); }
}

/** The answers one transaction has. A question it can't answer yet ends that attempt. */
class SavedCopyAnswers {
  readonly #answers = new Map<string, SavedCopyAnswer>();
  #rounds = 0;
  #limited = false;
  static #key = (ref: SavedCopyRef) => `${ref.companyId}/${ref.workspaceId}/${ref.snapshotId}`;
  async state(tx: ReadDb, ref: SavedCopyRef): Promise<SavedCopyState> {
    const answer = this.#answers.get(SavedCopyAnswers.#key(ref));
    if (!answer) return "unknown";
    if (answer.state !== "there") return answer.state;
    return sameObject(answer.row, await committedWorkspaceSnapshot(tx, ref)) ? "there" : "unknown";
  }
  async behindBox(tx: ReadDb, refs: SavedCopyRef[]) {
    if (!this.#limited && this.#rounds < MAX_QUESTION_ROUNDS) {
      const missing = refs.filter(ref => !this.#answers.has(SavedCopyAnswers.#key(ref)));
      if (missing.length) throw new SavedCopyQuestion(missing);
    }
    return worst(refs, ref => this.state(tx, ref));
  }
  async ask(db: Db, refs: SavedCopyRef[]) {
    this.#rounds++;
    for (const ref of refs) {
      const answer = await askStore(db, ref);
      this.#answers.set(SavedCopyAnswers.#key(ref), answer);
      if (answer.limited) { this.#limited = true; break; }
    }
  }
}

/**
 * A kept sandbox is judged under lock. Roll back to ask the store, then recheck
 * ownership, the set of workspaces and the identity of each save under the lock.
 */
export async function savedCopyTransaction<T>(db: Db, work: (tx: Transaction, savedCopies: SavedCopyAnswers | null) => Promise<T>): Promise<T> {
  if (insideTransaction(db)) return db.transaction(tx => work(tx, null));
  const savedCopies = new SavedCopyAnswers();
  for (;;) {
    try { return await db.transaction(tx => work(tx, savedCopies)); }
    catch (error) {
      if (!(error instanceof SavedCopyQuestion)) throw error;
      await savedCopies.ask(db, error.refs);
    }
  }
}

type BoxLease = Pick<typeof environmentLeases.$inferSelect, "id" | "companyId" | "provider" | "providerLeaseId">;

// A provider may hand back a prior lease's metadata. Only count a restore on the lease that recorded it.
type RestoreAttempt = { workspaceId: string; snapshotId: string; epoch: number };
const restoreAttempt = sql<RestoreAttempt | null>`case when ${environmentLeases.metadata}#>>'{remoteWorkspaceRestore,leaseId}' = ${environmentLeases.id}::text
  then ${environmentLeases.metadata}->'remoteWorkspaceRestore' end`;
const preparedId = sql<string | null>`coalesce((${restoreAttempt})->>'workspaceId', ${environmentLeases.metadata}->>'remoteWorkspaceId')`;

/**
 * The last save that a restore may have put in this box or that came out of it.
 * `continued`: the current save descends from it, so none of its files are only here.
 */
async function saveInBox(db: ReadDb, lease: BoxLease, workspaceId: string, current: string | null, attempt?: RestoreAttempt) {
  const { companyId } = lease, save = executionWorkspaceSnapshots, work = workspaceOperations;
  const epoch = sql<number>`(${work.metadata}->>'epoch')::int`;
  const [recorded] = await db.select({ id: save.id, epoch }).from(work).innerJoin(save, and(eq(save.companyId, work.companyId),
    eq(save.executionWorkspaceId, work.executionWorkspaceId), sql`${save.id}::text = ${work.metadata}->>'snapshotId'`))
    .where(and(eq(work.companyId, companyId), eq(work.executionWorkspaceId, workspaceId), eq(work.status, "succeeded"),
      inArray(work.phase, ["remote_workspace_snapshot", "remote_workspace_restore"]),
      sql`${work.metadata}->'exportCleanup'->>'providerLeaseId' = ${lease.providerLeaseId}`))
    .orderBy(desc(epoch), desc(save.generation)).limit(1);
  // A restore may have published its files without a reply. A later save from this box supersedes it.
  const held = attempt && (!recorded || attempt.epoch > recorded.epoch) ? { id: attempt.snapshotId } : recorded;
  if (!held) return null;
  const rows = await db.select({ id: save.id, parent: save.parentSnapshotId }).from(save)
    .where(and(eq(save.companyId, companyId), eq(save.executionWorkspaceId, workspaceId)));
  const parents = new Map(rows.map(row => [row.id, row.parent]));
  let id = current;
  while (id && id !== held.id) id = parents.get(id) ?? null;
  return { id: held.id, continued: id !== null };
}

/** Include every workspace prepared here, not only those still pointing here. */
async function savesBehindBox(db: ReadDb, lease: BoxLease): Promise<SavedCopyRef[] | null> {
  if (!lease.provider || !lease.providerLeaseId) return [];
  const holders = await db.select({
    workspaceId: environmentLeases.executionWorkspaceId, acquiredAt: environmentLeases.acquiredAt,
    preparedId, restore: restoreAttempt }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId))).orderBy(desc(environmentLeases.acquiredAt));
  const attempts = new Map<string, RestoreAttempt>();
  for (const { restore } of holders) {
    if (restore && restore.epoch > (attempts.get(restore.workspaceId)?.epoch ?? 0)) attempts.set(restore.workspaceId, restore);
  }
  // Since when each workspace was prepared here, including a restore that never finished.
  const prepared = new Map(holders.flatMap(row => row.preparedId ? [[row.preparedId, row.acquiredAt.getTime()] as const] : []));
  const ids = [...new Set(holders.flatMap(row => [row.workspaceId, row.preparedId]).filter((id): id is string => Boolean(id)))];
  if (!ids.length) return [];
  const workspaces = await db.select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, lease.companyId), inArray(executionWorkspaces.id, ids)));
  const saves: SavedCopyRef[] = [];
  for (const workspace of workspaces) {
    let authority: ReturnType<typeof readRemoteWorkspaceAuthority>;
    try { authority = readRemoteWorkspaceAuthority(workspace.metadata); } catch { return null; }
    const since = prepared.get(workspace.id), current = authority?.snapshotId ?? null, elsewhere = authority?.location?.providerLeaseId !== lease.providerLeaseId;
    const scope = { companyId: lease.companyId, workspaceId: workspace.id };
    if (current && (since !== undefined || !elsewhere)) saves.push({ ...scope, snapshotId: current });
    // Only a workspace that has gone on without a save can have files here that its current save doesn't go back to.
    const missing = readMissingSaves(workspace.metadata);
    if (since === undefined || !missing.length) continue;
    const held = await saveInBox(db, lease, workspace.id, current, attempts.get(workspace.id));
    // Without a record of a save here, the age decides.
    const onlyHere = held ? held.continued ? [] : [held.id]
      : missing.filter(save => since <= Date.parse(save.savedAt ?? save.foundAt)).map(save => save.snapshotId);
    for (const snapshotId of onlyHere) saves.push({ ...scope, snapshotId, onlyHere: true, ...(elsewhere ? { leftBehind: true } : {}) });
  }
  return saves;
}

/** Whether the box has files of a save that its workspace went on without, elsewhere. They may be the only copy, so no start takes the
 * box again or restores another save there. The records of the saves decide, not the hold: that can say `unknown`, or not be there yet. */
export async function boxLeftBehind(db: Db, lease: BoxLease): Promise<boolean> {
  return (await savesBehindBox(db, lease))?.some(save => save.leftBehind) ?? false;
}

/** Which of these leases are for such a box. */
export async function leasesLeftBehind(db: Db, leases: ReadonlyArray<BoxLease & { status: string }>): Promise<ReadonlySet<string>> {
  const idle = leases.filter(lease => lease.status !== "active").map(lease => lease.id), left = new Set<string>();
  if (!idle.length) return left;
  // Few workspaces ever missed a save, so an ordinary start pays for this one question only.
  const asked = await db.select({ id: environmentLeases.id, companyId: environmentLeases.companyId, provider: environmentLeases.provider,
    providerLeaseId: environmentLeases.providerLeaseId }).from(environmentLeases).innerJoin(executionWorkspaces, and(
    eq(executionWorkspaces.companyId, environmentLeases.companyId),
    sql`${executionWorkspaces.id} = coalesce((${preparedId})::uuid, ${environmentLeases.executionWorkspaceId})`))
    .where(and(inArray(environmentLeases.id, idle), sql`${executionWorkspaces.metadata} ? ${MISSING_SAVES}`));
  for (const lease of asked) if (await boxLeftBehind(db, lease)) left.add(lease.id);
  return left;
}

/** Without worker discovery the store must wait. A lease with no workspace needs no check. */
export async function boxHasWorkspaceSave(db: Db, lease: BoxLease): Promise<boolean> {
  return (await savesBehindBox(db, lease))?.length !== 0;
}

/** A lost save outranks one that can't be checked. One save is asked for at a time. */
async function worst(saves: SavedCopyRef[], ask: (ref: SavedCopyRef) => Promise<SavedCopyState>): Promise<SavedCopyState> {
  let answer: SavedCopyState = "there";
  for (const ref of saves) {
    const state = await ask(ref);
    if (state === "gone") return state;
    if (state === "unknown") answer = state;
  }
  return answer;
}

/** One slot covers the allocation. A wait can span a new save, so look up the
 * workspaces again inside the slot rather than declaring a superseded save lost. */
export async function savedCopyBehindBox(db: Db, lease: BoxLease, mode: "background" | "close" | AbortSignal = "background"): Promise<SavedCopyState> {
  const closing = mode === "close";
  const signal = typeof mode !== "string" ? mode : closing ? AbortSignal.timeout(INTERACTIVE_WAIT_MS) : undefined;
  const initial = await savesBehindBox(db, lease);
  if (!initial) return "unknown";
  if (!initial.length) return "there";
  if (insideTransaction(db)) throw new Error("remote_workspace_saved_copy_inside_transaction");
  try {
    return await withSavedCopySlot(lease.companyId, mode, async waited => {
      const saves = waited ? await savesBehindBox(db, lease) : initial;
      if (!saves) return "unknown";
      let limited = false;
      return worst(saves, async ref => {
        if (limited || signal?.aborted) return "unknown";
        const starting = typeof mode !== "string";
        let answer = await readSave(db, ref, { closing, signal, starting: starting ? "first" : undefined });
        if (starting) {
          for (const ms of [500, 1_000, 2_000]) {
            if (answer.state !== "unknown" || answer.limited) break;
            await delay(ms, undefined, { signal });
            answer = await readSave(db, ref, { signal, starting: "retry" });
          }
          if (answer.state === "unknown" && !answer.limited) logger.warn(ref, "a workspace's save could not be checked before replacement");
        }
        limited = Boolean(answer.limited);
        return answer.state;
      });
    });
  } catch (error) {
    if (error instanceof SavedCopyLimit || signal?.aborted) return "unknown";
    throw error;
  }
}

/** `savedCopyBehindBox` for a decision made inside `savedCopyTransaction`. */
export async function savedCopyBehindBoxInTransaction(tx: ReadDb, lease: BoxLease, savedCopies: SavedCopyAnswers | null): Promise<SavedCopyState> {
  const saves = await savesBehindBox(tx, lease);
  if (!saves || !savedCopies) return "unknown";
  return savedCopies.behindBox(tx, saves);
}

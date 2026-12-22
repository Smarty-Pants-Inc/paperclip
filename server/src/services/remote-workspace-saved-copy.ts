import { and, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, type executionWorkspaceSnapshots, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { storageErrorCode } from "../storage/failure-diagnostics.js";
import { getStorageService } from "../storage/index.js";
import type { StorageService } from "../storage/types.js";
import { committedSnapshotWithBase, storedWorkspaceSnapshotReadable } from "./remote-workspace-snapshot-storage.js";

export { SAVED_COPY_UNAVAILABLE } from "./remote-workspace-saved-copy-hold.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type ReadDb = Pick<Db, "select"> | Pick<Transaction, "select">;
type SnapshotRow = typeof executionWorkspaceSnapshots.$inferSelect;
export interface SavedCopyRef { companyId: string; workspaceId: string; snapshotId: string }

/**
 * Whether a workspace's save can still be read back, with the base it needs, if any.
 * - `there`: the box may be given up.
 * - `gone`: it can't be read any more. Keep what is left, so that the next run saves everything again.
 * - `unknown`: the store can't answer now. Keep what is left and ask again later.
 */
export type SavedCopyState = "there" | "gone" | "unknown";
interface SavedCopyAnswer { state: SavedCopyState; rows: SnapshotRow[] }

/** One answer per save. A transaction that needs more than this many is not converging. */
const SAVED_COPY_MAX_QUESTIONS = 4;

const insideTransaction = (db: object) => typeof (db as { rollback?: unknown }).rollback === "function";

/** This server asks the store about this many saves at once. The others wait, however many tasks end together. A start
 * has its own short limit and never waits here. */
const SAVED_COPY_MAX_AT_ONCE = 4;
let asking = 0;
const waiting: Array<() => void> = [];
async function oneOfFew<T>(work: () => Promise<T>): Promise<T> {
  if (asking >= SAVED_COPY_MAX_AT_ONCE) await new Promise<void>(resolve => { waiting.push(resolve); });
  else asking++;
  try { return await work(); }
  finally { const next = waiting.shift(); if (next) next(); else asking--; }
}

async function askStore(db: Db, storage: StorageService, ref: SavedCopyRef, options: { signal?: AbortSignal; waitMs?: number } = {}): Promise<SavedCopyAnswer> {
  if (insideTransaction(db)) throw new Error("remote_workspace_saved_copy_inside_transaction");
  const rows = await committedSnapshotWithBase(db, ref) ?? [];
  // One wait for the save and its base together.
  const limits = [...(options.signal ? [options.signal] : []), ...(options.waitMs === undefined ? [] : [AbortSignal.timeout(options.waitMs)])];
  try {
    let unreadable = rows.length ? null : ref.snapshotId;
    for (const row of rows) {
      const readable = () => storedWorkspaceSnapshotReadable(db, storage, row, limits);
      if (!unreadable && !await (options.waitMs === undefined ? oneOfFew(readable) : readable())) unreadable = row.id;
    }
    if (!unreadable) return { state: "there", rows };
    // Whoever keeps something for this reports it once, with the hold. This line repeats with each question.
    logger.info({ ...ref, unreadableSnapshotId: unreadable }, "a workspace's save can't be read back; what is left of it is kept");
    return { state: "gone", rows };
  } catch (error) {
    options.signal?.throwIfAborted();
    logger.warn({ errorCode: storageErrorCode(error), ...ref }, "a workspace's save could not be checked; what is left of it is kept for now");
    return { state: "unknown", rows };
  }
}

/** Asks the store, so never inside a database transaction. See `savedCopyTransaction` for a decision made in one. */
export async function savedWorkspaceCopy(db: Db, ref: SavedCopyRef, options: { storage?: StorageService; signal?: AbortSignal } = {}) {
  return (await askStore(db, options.storage ?? getStorageService(), ref, options)).state;
}

const sameObject = (left: SnapshotRow, right: SnapshotRow | undefined) => right !== undefined && left.id === right.id
  && left.objectKey === right.objectKey && left.sha256 === right.sha256 && left.byteSize === right.byteSize
  && left.manifestDigest === right.manifestDigest && left.baseSnapshotId === right.baseSnapshotId;

class SavedCopyQuestion extends Error {
  constructor(readonly ref: SavedCopyRef) { super("remote_workspace_saved_copy_question"); }
}

/** A start gives nothing up, so a store that doesn't answer must not hold a person's run for long. */
const START_WAIT_MS = 5_000;

/** The answers one transaction has. A question it can't answer yet ends that attempt. */
export class SavedCopyAnswers {
  readonly #answers = new Map<string, SavedCopyAnswer>();
  /** At a start, a store that can't tell is no objection: the run goes on, as it did before anyone asked. */
  constructor(readonly atStart = false) {}
  static #key = (ref: SavedCopyRef) => `${ref.companyId}/${ref.workspaceId}/${ref.snapshotId}`;
  async state(tx: ReadDb, ref: SavedCopyRef): Promise<SavedCopyState> {
    const answer = this.#answers.get(SavedCopyAnswers.#key(ref));
    if (!answer) throw new SavedCopyQuestion(ref);
    if (answer.state === "unknown" && this.atStart) return "there";
    if (answer.state !== "there") return answer.state;
    const rows = await committedSnapshotWithBase(tx, ref);
    return rows?.length === answer.rows.length && answer.rows.every((row, index) => sameObject(row, rows[index])) ? "there" : "unknown";
  }
  async ask(db: Db, storage: StorageService, ref: SavedCopyRef) {
    const key = SavedCopyAnswers.#key(ref);
    if (this.#answers.has(key) || this.#answers.size >= SAVED_COPY_MAX_QUESTIONS) throw new Error("remote_workspace_saved_copy_unsettled");
    this.#answers.set(key, await askStore(db, storage, ref, this.atStart ? { waitMs: START_WAIT_MS } : {}));
  }
}

/**
 * A transaction that may give up a box or its unsaved files. Only the decision, made under its locks, knows whether
 * it needs a save, and the store must not be asked while they are held. So the first attempt that asks is rolled back,
 * the store is asked outside, and the work runs again with the answer. Inside, only the rows are compared.
 *
 * Work that already runs in a caller's transaction can't be rolled back from here, so it gets no answers (null). Work
 * that destroys something must then refuse. Handing a workspace on, or setting files aside, destroys nothing: the
 * sandbox stays, and is checked before it is destroyed.
 */
export async function savedCopyTransaction<T>(db: Db, work: (tx: Transaction, savedCopies: SavedCopyAnswers | null) => Promise<T>,
  options: { storage?: StorageService; atStart?: boolean } = {}): Promise<T> {
  if (insideTransaction(db)) return db.transaction(tx => work(tx, null));
  const savedCopies = new SavedCopyAnswers(options.atStart);
  for (;;) {
    try { return await db.transaction(tx => work(tx, savedCopies)); }
    catch (error) {
      if (!(error instanceof SavedCopyQuestion)) throw error;
      await savedCopies.ask(db, options.storage ?? getStorageService(), error.ref);
    }
  }
}

type BoxLease = Pick<typeof environmentLeases.$inferSelect, "id" | "companyId" | "provider" | "providerLeaseId">;

/** The saves that would be the only copy of a workspace once this box is gone. */
async function savesBehindBox(db: ReadDb, lease: BoxLease): Promise<SavedCopyRef[] | null> {
  if (!lease.provider || !lease.providerLeaseId) return [];
  const holders = await db.select({ workspaceId: environmentLeases.executionWorkspaceId,
    preparedId: sql<string | null>`${environmentLeases.metadata}->>'remoteWorkspaceId'` }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId)));
  const prepared = new Set(holders.map(row => row.preparedId));
  const ids = [...new Set(holders.flatMap(row => [row.workspaceId, row.preparedId]).filter((id): id is string => Boolean(id)))];
  if (!ids.length) return [];
  const workspaces = await db.select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, lease.companyId), inArray(executionWorkspaces.id, ids)));
  const saves: SavedCopyRef[] = [];
  for (const workspace of workspaces) {
    let authority: ReturnType<typeof readRemoteWorkspaceAuthority>;
    try { authority = readRemoteWorkspaceAuthority(workspace.metadata); } catch { return null; }
    if (!authority?.snapshotId) continue;
    // A workspace that lives in another box now was restored there, so this box is not its last copy. One that lives
    // nowhere now may still have its files here, but only if this box ever received them.
    if (authority.location ? authority.location.providerLeaseId !== lease.providerLeaseId : !prepared.has(workspace.id)) continue;
    saves.push({ companyId: lease.companyId, workspaceId: workspace.id, snapshotId: authority.snapshotId });
  }
  return saves;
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

/** The shared test for a box that is about to be destroyed: every workspace it still holds can be read back without it. */
export async function savedCopyBehindBox(db: Db, lease: BoxLease, storage?: StorageService): Promise<SavedCopyState> {
  const saves = await savesBehindBox(db, lease);
  if (!saves) return "unknown";
  return worst(saves, ref => savedWorkspaceCopy(db, ref, { storage }));
}

/** `savedCopyBehindBox` for a decision made inside `savedCopyTransaction`. */
export async function savedCopyBehindBoxInTransaction(tx: ReadDb, lease: BoxLease, savedCopies: SavedCopyAnswers | null): Promise<SavedCopyState> {
  const saves = await savesBehindBox(tx, lease);
  if (!saves || !savedCopies) return "unknown";
  return worst(saves, ref => savedCopies.state(tx, ref));
}

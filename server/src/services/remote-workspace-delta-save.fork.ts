// Fork: a save can leave out what the folder's last whole save has. This file decides when: the server's setting, the base, its limits and
// the question whether the store still has it. `beside` writes such a delta next to an ordinary whole save, only to be compared with it.
import { setTimeout as pause } from "node:timers/promises";
import { and, count, desc, eq, inArray, isNull, sql } from "drizzle-orm";
import { executionWorkspaceSnapshots as snapshots, type Db } from "@paperclipai/db";
import type { RemoteWorkspaceSource } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { loadRemoteWorkspaceSnapshotRetention, loadWorkspaceDeltaSaves, type WorkspaceDeltaSaveConfig } from "../storage/config.js";
import type { StorageService } from "../storage/types.js";
import { DELTA_WORKSPACE_ARCHIVE_FORMAT, REMOTE_WORKSPACE_CAPTURE_TRANSFER_MISMATCH, untilAborted } from "./remote-workspace-archive-io.js";
import { DELTA_OVER_BYTES } from "./remote-workspace-transport.js";
import { compareLater } from "./remote-workspace-delta-compare.fork.js";
import { recordOutcome } from "./remote-workspace-delta-record.fork.js";
import { recordLostBase } from "./remote-workspace-lost-base.fork.js";
import { BASE_INVALID, baseReference, besideReference, DELTA_INVALID, getWorkspaceSnapshot, isStoredWhole, uploadBesideDelta, type BesideDelta, type WorkspaceSnapshotRef } from "./remote-workspace-snapshot-storage.js";

type Row = typeof snapshots.$inferSelect;
type Folder = { companyId: string; workspaceId: string };
/** What a save's list adds up to. A delta's own size says nothing about the folder. */
export type FolderSize = { bytes: number; files: number };
export type DeltaRule = WorkspaceDeltaSaveConfig & { mode: "beside" | "on"; /** Only the folder's size is recorded: every save stays whole. */ sizesOnly: boolean };

/** The last two parts of a repository's address, whatever its host and form. */
const repositoryName = (repoUrl: string) => repoUrl.toLowerCase().replace(/[?#].*$/u, "").replace(/\/+$/u, "").replace(/\.git$/u, "").split(/[/:]/u).slice(-2).join("/");
/** This server deletes saves of the company itself, and it can't end a delta yet. */
const cleansItself = (companyId: string) => { const { mode, excludedCompanyIds } = loadRemoteWorkspaceSnapshotRetention(); return mode === "on" && !excludedCompanyIds.includes(companyId); };

/** The server's setting for one folder. It holds only if the company is listed and every repository of the folder is. */
export function deltaRule(companyId: string, sources: Array<RemoteWorkspaceSource | { repositories?: Array<{ repoUrl: string }> }>): DeltaRule | null {
  const config = loadWorkspaceDeltaSaves(), { mode, companyIds, repositories } = config;
  if (mode === "off" || !companyIds.includes(companyId)) return null;
  const names = sources.flatMap(source => ["repoUrl" in source ? source.repoUrl : [], (source.repositories ?? []).map(({ repoUrl }) => repoUrl)].flat()).map(repositoryName);
  if (!repositories.includes("*") && (!names.length || !names.every(name => repositories.includes(name)))) return null;
  return { ...config, mode, sizesOnly: cleansItself(companyId) };
}

/** Said once at the start of a server, for each listed company whose saves it deletes itself. */
export function reportDeltaSaveSetting() {
  const { mode, companyIds } = loadWorkspaceDeltaSaves(), cleaned = companyIds.filter(cleansItself);
  if (mode !== "off" && cleaned.length) logger.warn({ mode, companyIds: cleaned },
    "PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_DELTA is set, but this server also deletes old saves of these companies and can't end a delta yet, so their saves stay whole");
}

const own = (folder: Folder) => and(eq(snapshots.companyId, folder.companyId), eq(snapshots.executionWorkspaceId, folder.workspaceId));
const read = async (db: Pick<Db, "select">, folder: Folder, id: string): Promise<Row | undefined> => (await db.select().from(snapshots).where(and(own(folder), eq(snapshots.id, id))))[0];
/** The base that the folder's current save stands on, or could be. In `beside`, deltas go on from the base of the one before, as they would if they counted. */
const baseOf = (rule: DeltaRule, current: Row) => rule.mode === "on" ? current.baseSnapshotId ?? current.id
  : current.baseSnapshotId ? null : (current.metadata?.beside as BesideDelta | undefined)?.base.snapshotId ?? current.id;

/** On a save's row: what the store called its object when it was written (the ETag). It changes with every writing, and to ask for it costs no further request. */
export const STORE_MARK = "storeMark";
/**
 * Asks the store for a save: a base, or the delta that the folder stands on. One that is gone, not as long as its row says or damaged is asked for a second time a little
 * later. Then it goes on record and into the log. The caller saves whole. A good one that the store calls by another name than when it was written is read once, and its row gets the new name.
 */
export async function hasSave(input: Folder & { db: Db; storage: StorageService; runId: string; epoch: number }, save: WorkspaceSnapshotRef, beside = false, signal?: AbortSignal): Promise<boolean> {
  // A trial goes by the length alone: its comparison reads all of the base, and the turn waits for it here.
  const mark = beside ? undefined : (await read(input.db, input, save.id))?.metadata?.[STORE_MARK] as string | undefined;
  for (const wait of [0, 3_000]) {
    if (wait) await pause(wait, undefined, { signal });
    const found = await isStoredWhole(input.storage, save, mark, signal);
    if (typeof found === "object") await input.db.update(snapshots).set({ metadata: sql`${snapshots.metadata} || ${JSON.stringify({ [STORE_MARK]: found.mark })}::jsonb` }).where(and(own(input), eq(snapshots.id, save.id)));
    if (found) return true;
  }
  const { db, storage: _, ...found } = input;
  if (!beside) await recordLostBase(db, { ...found, base: save });
  logger.error({ ...found, snapshotId: save.id, objectKey: save.objectKey, beside }, save.format === DELTA_WORKSPACE_ARCHIVE_FORMAT
    ? "The store no longer has the delta that a workspace stands on, or has it damaged. This save is whole"
    : "The store no longer has the whole save that a workspace's deltas need, or has it damaged. This save is whole");
  return false;
}

/** How long the start of a save can wait for the store's word about the base. */
const BASE_ANSWER_MS = 15_000;
/** `named`: the base that this save could stand on, whether the store has it or not. `lost`: a save that counts finds it gone, or the delta that the folder stands on. `without`: why a trial can't go on. */
export type OfferedBase = { named: WorkspaceSnapshotRef | null; base: WorkspaceSnapshotRef | null; lost: boolean; without?: "base_gone" | "base_unanswered" };
/** Before the reservation, so that no lock waits for the store: the base, if the store has it now, and with `on` also the folder's last save. Without an answer the save is simply whole. */
export async function findDeltaBase(input: Parameters<typeof hasSave>[0], rule: DeltaRule, currentId: string, trial: Trial | null): Promise<OfferedBase> {
  const current = await read(input.db, input, currentId), id = current && baseOf(rule, current);
  const named = id ? baseReference(await read(input.db, input, id)) : null, began = performance.now();
  if (!named) return { named, base: null, lost: false };
  const signal = AbortSignal.timeout(Math.max(0, Math.floor(trial ? trial.leftMs : BASE_ANSWER_MS)));
  // A run that changed nothing would go on from a delta that is damaged, however good its base is. What the sandbox has is still whole.
  const both = async () => {
    const last = trial || currentId === named.id ? null : await getWorkspaceSnapshot(input.db, { ...input, snapshotId: currentId });
    const found = await Promise.all([named, ...(last ? [last] : [])].map(save => hasSave(input, save, trial !== null, signal)));
    return found.every(Boolean);
  };
  try {
    return await untilAborted(both(), signal) ? { named, base: named, lost: false } : { named, base: null, lost: trial === null, without: "base_gone" };
  } catch (error) {
    logger.warn({ err: error, companyId: input.companyId, workspaceId: input.workspaceId, runId: input.runId }, "The store didn't say whether it has the whole save that a delta needs. This save is whole");
    return { named, base: null, lost: false, without: "base_unanswered" };
  } finally { if (trial) trial.leftMs -= performance.now() - began; }
}

/**
 * In the transaction that reserves the save, under the workspace's lock: whether this save may leave files to the base. `on` takes only the
 * folder's newest whole save. A base that a cleanup holds just now is passed over rather than waited for.
 */
export async function chooseDeltaBase(tx: Pick<Db, "select">, folder: Folder, rule: DeltaRule, currentId: string, base: WorkspaceSnapshotRef): Promise<boolean> {
  const whole = and(own(folder), isNull(snapshots.baseSnapshotId), inArray(snapshots.status, ["committed", "superseded"]));
  const [newest] = rule.mode === "on" ? await tx.select({ id: snapshots.id }).from(snapshots).where(whole).orderBy(desc(snapshots.generation)).limit(1) : [base];
  const current = await read(tx, folder, currentId);
  if (newest?.id !== base.id || !current || baseOf(rule, current) !== base.id) return false;
  const [held] = await tx.select().from(snapshots).where(and(whole, eq(snapshots.id, base.id))).for("share", { skipLocked: true });
  // Almost nothing can be left to the save of an empty or tiny folder, such as the one a task begins with.
  if (!(((held?.metadata?.folder as FolderSize | undefined)?.bytes ?? 0) > DELTA_OVER_BYTES) || held!.metadata!.retirementActivityId || Date.now() - held!.createdAt.getTime() >= rule.maxAgeMs) return false;
  const last = rule.mode === "on" ? current.baseSnapshotId ? current.byteSize : 0 : besideReference(current)?.byteSize ?? 0;
  if (last! * 4 >= base.byteSize) return false;
  const [named] = await tx.select({ deltas: count() }).from(snapshots).where(and(own(folder),
    rule.mode === "on" ? eq(snapshots.baseSnapshotId, base.id) : sql`${snapshots.metadata}->'beside'->'base'->>'snapshotId' = ${base.id}`));
  return named!.deltas < rule.maxSaves;
}

/** Whether a folder has lost more than half of its bytes or files since the save before. */
export const hasShrunk = (now: FolderSize, before: unknown) => {
  const { bytes, files } = (before ?? {}) as Partial<FolderSize>;
  return typeof bytes === "number" && typeof files === "number" && (now.bytes * 2 < bytes || now.files * 2 < files);
};

/** The save before such a loss stays without an end date, with the base that it needs. This server's own cleanup reads the mark. */
export async function keepBeforeShrink(tx: Pick<Db, "update">, before: Row) {
  await tx.update(snapshots).set({ deleteAfter: null, metadata: sql`coalesce(${snapshots.metadata}, '{}'::jsonb) || '{"keptBeforeShrink": true}'::jsonb` })
    .where(and(own({ companyId: before.companyId, workspaceId: before.executionWorkspaceId }), inArray(snapshots.id, [before.id, ...(before.baseSnapshotId ? [before.baseSnapshotId] : [])])));
}

/** How long the end of a turn can wait for a trial in all: the question about the base, the box's work on the delta, and its way to the store. */
export const TRIAL_LIMIT_MS = 10_000;
export type Trial = { leftMs: number };
/**
 * What became of a trial that left no delta beside its save: `different` if the two didn't fit together, `given_up` if it couldn't be done. It stands on the
 * whole save's row, in `metadata.besideResult`, from the moment the save counts. Until the trial is over it says that the server has ended: then nobody else can say so.
 */
export type TrialResult = { result: "different" | "given_up"; reason: string; base: { snapshotId: string }; heldMs: number;
  /** Where the delta can lie, if the store had begun to take it. */
  objectKey?: string };
export const trialResult = (trial: Trial, base: WorkspaceSnapshotRef, reason: string, result: TrialResult["result"] = "given_up"): TrialResult =>
  ({ result, reason, base: { snapshotId: base.id }, heldMs: Math.round(TRIAL_LIMIT_MS - trial.leftMs) });
export const TRIAL_OPEN = "server_ended";
const stillOpen = sql`${snapshots.metadata}->'besideResult'->>'reason' = ${TRIAL_OPEN}`;

/** What a failed trial shows. Only an answer of ours about the two parts is a difference. */
function trialFailure(error: unknown, late: boolean): [reason: string, result?: TrialResult["result"]] {
  const { message, cause } = (error ?? {}) as { message?: unknown; cause?: { status?: unknown } };
  if (message === BASE_INVALID) return cause?.status === 404 ? ["base_gone"] : ["base", "different"];
  if (message === DELTA_INVALID) return ["delta", "different"];
  if (message === REMOTE_WORKSPACE_CAPTURE_TRANSFER_MISMATCH) return ["transfer", "different"];
  return [late ? "too_slow" : "failed"];
}

/** Lays the delta beside its whole save, which is committed by now. Whatever goes wrong stands on that save's row and in the log, and costs the save nothing. */
export async function layDeltaBeside(input: Folder & { db: Db; storage: StorageService; saveId: string; base: WorkspaceSnapshotRef; parentId: string; trial: Trial;
  fetch: (signal: AbortSignal) => Promise<{ archivePath: string; manifestDigest: string; sha256: string; byteSize: number; cleanup: () => Promise<unknown> }> }): Promise<void> {
  const { db, storage, base, trial } = input, began = performance.now(), leftMs = trial.leftMs, signal = AbortSignal.timeout(Math.max(0, Math.floor(leftMs)));
  const left = () => trial.leftMs = leftMs - (performance.now() - began);
  let objectKey: string | undefined, publishing = false;
  const lay = async () => {
    const got = await input.fetch(signal);
    try {
      const [row, parent] = [await read(db, input, input.saveId), await read(db, input, input.parentId)];
      const laid = await uploadBesideDelta({ db, storage, row: row!, base, before: parent!.id === base.id ? null : besideReference(parent!),
        archivePath: got.archivePath, manifestDigest: got.manifestDigest, expectedArchive: { sha256: got.sha256, byteSize: got.byteSize }, signal, left, stillOpen,
        sending: key => { objectKey = key; }, publishing: () => { publishing = true; return Math.round(TRIAL_LIMIT_MS - left()); } });
      if (laid && loadWorkspaceDeltaSaves().compares) compareLater(db, { companyId: input.companyId, workspaceId: input.workspaceId, saveId: input.saveId,
        besideId: laid.id, bytes: row!.byteSize! + base.byteSize + laid.byteSize, folderBytes: (row!.metadata!.folder as FolderSize).bytes });
    } finally { await got.cleanup(); }
  };
  const laying = lay();
  // When its time is over the trial is given up, whatever still hangs. Only a result that is being written to the row at that moment stands.
  const settled = untilAborted(laying, signal).catch((error: unknown) => publishing ? laying : Promise.reject(error)).catch(async (error: unknown) => {
    left(); const result: TrialResult = { ...trialResult(trial, base, ...trialFailure(error, signal.aborted)), ...(objectKey ? { objectKey } : {}) };
    logger[result.result === "different" ? "error" : "warn"]({ err: error, companyId: input.companyId, workspaceId: input.workspaceId, snapshotId: input.saveId, ...result },
      "No delta was laid beside this workspace save. The save itself is whole and in place");
    await recordOutcome(db, input, result, sql`${snapshots.metadata} || ${JSON.stringify({ besideResult: result })}::jsonb`, stillOpen);
  });
  // That too needs the row. The turn goes on when the time is over, and the result follows.
  await untilAborted(settled, signal).catch(() => undefined);
}

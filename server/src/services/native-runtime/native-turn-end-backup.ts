import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { readFile, readdir, readlink } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, gte, sql } from "drizzle-orm";
import { activityLog, type Db } from "@paperclipai/db";
import { captureException } from "../../sentry.js";
import { logger } from "../../middleware/logger.js";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import type { StorageService } from "../../storage/types.js";
import { logActivityAfterCommit } from "../activity-log.js";
import { canonicalNativeJson } from "./canonical.js";
import type { StoredNativeHarnessBackup } from "./native-harness-backup-storage.js";
import type { NativeRunnerCheckpointFenceOwner } from "./native-runner-checkpoint.js";

/**
 * A warm session is saved when its turn ends, and again when its sandbox closes a few minutes later. The second save
 * usually holds nothing new. With PAPERCLIP_KEEP_TURN_END_BACKUP_SINCE set, the close first proves that nothing in the
 * session's folder changed, and then keeps the turn's save instead of storing it again. In any doubt it saves in full.
 *
 * The value is the time from which it is switched on, for example 2026-12-23T00:00:00Z. Before that time it is off. For
 * each company, one kept close in SAMPLE_INTERVAL is saved in full all the same and compared. A difference found after
 * that time ends the keeping for the company on every server at once. A later time switches it on again.
 */
export function keepTurnEndBackupSince(): Date | null {
  const value = process.env.PAPERCLIP_KEEP_TURN_END_BACKUP_SINCE?.trim();
  if (!value || !/^\d{4}-\d{2}-\d{2}T[\d:.]+Z$/.test(value)) return null;
  const since = new Date(value);
  return Number.isFinite(since.getTime()) && since.getTime() <= Date.now() ? since : null;
}

/** The turn's save, as the controller that made it remembers it. It is lost with the process: the close then saves in full. */
export interface TurnEndBackup {
  runId: string;
  owner: NativeRunnerCheckpointFenceOwner;
  stored: StoredNativeHarnessBackup;
  /** Checksum of the runner folder as it left the sandbox, without what a close changes (TURN_END_ONLY). */
  folderSha256: string;
}

/** The Runner's journal is compared field by field. It drops a child's lineage record once that child has ended. */
export const RUNNER_JOURNAL_EXCLUDE = "--exclude=./runner-state.json";
export const TURN_END_ONLY = [RUNNER_JOURNAL_EXCLUDE, "--exclude=./process-lineage/lineage-*.json"];
export const isLineageRecord = (name: string) => /^lineage-.*\.json$/u.test(name);

const record = (value: unknown): Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const count = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
const same = (left: unknown, right: unknown) => canonicalNativeJson(left) === canonicalNativeJson(right);

// DurableState's own bound (runner-core/src/durable/state.rs).
const MAX_RECENT_COMMANDS = 128;

/** What a close may change. Every other field of the journal must be the same. A reconnect in between also saves in full. */
const CLOSE_FIELDS = new Set(["lastControllerCommandSeq", "compactedThroughControllerSeq", "processedCommands", "processedCommandFingerprints"]);
/** The whole result the Runner records for the two commands of a close (managed_provider_backend.rs, durable/runner.rs). */
const CLOSE_RESULTS: Record<string, unknown[]> = {
  "runner.drain": [{ status: "completed" }, { status: "completed", retainedEventsDrained: true }],
  "runner.suspend": [{ status: "completed" }],
};

/**
 * Everything the closed Runner's journal holds and the turn's save does not. Add the commands and their fingerprints to
 * the saved journal, and drop the commands up to compactedThroughControllerSeq: that is the closed journal.
 */
export interface CloseJournal {
  sha256: string;
  lastControllerCommandSeq: number;
  compactedThroughControllerSeq: number;
  processedCommands: Record<string, unknown>;
  processedCommandFingerprints: Record<string, string>;
}

/**
 * Compare the journal in a turn-end save with the journal of the closed Runner. A string names the first thing that the
 * close alone does not explain. The close alone is one completed runner.suspend, at most one completed runner.drain
 * before it, and the oldest commands these push out of a full list.
 */
export function compareCloseJournal(savedBytes: string, closedBytes: string): CloseJournal | string {
  let saved: Record<string, unknown>, closed: Record<string, unknown>;
  try { saved = record(JSON.parse(savedBytes)); closed = record(JSON.parse(closedBytes)); }
  catch { return "unreadable"; }
  if (saved.lifecycle !== "suspended" || closed.lifecycle !== "suspended") return "lifecycle";
  if (!same([saved.reconnectCount, saved.diagnostics], [closed.reconnectCount, closed.diagnostics])) return "reconnected";
  const rest = (state: Record<string, unknown>) => Object.fromEntries(Object.entries(state).filter(([key]) => !CLOSE_FIELDS.has(key)));
  if (!same(rest(saved), rest(closed))) return "other_field";

  const before = record(saved.processedCommands), after = record(closed.processedCommands);
  const beforePrints = record(saved.processedCommandFingerprints), afterPrints = record(closed.processedCommandFingerprints);
  if (!same(Object.keys(before).sort(), Object.keys(beforePrints).sort())
    || !same(Object.keys(after).sort(), Object.keys(afterPrints).sort())) return "fingerprints";
  const seq = (commands: Record<string, unknown>) => (id: string) => record(commands[id]).controllerSeq as number;
  const bySeq = (commands: Record<string, unknown>, ids: string[]) => ids.sort((a, b) => seq(commands)(a) - seq(commands)(b));
  if (![...Object.values(before), ...Object.values(after)].every(command => count(record(command).controllerSeq))
    || !count(saved.lastControllerCommandSeq) || !count(closed.lastControllerCommandSeq)) return "command_sequence";
  const kept = bySeq(before, Object.keys(before).filter(id => id in after));
  if (kept.some(id => !same(before[id], after[id]) || beforePrints[id] !== afterPrints[id])) return "command_changed";

  const added = bySeq(after, Object.keys(after).filter(id => !(id in before)));
  const first = saved.lastControllerCommandSeq + 1;
  if (added.length === 0 || closed.lastControllerCommandSeq !== saved.lastControllerCommandSeq + added.length
    || added.some((id, index) => seq(after)(id) !== first + index)) return "command_sequence";
  if (added.some(id => {
    const { commandId, controllerSeq: _, commandType, status, result, ...more } = record(after[id]);
    return commandId !== id || status !== "completed" || Object.keys(more).length > 0
      || !/^[0-9a-f]{64}$/u.test(String(afterPrints[id])) || !/^[\w.:-]{1,200}$/u.test(id)
      || !(CLOSE_RESULTS[String(commandType)] ?? []).some(allowed => same(allowed, result));
  }) || !["runner.suspend", "runner.drain,runner.suspend"].includes(added.map(id => record(after[id]).commandType).join())) return "other_command";

  const dropped = bySeq(before, Object.keys(before).filter(id => !(id in after)));
  const compactedThrough = dropped.length > 0 ? seq(before)(dropped.at(-1)!) : saved.compactedThroughControllerSeq;
  if (dropped.length !== Math.max(0, Object.keys(before).length + added.length - MAX_RECENT_COMMANDS)
    || (dropped.length > 0 && kept.length > 0 && seq(before)(dropped.at(-1)!) >= seq(before)(kept[0]!))
    || !count(compactedThrough) || closed.compactedThroughControllerSeq !== compactedThrough) return "command_history";
  return { sha256: createHash("sha256").update(closedBytes).digest("hex"), lastControllerCommandSeq: closed.lastControllerCommandSeq,
    compactedThroughControllerSeq: compactedThrough, processedCommands: Object.fromEntries(added.map(id => [id, after[id]])),
    processedCommandFingerprints: Object.fromEntries(added.map(id => [id, String(afterPrints[id])])) };
}

/** After this many requests in a row that did not confirm the object, this process sends none for a while. */
const MAX_UNCONFIRMED_HEADS = 3;
const HEAD_PAUSE_MS = 60 * 60_000;
let unconfirmedHeads = 0, headsPausedUntil = 0;
const headsInFlight = new Set<Promise<void>>();

/**
 * The object the store would serve for a restore now is the version that was downloaded and compared when the turn ended.
 * A store without object versions cannot say so. Every upload's bytes were already read back, so none are read here.
 *
 * The full save is always there instead, so this is one request on the wire, never repeated. The requests still under way
 * count as unconfirmed until they answer: closes at the same time cannot send more than the limit either.
 */
export async function storeStillHolds(storage: StorageService, stored: StoredNativeHarnessBackup): Promise<boolean> {
  if (!stored.versionId || stored.versionId === "null" || !stored.etag) return false;
  while (headsInFlight.size > 0 && unconfirmedHeads + headsInFlight.size >= MAX_UNCONFIRMED_HEADS) await Promise.race(headsInFlight);
  if (Date.now() < headsPausedUntil) return false;
  let holds = false;
  const asking = storage.headObject(stored.companyId, stored.objectKey, { signal: AbortSignal.timeout(10_000), singleAttempt: true })
    .then(head => {
      holds = head.exists && head.versionId === stored.versionId && head.etag === stored.etag && head.contentLength === stored.byteSize;
    }, error => {
      logger.warn({ ...boundedErrorFields(error), backupId: stored.id }, "could not ask the store for a turn's backup at the close; saving in full");
    }).then(() => {
      headsInFlight.delete(asking);
      unconfirmedHeads = holds ? 0 : unconfirmedHeads + 1;
      if (unconfirmedHeads >= MAX_UNCONFIRMED_HEADS) { unconfirmedHeads = 0; headsPausedUntil = Date.now() + HEAD_PAUSE_MS; }
    });
  headsInFlight.add(asking);
  await asking;
  return holds;
}

/** Of a company's closes that could keep the turn's save, one in this many still saves in full, and the two are compared. */
const SAMPLE_INTERVAL = 20;
const keptSinceSample = new Map<string, number>();
/**
 * The first close of a company that a process could keep is always a sample. A sample counts only once its comparison is
 * done (compareSampledClose): until then the next close is a sample too.
 */
export const sampleIsDue = (companyId: string) => (keptSinceSample.get(companyId) ?? SAMPLE_INTERVAL) >= SAMPLE_INTERVAL - 1;
export const countKeptClose = (companyId: string) => keptSinceSample.set(companyId, (keptSinceSample.get(companyId) ?? 0) + 1);

const DIFFERED = { action: "native_harness_backup.turn_end_differed", entityType: "native_harness_backup", entityId: "turn_end" };
const keepLock = (companyId: string) => sql`hashtextextended(${`native_harness_backup:turn_end:${companyId}`}, 0)`;
/** When this process last found a difference in a company. It holds here even if the record of it could not be written. */
const differenceFoundAt = new Map<string, number>();
type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

/**
 * Null while the keeping is on for this company, by the database's clock, which also dates the record of a difference.
 * The lock holds until the caller commits, so a close that is still being kept ends before a new difference is recorded,
 * and a later one sees it. The record is only ever added: no other writer can take it back.
 */
export async function turnEndKeepingEnded(tx: Transaction, companyId: string, since: Date): Promise<string | null> {
  await tx.execute(sql`select pg_advisory_xact_lock_shared(${keepLock(companyId)})`);
  const [clock] = await tx.execute<{ started: boolean }>(sql`select clock_timestamp() >= ${since.toISOString()}::timestamptz as started`);
  if (clock?.started !== true) return "not_started";
  const [found] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, companyId),
    eq(activityLog.entityType, DIFFERED.entityType), eq(activityLog.entityId, DIFFERED.entityId), eq(activityLog.action, DIFFERED.action),
    gte(activityLog.createdAt, since))).limit(1);
  return found || (differenceFoundAt.get(companyId) ?? 0) >= since.getTime() ? "difference_found" : null;
}

async function folderEntries(root: string): Promise<Map<string, string>> {
  const entries = new Map<string, string>();
  const visit = async (relative: string): Promise<void> => {
    for (const entry of await readdir(join(root, relative), { withFileTypes: true })) {
      const name = relative ? `${relative}/${entry.name}` : entry.name, path = join(root, name);
      if (name === "runner-state.json" || (relative === "process-lineage" && isLineageRecord(entry.name))) continue;
      if (entry.isDirectory()) { entries.set(name, "directory"); await visit(name); }
      else if (entry.isSymbolicLink()) entries.set(name, `link ${await readlink(path)}`);
      else {
        const hash = createHash("sha256");
        for await (const chunk of createReadStream(path)) hash.update(chunk as Buffer);
        entries.set(name, `file ${hash.digest("hex")}`);
      }
    }
  };
  await visit("");
  return entries;
}

/**
 * Compare a sampled close's own full save with the save it could have kept: every name, link and byte, and the journal
 * by the same rule. Both folders are on this server, so this does not rely on the checksum taken in the sandbox. Modes
 * are left out: a sandbox provider can map them on the way. A difference ends the keeping for the company everywhere. If
 * this throws, nothing was compared and the next close is a sample again.
 */
export async function compareSampledClose(input: {
  db: Db; companyId: string; runId: string; kept: StoredNativeHarnessBackup; keptRoot: string; closedRoot: string;
}): Promise<void> {
  const [kept, closed, savedJournal, closedJournal] = await Promise.all([
    folderEntries(join(input.keptRoot, "runner")), folderEntries(join(input.closedRoot, "runner")),
    readFile(join(input.keptRoot, "runner", "runner-state.json"), "utf8"), readFile(join(input.closedRoot, "runner", "runner-state.json"), "utf8"),
  ]);
  const differing = [...new Set([...kept.keys(), ...closed.keys()])].filter(name => kept.get(name) !== closed.get(name)).length;
  const compared = compareCloseJournal(savedJournal, closedJournal), journal = typeof compared === "string" ? compared : null;
  const details = { runId: input.runId, backupId: input.kept.id, differingEntries: differing, journal };
  if (differing === 0 && journal === null) {
    keptSinceSample.set(input.companyId, 0);
    logger.info({ companyId: input.companyId, ...details }, "Sampled close matches the backup its turn stored");
    return;
  }
  const error = new Error("native_harness_backup_turn_end_differed");
  logger.error({ err: error, companyId: input.companyId, ...details },
    "native_harness_backup_turn_end_differed: a close found more than its turn's backup holds; every close of this company saves in full again");
  captureException(error);
  differenceFoundAt.set(input.companyId, Date.now());
  await input.db.transaction(async tx => {
    await tx.execute(sql`select pg_advisory_xact_lock(${keepLock(input.companyId)})`);
    // The run is named in the details only: deleting an agent also deletes the activity of its runs, and must not switch this back on.
    await logActivityAfterCommit(tx, { companyId: input.companyId, actorType: "system", actorId: "native-harness-backup", ...DIFFERED, details });
  });
  keptSinceSample.set(input.companyId, 0);
}

// Fork: a saved conversation that stands on the store's word alone is opened once within a day, also when no server removes its
// sandbox. A provider can remove a sleeping sandbox by its own clock, and then nobody asks the question of sandbox-removal-saves.
//
// Only current saves: a conversation that goes on makes a new one first, and the old one is not read. The oldest first, one at a
// time, a few in each pass. "Opened" means decrypted and compared with the sum of what is inside. The receipt is the one that a
// removal looks for, so each save is fetched once for both. Each server may do this: a save is taken with one write to its row.
import { sql } from "drizzle-orm";
import { nativeHarnessBackups, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { isStorageUnavailableError } from "../../storage/storage-unavailable.js";
import { registerDeadlineWork } from "../deadline-work.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { READ_AFTER_MS } from "./native-harness-backup-store-check.fork.js";
import { durableNativeHarnessStorage, NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS, verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const HOUR_MS = 3_600_000;
/** A save that is still unread by then is a fault: the number of them is in the log and stands at 0. */
export const OVERDUE_AFTER_MS = 48 * HOUR_MS;
const PASS = { saves: 20, spacingMs: 60_000 };

const unread = sql`${nativeHarnessBackups.status} = 'current' and ${nativeHarnessBackups.reference} ? 'storeCheck' and not ${nativeHarnessBackups.reference} ? 'fullRead'`;
/** A day after the save; after a try that ended without a receipt an hour later, then two, up to a day. */
const dueAt = sql`greatest(${nativeHarnessBackups.createdAt} + ${READ_AFTER_MS} * interval '1 millisecond',
  coalesce((${nativeHarnessBackups.reference}->'readTry'->>'nextAt')::timestamptz, '-infinity'))`;

/** Take the oldest save that is due. Another server skips it, and gets it again only if this one ends without a receipt. */
async function takeOldest(db: Db, now: Date) {
  const [save] = await db.execute<{ id: string; company_id: string; issue_id: string; run_id: string; scope_digest: string; manifest_sha256: string; tries: number }>(sql`
    with oldest as (select id, coalesce((reference->'readTry'->>'tries')::int, 0) + 1 as tries from ${nativeHarnessBackups}
      where ${unread} and ${dueAt} <= ${now.toISOString()}::timestamptz order by created_at, id limit 1 for update skip locked)
    update ${nativeHarnessBackups} saved set reference = saved.reference || jsonb_build_object('readTry', jsonb_build_object('tries', oldest.tries,
      'nextAt', ${now.toISOString()}::timestamptz + least(power(2, oldest.tries - 1), 24) * interval '1 hour'))
    from oldest where saved.id = oldest.id
    returning saved.id, saved.company_id, saved.issue_id, saved.run_id, saved.scope_digest, saved.manifest_sha256, oldest.tries`);
  return save;
}

/** The store as a whole did not answer, or did not allow the question: this says nothing about one save. A missing object does. */
function storeDidNotAnswer(error: unknown) {
  const { message, $metadata } = (error ?? {}) as { message?: unknown; $metadata?: { httpStatusCode?: unknown } };
  if (typeof $metadata?.httpStatusCode === "number") return $metadata.httpStatusCode !== 404;
  return isStorageUnavailableError(error) || /^native_harness_storage_(download_stalled|restore_deadline_exceeded)$/.test(String(message));
}

/** How many saves nobody has opened: those that are due by now, and those that are far too old. */
export async function countUnreadSaves(db: Db, now = new Date()) {
  const older = (ms: number) => sql`count(*) filter (where ${nativeHarnessBackups.createdAt} <= ${new Date(now.getTime() - ms).toISOString()}::timestamptz)::int`;
  const [row] = await db.execute<{ waiting: number; overdue: number }>(sql`select ${older(READ_AFTER_MS)} as waiting, ${older(OVERDUE_AFTER_MS)} as overdue
    from ${nativeHarnessBackups} where ${unread}`);
  return { olderThanADay: row!.waiting, olderThanTwoDays: row!.overdue };
}

export async function openOldSaves(db: Db, options: { now?: Date; saves?: number; signal?: AbortSignal } = {}) {
  const now = options.now ?? new Date(), result = { opened: 0, notOpened: 0, storeAnswered: true };
  const storage = durableNativeHarnessStorage();
  if (!storage) return { ...result, storeAnswered: false, ...await countUnreadSaves(db, now) };
  for (let count = 0; count < (options.saves ?? PASS.saves) && !options.signal?.aborted; count += 1) {
    const save = await takeOldest(db, now);
    if (!save) break;
    const about = { backupId: save.id, companyId: save.company_id, taskId: save.issue_id, runId: save.run_id, tries: save.tries };
    try {
      // False: a new save took its place meanwhile, and the old one is gone.
      if (await verifyDurableNativeHarnessBackup({ db, storage, companyId: save.company_id, backupId: save.id, scopeDigest: save.scope_digest,
        manifestSha256: save.manifest_sha256, beforeRemoval: true, signal: options.signal, downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS })) result.opened += 1;
    } catch (error) {
      if (options.signal?.aborted) break;
      const { name, message } = (error ?? {}) as { name?: unknown; message?: unknown };
      const reason = typeof message === "string" && /^native_harness_storage_[a-z_]+$/.test(message) ? message : String(name);
      if (storeDidNotAnswer(error)) {
        result.storeAnswered = false;
        logger.warn({ ...about, reason }, "native_harness_storage_reading_paused: the store did not answer, so older saved conversations are opened later");
        break;
      }
      result.notOpened += 1;
      logger.error({ ...about, reason }, "native_harness_storage_save_not_opened: a saved conversation does not open and needs an operator; its sandbox is not removed by Paperclip");
    }
  }
  return { ...result, ...await countUnreadSaves(db, now) };
}

/** One question when the server starts. After that the save itself books its reading, so a server with nothing to open asks nothing. */
export function registerSavedConversationReading(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean, spacingMs = PASS.spacingMs) {
  let asked = false, due = Number.POSITIVE_INFINITY;
  async function ask(notBefore = 0) {
    asked = true; due = Number.POSITIVE_INFINITY; // Before the question: what is told while it runs still counts.
    try {
      const [row] = await db.execute<{ due: string | null }>(sql`select extract(epoch from min(${dueAt})) * 1000 as due from ${nativeHarnessBackups} where ${unread}`);
      if (row?.due != null) due = Math.min(due, Math.max(Number(row.due), notBefore));
    } catch (error) { asked = false; throw error; }
  }
  return registerDeadlineWork(coordinator, DELIVERY_QUEUES.savedConversationReading, {
    canRun, retryMs: spacingMs, minimumSpacingMs: spacingMs,
    onSettled: hints => {
      for (const hint of hints ?? [""]) {
        const at = Date.parse(hint);
        if (Number.isNaN(at)) asked = false; else due = Math.min(due, at);
      }
    },
    run: async signal => {
      if (!asked) await ask();
      if (due > Date.now()) return;
      asked = false;
      const result = await openOldSaves(db, { signal });
      if (result.opened || result.notOpened || result.olderThanADay) {
        logger[result.olderThanTwoDays ? "error" : "info"](result, "native_harness_storage_saves_read: older saved conversations opened, and how many nobody has opened yet");
      }
      // A store that is away is asked again in an hour, not every minute.
      await ask(result.storeAnswered ? 0 : Date.now() + HOUR_MS);
    },
    next: async () => {
      if (!asked) await ask();
      return Number.isFinite(due) ? due : null;
    },
  });
}

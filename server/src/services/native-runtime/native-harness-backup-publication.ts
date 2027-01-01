import { existsSync, renameSync } from "node:fs";
import { resolve } from "node:path";
import { noteNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import type { Db } from "@paperclipai/db";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { dropSaveOfDeletedContent } from "./whole-conversations.fork.js";

export async function publishNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  stamp?: (currentRoot: string) => Promise<void>;
}) {
  const currentRoot = resolve(input.backupRoot, "current");
  const previousRoot = resolve(input.backupRoot, "previous");
  await removeNativeHarnessBackup(previousRoot);
  let movedCurrent = false;
  if (existsSync(currentRoot)) {
    renameSync(currentRoot, previousRoot);
    movedCurrent = true;
  }
  try {
    renameSync(input.pendingRoot, currentRoot);
    await input.stamp?.(currentRoot);
  } catch (error) {
    if (existsSync(currentRoot)) await removeNativeHarnessBackup(currentRoot);
    if (movedCurrent && existsSync(previousRoot) && !existsSync(currentRoot)) renameSync(previousRoot, currentRoot);
    throw error;
  }
  await removeNativeHarnessBackup(previousRoot);
  await dropSaveOfDeletedContent(input.db as Db, input.companyId, currentRoot);
  noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
}

/**
 * Fork: puts a restored copy in place of the current one. `ifStillNewest` runs the swap under the lock under which a save
 * becomes the newest one, or doesn't run it because there is a newer save. Only the renames are in the swap; the deletes
 * come before or after it, without the lock. A copy that is the only one here is deleted only once the new one is in place.
 * After a crash the old copy is in `previous`, as in the publication above, and the next publication clears it.
 */
export async function placeRestoredNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  ifStillNewest: (swap: () => void) => Promise<unknown>;
}): Promise<boolean> {
  const currentRoot = resolve(input.backupRoot, "current");
  const previousRoot = resolve(input.backupRoot, "previous");
  for (;;) {
    const swapped: { result?: "placed" | "previous_in_the_way" } = {};
    try {
      await input.ifStillNewest(() => {
        const replaces = existsSync(currentRoot);
        if (replaces && existsSync(previousRoot)) { swapped.result = "previous_in_the_way"; return; }
        if (replaces) renameSync(currentRoot, previousRoot);
        try { renameSync(input.pendingRoot, currentRoot); }
        catch (error) {
          if (replaces) renameSync(previousRoot, currentRoot);
          throw error;
        }
        swapped.result = "placed";
      });
    } catch (error) {
      // The transaction only held the lock. If it fails after the swap, for example at its commit, the copy is in place.
      if (swapped.result !== "placed") throw error;
    }
    if (!swapped.result) return false;
    await removeNativeHarnessBackup(previousRoot);
    if (swapped.result === "placed") break;
  }
  await dropSaveOfDeletedContent(input.db as Db, input.companyId, currentRoot);
  noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
  return true;
}

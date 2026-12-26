import { randomUUID } from "node:crypto";
import { lstatSync, renameSync } from "node:fs";
import { resolve } from "node:path";
import { noteNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";

/** Which folder lies here. It stays the same when the folder is moved. */
function folderAt(path: string): string | null {
  const found = lstatSync(path, { throwIfNoEntry: false });
  return found ? `${found.dev}:${found.ino}` : null;
}

export async function publishNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  stamp?: (currentRoot: string) => Promise<void>;
  /** Fork: runs the renames, or refuses them by returning false. Then nothing has changed. The deletes come after it, so a lock it holds is short. */
  place?: (rename: () => Promise<void>) => Promise<boolean>;
}): Promise<boolean> {
  const currentRoot = resolve(input.backupRoot, "current");
  const previousRoot = resolve(input.backupRoot, "previous");
  // Fork: while one publisher waits for its stamp, another can publish here. Each one removes, or puts back, only the
  // folders that it moved itself. A discarded folder leaves its place in one step and is deleted at the end.
  const discarded: string[] = [];
  const discard = (path: string) => {
    const target = resolve(input.backupRoot, `.expired-${randomUUID()}`);
    renameSync(path, target);
    discarded.push(target);
  };
  let replaced: string | null = null;
  const rename = async () => {
    const own = folderAt(input.pendingRoot), old = folderAt(currentRoot);
    // Without a current copy, the previous one is what a crash left. It stays until the new one is in place.
    replaced = old ?? folderAt(previousRoot);
    if (old) {
      if (folderAt(previousRoot)) discard(previousRoot);
      renameSync(currentRoot, previousRoot);
    }
    try {
      renameSync(input.pendingRoot, currentRoot);
      await input.stamp?.(currentRoot);
    } catch (error) {
      if (own && folderAt(currentRoot) === own) discard(currentRoot);
      if (old && folderAt(previousRoot) === old && !folderAt(currentRoot)) renameSync(previousRoot, currentRoot);
      throw error;
    }
  };
  const clear = async () => { for (const path of discarded.splice(0)) await removeNativeHarnessBackup(path); };
  try {
    if (!input.place) await rename();
    else if (!await input.place(rename)) return false;
  } catch (error) {
    await clear();
    throw error;
  }
  if (replaced && folderAt(previousRoot) === replaced) discard(previousRoot);
  await clear();
  noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
  return true;
}

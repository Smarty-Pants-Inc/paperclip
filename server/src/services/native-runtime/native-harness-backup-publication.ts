import { existsSync, renameSync } from "node:fs";
import { resolve } from "node:path";
import { noteNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import type { StorageService } from "../../storage/types.js";
import { disposeDisplacedNativeHarnessBackup, nativeHarnessQuarantineRoot } from "./native-harness-backup-custody.fork.js";
import { durableNativeHarnessStorage } from "./native-harness-backup-storage.js";

export async function publishNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  /** The store that proves a displaced save. Defaults to the server's own; null when it has none. */
  storage?: StorageService | null; quarantineRoot?: string;
  stamp?: (currentRoot: string) => Promise<void>;
}) {
  const currentRoot = resolve(input.backupRoot, "current");
  const previousRoot = resolve(input.backupRoot, "previous");
  const storage = input.storage === undefined ? durableNativeHarnessStorage() : input.storage;
  // Each displaced save answers for itself. Its successor's manifest proves nothing about it.
  const dispose = (slotRoot: string) => disposeDisplacedNativeHarnessBackup({ db: input.db, storage, companyId: input.companyId,
    scopeDigest: input.scopeDigest, slotRoot, quarantineRoot: input.quarantineRoot ?? nativeHarnessQuarantineRoot(input.backupRoot) });
  await dispose(previousRoot);
  let movedCurrent = false;
  if (existsSync(currentRoot)) {
    renameSync(currentRoot, previousRoot);
    movedCurrent = true;
  }
  try {
    renameSync(input.pendingRoot, currentRoot);
    await input.stamp?.(currentRoot);
  } catch (error) {
    if (existsSync(currentRoot)) await dispose(currentRoot);
    if (movedCurrent && existsSync(previousRoot) && !existsSync(currentRoot)) renameSync(previousRoot, currentRoot);
    throw error;
  }
  await dispose(previousRoot);
  noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
}

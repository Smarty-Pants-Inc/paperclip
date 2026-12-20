import { existsSync, lstatSync, mkdirSync, renameSync } from "node:fs";
import { resolve } from "node:path";
import { noteNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";

export async function publishNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  stamp?: (currentRoot: string) => Promise<void>;
  /** Preserve both generations when publishing a verified directory change. */
  rebindRunId?: string;
}) {
  const currentRoot = resolve(input.backupRoot, "current");
  const previousRoot = resolve(input.backupRoot, "previous");
  const preserving = input.rebindRunId !== undefined;
  if (preserving) {
    if (!/^[0-9a-f-]{36}$/.test(input.rebindRunId!) || !lstatSync(currentRoot).isDirectory()) throw new Error("invalid_rebind_source");
    if (existsSync(previousRoot)) {
      const archive = resolve(input.backupRoot, "rebind-history");
      mkdirSync(archive, { recursive: true, mode: 0o700 });
      const path = resolve(archive, input.rebindRunId!);
      if (!lstatSync(archive).isDirectory() || existsSync(path)) throw new Error("invalid_rebind_archive");
      renameSync(previousRoot, path);
    }
  } else await removeNativeHarnessBackup(previousRoot);
  let movedCurrent = false;
  if (existsSync(currentRoot)) {
    renameSync(currentRoot, previousRoot);
    movedCurrent = true;
  }
  try {
    renameSync(input.pendingRoot, currentRoot);
    await input.stamp?.(currentRoot);
  } catch (error) {
    if (existsSync(currentRoot)) {
      if (preserving) renameSync(currentRoot, input.pendingRoot);
      else await removeNativeHarnessBackup(currentRoot);
    }
    if (movedCurrent && existsSync(previousRoot) && !existsSync(currentRoot)) renameSync(previousRoot, currentRoot);
    throw error;
  }
  if (!preserving) await removeNativeHarnessBackup(previousRoot);
  noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
}

import { existsSync, lstatSync, renameSync } from "node:fs";
import { assertNativeHarnessCoverage, verifiedHarnessTree } from "./native-harness-backup-coverage.fork.js";
import { resolve } from "node:path";
import { noteNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";

export async function publishNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  stamp?: (currentRoot: string) => Promise<void>;
  verifyCoverage?: boolean;
}) {
  const currentRoot = resolve(input.backupRoot, "current");
  const previousRoot = resolve(input.backupRoot, "previous");
  if (input.verifyCoverage) {
    const signal = AbortSignal.timeout(300_000);
    const prior = lstatSync(currentRoot, { throwIfNoEntry: false });
    if (prior) {
      const candidate = await verifiedHarnessTree(input.pendingRoot, input.scopeDigest, undefined, signal);
      const previous = await verifiedHarnessTree(currentRoot, input.scopeDigest, undefined, signal);
      await assertNativeHarnessCoverage(previous, candidate, signal);
    }
    // Do not remove an interrupted or concurrent publisher's rollback copy.
    const latest = lstatSync(currentRoot, { throwIfNoEntry: false });
    if (existsSync(previousRoot) || prior?.dev !== latest?.dev || prior?.ino !== latest?.ino) {
      throw new Error("native_harness_backup_prior_changed");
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
    if (existsSync(currentRoot)) await removeNativeHarnessBackup(currentRoot);
    if (movedCurrent && existsSync(previousRoot) && !existsSync(currentRoot)) renameSync(previousRoot, currentRoot);
    throw error;
  }
  await removeNativeHarnessBackup(previousRoot);
  noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
}

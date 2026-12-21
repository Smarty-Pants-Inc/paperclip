import { existsSync, renameSync } from "node:fs";
import { resolve } from "node:path";
import { noteNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessScopeFenceCapable, withNativeHarnessScopeFence } from "./native-harness-scope-fence.js";

export async function publishNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  stamp?: (currentRoot: string) => Promise<void>;
}) {
  const publish = async () => {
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
    noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
  };
  if (nativeHarnessScopeFenceCapable(input.db)) {
    await withNativeHarnessScopeFence(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest }, publish);
  } else {
    await publish();
  }
}

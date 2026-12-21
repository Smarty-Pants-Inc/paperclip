import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync } from "node:fs";
import { basename, resolve } from "node:path";
import { noteNativeHarnessBackupChange } from "../native-harness-backup-expiration-notifications.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";

function manifestSha256(root: string): string | null {
  try {
    return `sha256:${createHash("sha256").update(readFileSync(resolve(root, "manifest.json"))).digest("hex")}`;
  } catch {
    return null;
  }
}

/**
 * Remove a displaced slot only when it is proven to be a byte-for-byte copy of
 * the verified store manifest. Anything else may hold local turns that never
 * reached the store, so quarantine it instead of deleting it.
 */
async function disposeSlot(backupRoot: string, slotRoot: string, verifiedManifestSha256: string | null) {
  if (!existsSync(slotRoot)) return;
  if (verifiedManifestSha256 && manifestSha256(slotRoot) === verifiedManifestSha256) {
    await removeNativeHarnessBackup(slotRoot);
    return;
  }
  const quarantine = resolve(backupRoot, "quarantine");
  mkdirSync(quarantine, { recursive: true, mode: 0o700 });
  renameSync(slotRoot, resolve(quarantine, `${basename(slotRoot)}-${Date.now()}-${randomUUID()}`));
}

export async function publishNativeHarnessBackup(input: {
  db: object; companyId: string; scopeDigest: string; backupRoot: string; pendingRoot: string;
  verifiedManifestSha256?: string;
  stamp?: (currentRoot: string) => Promise<void>;
}) {
  const currentRoot = resolve(input.backupRoot, "current");
  const previousRoot = resolve(input.backupRoot, "previous");
  const verified = input.verifiedManifestSha256 ?? manifestSha256(input.pendingRoot);
  await disposeSlot(input.backupRoot, previousRoot, verified);
  let movedCurrent = false;
  if (existsSync(currentRoot)) {
    renameSync(currentRoot, previousRoot);
    movedCurrent = true;
  }
  try {
    renameSync(input.pendingRoot, currentRoot);
    await input.stamp?.(currentRoot);
  } catch (error) {
    if (existsSync(currentRoot)) await disposeSlot(input.backupRoot, currentRoot, verified);
    if (movedCurrent && existsSync(previousRoot) && !existsSync(currentRoot)) renameSync(previousRoot, currentRoot);
    throw error;
  }
  await disposeSlot(input.backupRoot, previousRoot, verified);
  noteNativeHarnessBackupChange(input.db, { companyId: input.companyId, scopeDigest: input.scopeDigest });
}

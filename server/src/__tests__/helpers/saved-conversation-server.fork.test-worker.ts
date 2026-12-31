// Fork-only. Another server, as a process of its own with a disk of its own: it takes a run over and saves its conversation, or it
// asks what a server asks right before it lets a sandbox go. The parent owns the database, the store and the settings.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { createDb, nativeRunFinalizations } from "@paperclipai/db";
import { createNativeHarnessBackupStamp, type NativeHarnessBackupStamp } from "../../services/native-runtime/native-harness-backup-stamp.js";
import { durableNativeHarnessStorage, nativeHarnessBackupOwner, persistNativeHarnessBackup,
  verifyRecoverableNativeHarnessBackup } from "../../services/native-runtime/native-harness-backup-storage.js";

export type OtherServerInput = { connectionString: string; companyId: string; issueId: string; runId: string; sessionScopeId: string; providerLeaseId: string }
  & ({ takeOverAndSave: string } | { beforeRemoval: NativeHarnessBackupStamp });

/** Gives back the stamp that this server's save leaves on the sandbox's lease. */
export async function takeOverAndSave(db: ReturnType<typeof createDb>, input: Omit<OtherServerInput, "connectionString">, session: string,
  transferIdleTimeoutMs?: number) {
  const { companyId, issueId, runId, sessionScopeId, providerLeaseId } = input, bootId = randomUUID();
  await db.update(nativeRunFinalizations).set({ controllerBootId: bootId, controllerGeneration: sql`${nativeRunFinalizations.controllerGeneration} + 1`,
    leaseOwner: `server-${bootId}`, leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
  const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId });
  const scopeDigest = createHash("sha256").update(sessionScopeId).digest("hex"), root = join(process.env.PAPERCLIP_RUNNER_STATE_DIR!, scopeDigest, "failover-backups", "current");
  const identity = { normalizedSessionId: `session-${runId}`, runnerInstanceId: `runner-${runId}`, completedAt: new Date().toISOString() };
  await mkdir(join(root, "runner"), { recursive: true });
  await writeFile(join(root, "runner", "session.jsonl"), session);
  await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", ...identity, sourceProviderLeaseId: providerLeaseId, revision: randomUUID() }));
  const save = () => persistNativeHarnessBackup({ db, owner, storage: durableNativeHarnessStorage()!, root, scopeDigest, transferIdleTimeoutMs });
  await save();
  return { save, stamp: createNativeHarnessBackupStamp({ manifestPath: join(root, "manifest.json"), sessionScopeId, authorizedProviderLeaseId: providerLeaseId, ...identity }) };
}

// The parent imports this file as well, and may be a forked process itself.
if (process.argv[2] === "serve" && process.send) {
  process.once("message", async (input: OtherServerInput) => {
    const db = createDb(input.connectionString);
    const answer = "takeOverAndSave" in input ? (await takeOverAndSave(db, input, input.takeOverAndSave)).stamp
      : await verifyRecoverableNativeHarnessBackup({ db, companyId: input.companyId, stamp: input.beforeRemoval, providerLeaseId: input.providerLeaseId });
    process.send!({ answer }, () => process.exit(0));
  });
  process.send({ ready: true });
}

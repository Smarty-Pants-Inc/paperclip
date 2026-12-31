// test-budget:allow-standalone-db: isolate the startup sweep from other suites' checkpoints and backup rows.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { eq } from "drizzle-orm";
import { agentTaskSessions, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { deleteRetiredNativeHarnessBackup, nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { receiveObject, reference } from "./native-harness-object.js";

describeEmbeddedPostgres("durable backup custody", () => {
  const environment = nativeRestartFixture();
  afterEach(() => vi.unstubAllEnvs());

  it("reports old copies without retiring objects, fencing the run or clearing its session", async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const { db, runId, issueId, native } = await environment.seedRun(randomUUID());
    const { runtimeRoot, companyId, agentId, successor } = environment.current;
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "objects")));
    const old = new Date(Date.now() - 10 * 86_400_000);
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
      leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const root = join(runtimeRoot, "backup");
    await mkdir(root);
    const publish = async (scopeDigest = createHash("sha256").update(randomUUID()).digest("hex")) => {
      await writeFile(join(root, "manifest.json"), JSON.stringify({ revision: randomUUID() }));
      await persistNativeHarnessBackup({ db, owner, storage, root, scopeDigest });
      const rows = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest));
      return rows.find(row => row.status === "current")!;
    };
    const earlier = await publish();
    await publish(earlier.scopeDigest);
    const pending = await publish();
    const retired = await publish();
    const orphan = await publish();
    await db.update(nativeHarnessBackups).set({ createdAt: old, updatedAt: old }).where(eq(nativeHarnessBackups.runId, runId));
    await publish(); // A young current copy in a different scope.
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      lastRunId: runId, sessionParamsJson: { sessionId: native.normalizedSessionId } });
    const retention = nativeHarnessBackupExpirationService(db, { storage });
    // An active run protects its current copy. A superseded copy can still be reported.
    expect(await retention.tickCheckpoints({ dryRun: true })).toMatchObject({ candidates: 1, expired: 0 });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: old }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "done", executionRunId: null, completedAt: old }).where(eq(issues.id, issueId));
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, runId));
    await db.update(nativeHarnessBackups).set({ status: "pending" }).where(eq(nativeHarnessBackups.id, pending.id));
    await db.update(nativeHarnessBackups).set({ status: "retired" }).where(eq(nativeHarnessBackups.id, retired.id));
    await db.update(nativeHarnessBackups).set({ runId: randomUUID() }).where(eq(nativeHarnessBackups.id, orphan.id));
    const snapshot = async () => ({
      copies: await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.companyId, companyId)).orderBy(nativeHarnessBackups.id),
      sessions: await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.lastRunId, runId)),
      authority: await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)),
    });
    const before = await snapshot();
    expect(before.sessions).toHaveLength(1);
    expect(before.copies).toHaveLength(6);
    const dry = await retention.tickCheckpoints({ dryRun: true });
    expect(dry).toMatchObject({ candidates: 4, expired: 0, clearedTaskSessions: 0, failed: 0 });
    expect(isDeepStrictEqual(await snapshot(), before)).toBe(true);
    const report = await retention.tickCheckpoints();
    expect.soft(report).toMatchObject({ checked: 5, candidates: 4, expired: 0, clearedTaskSessions: 0, failed: 0 });
    expect.soft(await deleteRetiredNativeHarnessBackup(db, storage, retired.id)).toBe(false);
    expect.soft(isDeepStrictEqual(await snapshot(), before), "all custody rows unchanged").toBe(true);
    // Check the exact ciphertext against its pre-sweep digest, including copies not eligible for restore.
    for (const copy of before.copies) {
      const ref = reference(copy);
      const object = await storage.getObject(companyId, ref.objectKey);
      await receiveObject(object, ref);
    }
  });
});

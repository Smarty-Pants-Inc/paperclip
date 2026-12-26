// Fork: a warm session's save replaces the current one when its run worked LAST. When the runs were made does not count.
// test-budget:allow-standalone-db: the restart fixture owns its database.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";

describeEmbeddedPostgres("which run's save of a warm session is the current one", () => {
  const environment = nativeRestartFixture();
  afterEach(() => vi.unstubAllEnvs());
  const at = (minute: number) => new Date(Date.UTC(2026, 11, 1, 12, minute));

  type Times = { made: number; claimed: number; turn?: number };
  async function writer(scopeDigest: string, times: Times) {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const { companyId, agentId, runtimeRoot, successor } = environment.current;
    await db.update(heartbeatRuns).set({ createdAt: at(times.made) }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ createdAt: at(times.claimed), controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: `writer-${runId}`, leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    if (times.turn !== undefined) await db.insert(heartbeatRunEvents).values(["turn.accepted", "turn.completed"].map((eventType, index) => ({
      companyId, agentId, runId, seq: 1_000 + index, eventType, payload: {}, createdAt: at(times.turn!) })));
    const root = join(runtimeRoot, randomUUID(), "failover-backups", "current");
    await mkdir(join(root, "codex", "sessions"), { recursive: true });
    await mkdir(join(root, "runner"));
    await writeFile(join(root, "codex", "sessions", "history.json"), JSON.stringify({ runId }), { mode: 0o600 });
    await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId, lifecycle: "suspended" }), { mode: 0o600 });
    await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", provider: "codex",
      normalizedSessionId: randomUUID(), providerSessionId: randomUUID(), directories: ["codex", "runner"] }), { mode: 0o600 });
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "durable-objects")));
    return { runId, save: () => persistNativeHarnessBackup({ db, storage, owner, scopeDigest, root }),
      current: async () => (await db.select({ runId: nativeHarnessBackups.runId }).from(nativeHarnessBackups).where(and(
        eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.scopeDigest, scopeDigest),
        eq(nativeHarnessBackups.status, "current")))).map(row => row.runId) };
  }
  const scope = () => createHash("sha256").update(randomUUID()).digest("hex");

  it.each<[string, Times, Times]>([
    ["made earlier, its turn was the later one", { made: 20, claimed: 21, turn: 22 }, { made: 10, claimed: 30, turn: 31 }],
    ["made earlier, claimed later, and neither has a delivered turn", { made: 20, claimed: 21 }, { made: 10, claimed: 30 }],
    ["made and working later", { made: 10, claimed: 11, turn: 12 }, { made: 20, claimed: 30, turn: 31 }],
  ])("replaces the current save by the one of a run %s", async (_name, earlier, later) => {
    const digest = scope(), first = await writer(digest, earlier), last = await writer(digest, later);
    await first.save();
    await last.save();
    expect(await last.current()).toEqual([last.runId]);
  });

  it.each<[string, Times, Times]>([
    ["made later, whose turn was the earlier one", { made: 10, claimed: 30, turn: 31 }, { made: 20, claimed: 21, turn: 22 }],
    ["made earlier and working earlier", { made: 20, claimed: 30, turn: 31 }, { made: 10, claimed: 11, turn: 12 }],
  ])("keeps the current save over the late upload of a run %s", async (_name, newest, late) => {
    const digest = scope(), holder = await writer(digest, newest), old = await writer(digest, late);
    await holder.save();
    await expect(old.save()).rejects.toThrow("native_harness_storage_owner_superseded");
    expect(await holder.current()).toEqual([holder.runId]);
  });
});

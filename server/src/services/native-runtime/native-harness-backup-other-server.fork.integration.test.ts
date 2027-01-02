// test-budget:allow-standalone-db: one database for two server processes that save and check the same conversation.
import { fork } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, eq } from "drizzle-orm";
import { nativeHarnessBackups } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { CHECKED_BUCKET, CheckedObjectStore } from "../../__tests__/helpers/checked-object-store.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { takeOverAndSave, type OtherServerInput } from "../../__tests__/helpers/saved-conversation-server.fork.test-worker.js";
import type { NativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { durableNativeHarnessStorage, restoreDurableNativeHarnessBackup, verifyRecoverableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const ASKED = "HEAD sum", FETCHED = "GET";

describeEmbeddedPostgres("the full read before a sandbox goes, when another server took over in between", () => {
  const environment = nativeRestartFixture();
  let store: CheckedObjectStore | undefined;
  afterEach(async () => { await store?.stop(); vi.unstubAllEnvs(); });

  async function fixture() {
    store = new CheckedObjectStore();
    await store.start();
    const { runtimeRoot, companyId, temporary } = environment.current, disk = () => mkdtemp(join(runtimeRoot, "server-"));
    for (const [name, value] of Object.entries({ PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
      PAPERCLIP_STORAGE_S3_ENDPOINT: store.endpoint, PAPERCLIP_STORAGE_S3_BUCKET: CHECKED_BUCKET, AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture",
      PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"), PAPERCLIP_RUNNER_STATE_DIR: await disk() })) vi.stubEnv(name, value);
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    const binding = { companyId, issueId, runId, sessionScopeId: randomUUID(), providerLeaseId: randomUUID() };
    /** The other server: one process, with a disk of its own. */
    const otherServer = async <T>(work: { takeOverAndSave: string } | { beforeRemoval: NativeHarnessBackupStamp }, settings: NodeJS.ProcessEnv = {}) => {
      const child = fork(resolve(import.meta.dirname, "../../__tests__/helpers/saved-conversation-server.fork.test-worker.ts"), ["serve"], {
        cwd: resolve(import.meta.dirname, "../../.."), execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
        env: { ...process.env, PAPERCLIP_RUNNER_STATE_DIR: await disk(), ...settings }, timeout: 60_000, killSignal: "SIGKILL" });
      return new Promise<T>((done, failed) => {
        let answered: { answer: T } | undefined;
        child.on("message", (message: { ready?: true; answer?: T }) => {
          if (message.ready) child.send({ connectionString: temporary.connectionString, ...binding, ...work } satisfies OtherServerInput);
          else answered = message as { answer: T };
        });
        child.once("exit", code => { if (answered && code === 0) done(answered.answer); else failed(new Error(`the other server ended with ${code}`)); });
      });
    };
    const beforeRemoval = (stamp: NativeHarnessBackupStamp) => verifyRecoverableNativeHarnessBackup({ db, companyId, stamp, providerLeaseId: binding.providerLeaseId });
    const receipts = async () => Object.fromEntries((await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId)))
      .map(row => [row.manifestSha256, [row.status, "fullRead" in row.reference]]));
    return { store, db, binding, otherServer, beforeRemoval, receipts, runtimeRoot };
  }

  it("fetches and opens the save again once another server has made a new one, and not when it only took over", async () => {
    const f = await fixture(), first = await takeOverAndSave(f.db, f.binding, "turn 1\n");
    f.store.sent();
    expect(await f.beforeRemoval(first.stamp)).toBe(true);
    expect(f.store.sent()).toEqual([FETCHED]);
    // The other server lets the same save count: the receipt is in the database, not in this server's memory.
    expect(await f.otherServer<boolean>({ beforeRemoval: first.stamp })).toBe(true);
    expect(f.store.sent()).toEqual([ASKED]);

    const second = await f.otherServer<NativeHarnessBackupStamp>({ takeOverAndSave: "turn 1\nturn 2\n" });
    expect(f.store.sent()).toEqual(["PUT sum", "HEAD version sum"]);
    // This server doesn't own the run any more: its own late save changes nothing.
    await expect(first.save()).rejects.toThrow("native_runner_checkpoint_owner_lost");
    f.store.sent();
    expect(await f.receipts()).toEqual({ [first.stamp.manifestSha256]: ["superseded", true], [second.manifestSha256]: ["current", false] });
    expect(await f.beforeRemoval(second)).toBe(true);
    expect(f.store.sent()).toEqual([FETCHED]);
    expect(await f.otherServer<boolean>({ beforeRemoval: second })).toBe(true);
    expect(f.store.sent()).toEqual([ASKED]);
    const backupRoot = join(f.runtimeRoot, randomUUID(), "failover-backups");
    expect(await restoreDurableNativeHarnessBackup({ db: f.db, storage: durableNativeHarnessStorage()!, companyId: f.binding.companyId,
      scopeDigest: second.sessionScopeSha256, backupRoot })).toBe(true);
    expect(await readFile(join(backupRoot, "current", "runner", "session.jsonl"), "utf8")).toBe("turn 1\nturn 2\n");
  }, 120_000);

  it("opens and restores a save whose parts have another size than this server's own, both ways", async () => {
    // During an update servers with different part sizes save side by side. 17 MiB go in 3 parts of 8 MiB, or in 4 of 5 MiB.
    const f = await fixture(), theirs = { PAPERCLIP_STORAGE_S3_FILE_PART_MIB: "5" };
    const conversation = () => randomBytes(17 * 512 * 1024).toString("hex");
    const saved = async (parts: number) => {
      expect(f.store.sent().sort()).toEqual(["HEAD version sum", "POST complete", "POST start sum", ...Array(parts).fill("PUT part sum")]);
      const [row] = await f.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.runId, f.binding.runId), eq(nativeHarnessBackups.status, "current")));
      expect(row!.reference).toMatchObject({ storeCheck: { sha256: expect.stringMatching(new RegExp(`=-${parts}$`)) } });
    };
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FILE_PART_MIB", "8");
    const first = await takeOverAndSave(f.db, f.binding, conversation());
    await saved(3);
    expect(await f.otherServer<boolean>({ beforeRemoval: first.stamp }, theirs)).toBe(true);
    expect(f.store.sent()).toEqual([FETCHED]);

    const last = conversation(), second = await f.otherServer<NativeHarnessBackupStamp>({ takeOverAndSave: last }, theirs);
    await saved(4);
    expect(await f.beforeRemoval(second)).toBe(true);
    expect(f.store.sent()).toEqual([FETCHED]);
    const backupRoot = join(f.runtimeRoot, randomUUID(), "failover-backups");
    expect(await restoreDurableNativeHarnessBackup({ db: f.db, storage: durableNativeHarnessStorage()!, companyId: f.binding.companyId,
      scopeDigest: second.sessionScopeSha256, backupRoot })).toBe(true);
    expect(await readFile(join(backupRoot, "current", "runner", "session.jsonl"), "utf8") === last).toBe(true);
  }, 120_000);

  it("goes on with a slow upload for as long as the store takes bytes, and ends one that stands still", async () => {
    // All 17 MiB are one part, so nothing is answered before its last byte, and that takes much longer than the limit. This slow,
    // the last blocks alone can take longer than the limit, too: nothing is read from the file any more while they go out.
    const f = await fixture(), limitMs = 5_000, bytesPerMs = 0.6 * 1024 * 1024 / 1000;
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FILE_PART_MIB", "128");
    const conversation = () => randomBytes(17 * 512 * 1024).toString("hex"), kept = conversation();
    let first = 0, last = 0;
    f.store.taking = async (taken, part) => {
      if (part === null) return;
      first ||= performance.now(); last = performance.now();
      await delay(Math.max(0, taken / bytesPerMs - (last - first)));
    };
    const { stamp } = await takeOverAndSave(f.db, f.binding, kept, limitMs);
    expect(last - first).toBeGreaterThan(limitMs);
    expect(f.store.sent()).toEqual(["POST start sum", "PUT part sum", "POST complete", "HEAD version sum"]);
    f.store.taking = (taken, part) => part !== null && taken > 4 * 1024 * 1024 ? new Promise(() => {}) : Promise.resolve();
    await expect(takeOverAndSave(f.db, f.binding, conversation(), limitMs)).rejects.toThrow("native_harness_storage_upload_stalled");
    expect(Object.values(await f.receipts()).map(([status]) => status).sort()).toEqual(["current", "upload_failed"]);
    const backupRoot = join(f.runtimeRoot, randomUUID(), "failover-backups");
    expect(await restoreDurableNativeHarnessBackup({ db: f.db, storage: durableNativeHarnessStorage()!, companyId: f.binding.companyId,
      scopeDigest: stamp.sessionScopeSha256, backupRoot })).toBe(true);
    expect(await readFile(join(backupRoot, "current", "runner", "session.jsonl"), "utf8") === kept).toBe(true);
  }, 180_000);

  it("does not take the read of the old save for one of the new save that another server makes meanwhile", async () => {
    const f = await fixture(), first = await takeOverAndSave(f.db, f.binding, "turn 1\n");
    let second: NativeHarnessBackupStamp | undefined;
    // The store has the question for the old save, and has not answered it yet.
    f.store.beforeGet = async () => { f.store.beforeGet = null; second = await f.otherServer<NativeHarnessBackupStamp>({ takeOverAndSave: "turn 1\nturn 2\n" }); };
    expect(await f.beforeRemoval(first.stamp)).toBe(true);
    expect(await f.receipts()).toEqual({ [first.stamp.manifestSha256]: ["superseded", true], [second!.manifestSha256]: ["current", false] });
    f.store.sent();
    expect(await f.beforeRemoval(second!)).toBe(true);
    expect(f.store.sent()).toEqual([FETCHED]);
  }, 120_000);

  it("refuses when the new save of the other server is damaged in the store, although the old one was read in full", async () => {
    const f = await fixture(), first = await takeOverAndSave(f.db, f.binding, "turn 1\n");
    expect(await f.beforeRemoval(first.stamp)).toBe(true);
    // A faulty store: it checked the bytes, reports their sum, and keeps others.
    f.store.damageStored = bytes => { const copy = Buffer.from(bytes); copy[0]! ^= 1; return copy; };
    const second = await f.otherServer<NativeHarnessBackupStamp>({ takeOverAndSave: "turn 1\nturn 2\n" });
    await expect(f.beforeRemoval(second)).rejects.toThrow("native_harness_storage_hash_mismatch");
    await expect(f.beforeRemoval(second)).rejects.toThrow("native_harness_storage_hash_mismatch");
  }, 120_000);
});

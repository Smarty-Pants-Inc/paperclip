// test-budget:allow-standalone-db: one database for saved conversations in a store that counts, read by the pass over older ones.
import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql, type SQL } from "drizzle-orm";
import { PgDialect } from "drizzle-orm/pg-core";
import { createDb, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { CHECKED_BUCKET, CheckedObjectStore, flipped } from "../../__tests__/helpers/checked-object-store.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { logger } from "../../middleware/logger.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { countUnreadSaves, openOldSaves, registerSavedConversationReading } from "./saved-conversation-reading.fork.js";

const HOUR = 3_600_000;

describeEmbeddedPostgres("saved conversations that nobody has opened for a day", () => {
  const environment = nativeRestartFixture(), stores: CheckedObjectStore[] = [];
  const connect = () => createDb(environment.current.temporary.connectionString);
  afterEach(async () => {
    for (const store of stores.splice(0)) await store.stop();
    await connect().delete(nativeHarnessBackups);
    vi.unstubAllEnvs(); vi.restoreAllMocks();
  });

  async function fixture() {
    const store = new CheckedObjectStore();
    stores.push(store);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture");
    const storage = await store.start();
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3"); vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", store.endpoint); vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", CHECKED_BUCKET);
    const { runtimeRoot, companyId, successor } = environment.current, db = connect();
    const row = async (id: string) => (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, id)))[0]!;
    const conversation = async () => {
      const { runId, issueId } = await environment.seedRun(randomUUID()), scopeDigest = randomBytes(32).toString("hex"), root = join(runtimeRoot, randomUUID(), "current");
      await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
        leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
      const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
      await mkdir(join(root, "runner"), { recursive: true });
      /** Its next save, made so many hours ago. */
      return async (hours: number) => {
        await writeFile(join(root, "runner", "session.jsonl"), randomBytes(20_000));
        await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId: randomUUID(), runnerInstanceId: randomUUID(),
          completedAt: new Date().toISOString(), sourceProviderLeaseId: randomUUID(), revision: randomUUID() }));
        await persistNativeHarnessBackup({ db, owner, storage, root, scopeDigest });
        const [current] = await db.execute<{ id: string }>(sql`select id from native_harness_backups where scope_digest = ${scopeDigest} and status = 'current'`), id = current!.id;
        await db.update(nativeHarnessBackups).set({ createdAt: new Date(Date.now() - hours * HOUR) }).where(eq(nativeHarnessBackups.id, id));
        const key = store.log.filter(entry => entry.request.startsWith("PUT")).at(-1)!.key;
        store.sent(); store.log.length = 0;
        return { id, issueId, key, object: store.objects.get(key)! };
      };
    };
    const save = async (hours: number) => (await conversation())(hours);
    const fetched = () => store.log.splice(0).filter(entry => entry.request === "GET").map(entry => entry.key);
    /** What a removal of its sandbox asks. */
    const beforeRemoval = async (id: string) => {
      const { scopeDigest, manifestSha256 } = await row(id);
      return verifyDurableNativeHarnessBackup({ db, storage, companyId, scopeDigest, manifestSha256, beforeRemoval: true });
    };
    const errors = vi.spyOn(logger, "error").mockImplementation(() => undefined);
    const told = () => errors.mock.calls.splice(0).map(([about, text]) => ({ ...(about as object), text }));
    return { db, store, row, conversation, save, fetched, beforeRemoval, told };
  }
  const at = (hours: number) => new Date(Date.now() + hours * HOUR);

  it("opens a save once, a day after it was made, and a removal need not fetch it again", async () => {
    const f = await fixture(), save = await f.save(0);
    expect(await openOldSaves(f.db, { now: at(23.9) })).toMatchObject({ opened: 0, olderThanADay: 0 });
    expect(f.fetched()).toEqual([]);
    expect(await openOldSaves(f.db, { now: at(24.1) })).toEqual({ opened: 1, notOpened: 0, storeAnswered: true, olderThanADay: 0, olderThanTwoDays: 0 });
    expect(f.fetched()).toEqual([save.key]);
    expect((await f.row(save.id)).reference).toHaveProperty("fullRead.versionId", save.object.version);
    expect(await openOldSaves(f.db, { now: at(200) })).toMatchObject({ opened: 0 });
    expect(await f.beforeRemoval(save.id)).toBe(true);
    expect(f.fetched()).toEqual([]);
  });

  it("reads only the last save of a conversation, the oldest first, a few in each pass, and says how many wait", async () => {
    const f = await fixture(), goesOn = await f.conversation();
    await goesOn(90); // The next one took its place.
    const saves = [await goesOn(30), await f.save(50), await f.save(26), await f.save(70), await f.save(2)], [thirty, fifty, twentySix, seventy] = saves.map(save => save.key);
    expect(await countUnreadSaves(f.db)).toEqual({ olderThanADay: 4, olderThanTwoDays: 2 });
    expect(await openOldSaves(f.db, { saves: 2 })).toMatchObject({ opened: 2, olderThanADay: 2, olderThanTwoDays: 0 });
    expect(f.fetched()).toEqual([seventy, fifty]);
    expect(await openOldSaves(f.db, { saves: 20 })).toMatchObject({ opened: 2, olderThanADay: 0 });
    expect(f.fetched()).toEqual([thirty, twentySix]);
    expect(f.told()).toEqual([]);
  });

  it("names the task of a save that doesn't open, goes on with the others and tries again later", async () => {
    const f = await fixture(), goesOn = await f.conversation(), bad = await goesOn(40), missing = await f.save(35), good = await f.save(30), whole = bad.object.bytes;
    bad.object.bytes = flipped(whole); f.store.objects.delete(missing.key);
    expect(await openOldSaves(f.db)).toMatchObject({ opened: 1, notOpened: 2, storeAnswered: true, olderThanADay: 2 });
    expect(f.told()).toEqual([expect.objectContaining({ taskId: bad.issueId, backupId: bad.id, reason: "native_harness_storage_hash_mismatch", text: expect.stringContaining("needs an operator") }),
      expect.objectContaining({ taskId: missing.issueId, backupId: missing.id })]);
    f.fetched();
    // Not again in the same hour. After it: still bad, and told again; the other one is back.
    expect(await openOldSaves(f.db, { now: at(0.9) })).toMatchObject({ opened: 0, notOpened: 0 });
    f.store.objects.set(missing.key, missing.object);
    expect(await openOldSaves(f.db, { now: at(1.1) })).toMatchObject({ opened: 1, notOpened: 1 });
    expect(f.told()).toEqual([expect.objectContaining({ taskId: bad.issueId, tries: 2 })]);
    await expect(f.beforeRemoval(bad.id)).rejects.toThrow("native_harness_storage_hash_mismatch");
    // The next save of that conversation heals it.
    await goesOn(0);
    expect(await countUnreadSaves(f.db)).toEqual({ olderThanADay: 0, olderThanTwoDays: 0 });
    expect((await f.row(good.id)).reference).toHaveProperty("fullRead");
  });

  it("opens a save by what is inside, not only by the sum of the sealed file", async () => {
    const f = await fixture(), save = await f.save(30);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex")); // Another server's key.
    expect(await openOldSaves(f.db)).toMatchObject({ opened: 0, notOpened: 1 });
    expect(f.told()).toEqual([expect.objectContaining({ taskId: save.issueId })]);
    expect((await f.row(save.id)).reference).not.toHaveProperty("fullRead");
  });

  it("blames no save when the store as a whole refuses, and reads them later", async () => {
    const f = await fixture();
    await f.save(40); await f.save(30);
    f.store.refuses = request => request.startsWith("GET");
    expect(await openOldSaves(f.db)).toEqual({ opened: 0, notOpened: 0, storeAnswered: false, olderThanADay: 2, olderThanTwoDays: 0 });
    expect(f.fetched()).toHaveLength(1);
    expect(f.told()).toEqual([]);
    f.store.refuses = null;
    expect(await openOldSaves(f.db, { now: at(1.1) })).toMatchObject({ opened: 2, olderThanADay: 0 });
  });

  it("works for a login that may read, but may not ask for a version (s3:GetObjectVersion)", async () => {
    const f = await fixture(), before = await f.save(30);
    f.store.refuses = request => request.includes("version");
    // Made without the right: fetched at once, as before all this. Nothing is left to read.
    const without = await f.conversation();
    const made = await without(30);
    expect((await f.row(made.id)).reference).not.toHaveProperty("storeCheck");
    expect(await countUnreadSaves(f.db)).toEqual({ olderThanADay: 1, olderThanTwoDays: 0 });
    // Made while the right was there, read when it is gone.
    expect(await openOldSaves(f.db)).toMatchObject({ opened: 1, notOpened: 0, storeAnswered: true, olderThanADay: 0 });
    expect(f.fetched()).toEqual([before.key]);
    expect(f.told()).toEqual([]);
  });

  it("fetches each save once when two servers read at the same moment", async () => {
    const f = await fixture(), saves = [];
    for (let hours = 30; hours < 38; hours += 1) saves.push((await f.save(hours)).key);
    const [one, two] = await Promise.all([openOldSaves(connect()), openOldSaves(connect())]);
    expect(one.opened + two.opened).toBe(8);
    expect(f.fetched().sort()).toEqual(saves.sort());
  });

  it("is done by the server's own background work", async () => {
    const f = await fixture(), save = await f.save(25);
    const coordinator = createDeliveryWorkCoordinator({ owner: f.db, canRun: () => true, onError: error => { throw error; } });
    try {
      const work = registerSavedConversationReading(f.db, coordinator, () => true);
      await work.ready;
      await expect.poll(async () => (await f.row(save.id)).reference, { timeout: 10_000 }).toHaveProperty("fullRead");
    } finally { await coordinator.stop(); }
    expect(f.fetched()).toEqual([save.key]);
  });

  /** A server's background work: when it looks next, and how often it asked the database. */
  function server(db: ReturnType<typeof connect>, crossProcessQueues = false) {
    const asked = vi.spyOn(db, "execute"), coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, crossProcessQueues, onError: error => { throw error; } });
    let next: (() => number | null) | undefined;
    const work = registerSavedConversationReading(db, { ...coordinator, register: (queue, task) => { next = task.nextRunAt; return coordinator.register(queue, task); } }, () => true, 20);
    const about = (call: unknown[]) => new PgDialect().sqlToQuery(call[0] as SQL).sql;
    return { work, coordinator, next: () => next!(), questions: () => asked.mock.calls.map(about).filter(text => text.includes("native_harness_backups") && text.includes("storeCheck")).length };
  }

  it("asks the database once when the server starts, and then only when a save is due", async () => {
    const f = await fixture(), one = server(f.db);
    try {
      await one.work.ready;
      expect({ questions: one.questions(), next: one.next() }).toEqual({ questions: 1, next: null });
      // A save books its own reading. No question is needed for that, and a later save changes nothing.
      const saved = Date.now(), first = await f.save(0);
      await expect.poll(() => (one.next() ?? 0) - saved, { timeout: 10_000 }).toBeGreaterThanOrEqual(24 * HOUR);
      const booked = one.next()!;
      expect(booked - Date.now()).toBeLessThanOrEqual(24 * HOUR);
      const second = await f.save(0);
      one.work.wake();
      await new Promise(resolve => setTimeout(resolve, 500));
      expect({ questions: one.questions(), next: one.next(), fetched: f.fetched() }).toEqual({ questions: 1, next: booked, fetched: [] });
      // When the hour of a booking comes, every save that is due is opened, and then there is nothing to look for again.
      await f.db.update(nativeHarnessBackups).set({ createdAt: new Date(Date.now() - 25 * HOUR) });
      await f.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.savedConversationReading, new Date().toISOString()));
      await expect.poll(async () => (await f.row(second.id)).reference, { timeout: 10_000 }).toHaveProperty("fullRead");
      await expect.poll(one.next, { timeout: 10_000 }).toBeNull();
      expect(f.fetched().sort()).toEqual([first.key, second.key].sort());
    } finally { await one.coordinator.stop(); }
  });

  it("books it on every server, so the one that made the save may be gone by then", async () => {
    const f = await fixture(), directDatabaseUrl = environment.current.temporary.connectionString;
    const servers = [f.db, connect()].map(db => { const each = server(db, true); return { ...each, signals: deploymentNotifications(db, each.coordinator, { directDatabaseUrl }) }; });
    try {
      await Promise.all(servers.flatMap(each => [each.work.ready, each.signals.ready()]));
      await new Promise(resolve => setTimeout(resolve, 500));
      expect(servers.map(each => each.next())).toEqual([null, null]);
      const before = servers.map(each => each.questions());
      await f.save(0);
      await expect.poll(() => servers.map(each => (each.next() ?? 0) > Date.now() + 23 * HOUR), { timeout: 10_000 }).toEqual([true, true]);
      expect(servers.map(each => each.questions())).toEqual(before);
    } finally { for (const each of servers) { await each.signals.stop(); await each.coordinator.stop(); } }
  });
});

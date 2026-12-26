// Fork: a restore never puts an older save of a session over a later one: not over one that lands while it is downloading,
// and not over one that only this server has.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { Readable } from "node:stream";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";

const SESSION = join("runner", "session.jsonl");

describeEmbeddedPostgres("a restore while the session is saved again", () => {
  const environment = nativeRestartFixture();
  let scratch: string;
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    // Working files of a save and of a restore go here, so that a leftover shows.
    scratch = join(environment.current.runtimeRoot, randomUUID());
    await mkdir(scratch);
    vi.stubEnv("TMPDIR", scratch);
  });
  afterEach(() => vi.unstubAllEnvs());

  /** One task with one session, its store, and the folder in which a server keeps its own copy. */
  async function session() {
    const seeded = await environment.seedRun(randomUUID());
    const { db, issueId } = seeded, { runtimeRoot, companyId, agentId, successor } = environment.current;
    const home = join(runtimeRoot, randomUUID()), backupRoot = join(home, "failover-backups");
    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex"), normalizedSessionId = randomUUID(), runnerInstanceId = randomUUID();
    const storage = createStorageService(createLocalDiskStorageProvider(join(home, "objects")));
    let turns = 0;
    /** The task's next run works one turn and saves the session. */
    async function turn(target: StorageService = storage, { completedAt = new Date(), of = normalizedSessionId, unstored = false } = {}) {
      const number = ++turns, runId = number === 1 ? seeded.runId : randomUUID();
      if (number > 1) {
        await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
          nativeIssueId: issueId, invocationSource: "assignment" });
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      }
      await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, leaseOwner: "backup-writer",
        leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
      const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
      const root = join(backupRoot, `.pending-${randomUUID()}`);
      await mkdir(join(root, "runner"), { recursive: true });
      // More than one read of the stored object, so that a download has a middle.
      const words = `turn ${number}\n${randomBytes(150_000).toString("hex")}\n`;
      await writeFile(join(root, SESSION), words, { mode: 0o600 });
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId: of,
        runnerInstanceId, sourceProviderLeaseId: "box", completedAt: completedAt.toISOString(), directories: [{ name: "runner", bytes: words.length,
          sha256: `sha256:${createHash("sha256").update(`file:session.jsonl:${0o600}:${words.length}\0${words}`).digest("hex")}` }] }));
      const save = persistNativeHarnessBackup({ db, owner, storage: unstored ? { ...target, putFile: async () => { throw new Error("the store refused"); } } : target,
        root, scopeDigest });
      if (unstored) await expect(save).rejects.toThrow("the store refused"); else await save;
      /** What the server that saved does next: the saved folder becomes its own copy. */
      return { keep: () => publishNativeHarnessBackup({ db, companyId, scopeDigest, backupRoot, pendingRoot: root }),
        leave: () => rm(root, { recursive: true }) };
    }
    const downloads: string[] = [];
    /** The start of a run: it restores, and `during` runs in the middle of each download. */
    const restore = (during: (download: number) => Promise<unknown> = async () => {}, signal?: AbortSignal, replaceLocal?: boolean) => restoreDurableNativeHarnessBackup({
      db, companyId, scopeDigest, backupRoot, signal, replaceLocal, storage: { ...storage, async getObject(...request) {
        const object = await storage.getObject(...request);
        const download = downloads.push(request[1]);
        return { ...object, stream: Readable.from((async function* () {
          let middle = true;
          for await (const chunk of object.stream) {
            yield chunk;
            if (middle) { middle = false; await during(download); }
          }
        })()) };
      } } });
    const here = async () => (await readFile(join(backupRoot, "current", SESSION), "utf8").catch(() => "nothing")).split("\n")[0];
    const locks = async (granted: boolean) => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks
      where locktype = 'advisory' and granted = ${granted} and database = (select oid from pg_database where datname = current_database())`))[0]!.n;
    /** No half-made copy beside the server's own, and no working files. */
    const leftovers = async () => [...(await readdir(backupRoot)).filter(name => name !== "current"), ...await readdir(scratch)];
    return { db, companyId, scopeDigest, storage, backupRoot, turn, restore, downloads, here, locks, leftovers };
  }

  it("fetches the later save that another server made", async () => {
    const s = await session();
    await (await s.turn()).leave();
    expect(await s.restore(async download => { if (download === 1) await (await s.turn()).leave(); })).toBe(true);
    expect(await s.here()).toBe("turn 2");
    expect(new Set(s.downloads).size).toBe(2);
    expect(s.downloads).toHaveLength(2);
    expect(await s.leftovers()).toEqual([]);
  });

  it("keeps the later save that this server made, and fetches nothing more", async () => {
    const s = await session();
    await (await s.turn()).leave();
    expect(await s.restore(async () => { await (await s.turn()).keep(); })).toBe(true);
    expect(await s.here()).toBe("turn 2");
    expect(s.downloads).toHaveLength(1);
    expect(await s.leftovers()).toEqual([]);
  });

  it("goes straight to the last of two saves made during one download", async () => {
    const s = await session();
    await (await s.turn()).keep();
    await (await s.turn()).leave();
    expect(await s.restore(async download => {
      if (download === 1) for (let save = 0; save < 2; save++) await (await s.turn()).leave();
    })).toBe(true);
    expect(await s.here()).toBe("turn 4");
    expect(s.downloads).toHaveLength(2);
    expect(await s.leftovers()).toEqual([]);
  });

  it("leaves everything as it was when a Stop comes during the second download", async () => {
    const s = await session(), stop = new AbortController();
    await (await s.turn()).keep();
    await (await s.turn()).leave();
    await expect(s.restore(async download => {
      if (download === 1) await (await s.turn()).leave();
      else stop.abort(new Error("Stopped by a person"));
    }, stop.signal)).rejects.toThrow("The operation was aborted");
    expect(s.downloads).toHaveLength(2);
    expect(await s.here()).toBe("turn 1");
    expect(await s.leftovers()).toEqual([]);
  });

  it("ends by name when every download is overtaken, and puts no older save in place", async () => {
    const s = await session();
    await (await s.turn()).keep();
    await (await s.turn()).leave();
    await expect(s.restore(async () => { await (await s.turn()).leave(); })).rejects.toThrow("native_harness_storage_restore_overtaken");
    expect(s.downloads).toHaveLength(3);
    expect(await s.here()).toBe("turn 1");
    expect(await s.leftovers()).toEqual([]);
  });

  /** A later save that has taken its lock, but can't finish: the test holds its row until `finish`. */
  async function savingNow(s: Awaited<ReturnType<typeof session>>) {
    let finish!: () => void, holder: Promise<unknown> | undefined;
    const finished = new Promise<void>(resolve => { finish = resolve; });
    const save = s.turn({ ...s.storage, async putFile(file) {
      const stored = await s.storage.putFile(file);
      await new Promise<void>((resolve, reject) => {
        holder = s.db.transaction(async tx => {
          await tx.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.scopeDigest, s.scopeDigest),
            eq(nativeHarnessBackups.status, "pending"))).for("update");
          resolve();
          await finished;
        });
        holder.catch(reject);
      });
      return stored;
    } });
    save.catch(() => undefined);
    await waitForCondition("the save to take its lock", async () => await s.locks(true) === 1);
    return { async finish() { finish(); await holder; await (await save).leave(); } };
  }

  it("waits for a save that is about to become the current one", async () => {
    const s = await session();
    await (await s.turn()).leave();
    let saving!: Awaited<ReturnType<typeof savingNow>>;
    const restored = s.restore(async download => { if (download === 1) saving = await savingNow(s); });
    await Promise.race([restored, waitForCondition("the restore to wait for the save", async () => await s.locks(false) === 1)]);
    expect(await s.here()).toBe("nothing");
    await saving.finish();
    expect(await restored).toBe(true);
    expect(await s.here()).toBe("turn 2");
    expect(await s.leftovers()).toEqual([]);
  });

  it("doesn't let a Stop wait for that save, and puts nothing in place afterwards", async () => {
    const s = await session(), stop = new AbortController();
    await (await s.turn()).leave();
    let saving!: Awaited<ReturnType<typeof savingNow>>;
    const restored = s.restore(async () => { saving = await savingNow(s); }, stop.signal);
    await Promise.race([restored, waitForCondition("the restore to wait for the save", async () => await s.locks(false) === 1)]);
    stop.abort(new Error("Stopped by a person"));
    await expect(restored).rejects.toThrow("Stopped by a person");
    expect(await s.locks(true)).toBe(1);
    await saving.finish();
    await waitForCondition("every lock to be free", async () => await s.locks(true) + await s.locks(false) === 0);
    expect(await s.here()).toBe("nothing");
    expect(await s.leftovers()).toEqual([]);
  });

  const later = () => new Date(Date.now() + 1_000);

  it("keeps this server's own later save that never got into the store", async () => {
    const s = await session();
    await (await s.turn()).leave();
    await (await s.turn(undefined, { completedAt: later(), unstored: true })).keep();
    const copy = await readFile(join(s.backupRoot, "current", "manifest.json"));
    expect(await s.restore()).toBe(true);
    expect(await s.here()).toBe("turn 2");
    expect((await readFile(join(s.backupRoot, "current", "manifest.json"))).equals(copy)).toBe(true);
    expect(await s.leftovers()).toEqual([]);
  });

  it("gives that save up for a still later one that another server stores meanwhile", async () => {
    const s = await session();
    await (await s.turn()).leave();
    await (await s.turn(undefined, { completedAt: later(), unstored: true })).keep();
    expect(await s.restore(async download => {
      if (download === 1) await (await s.turn(undefined, { completedAt: new Date(Date.now() + 2_000) })).leave();
    })).toBe(true);
    expect(await s.here()).toBe("turn 3");
    expect(await s.leftovers()).toEqual([]);
  });

  it.each(["is damaged", "lacks a file", "is earlier", "is another session's", "was in the store before", "is given up by the caller"])(
    "still fetches the stored save when this server's own one %s", async why => {
    const s = await session();
    // A server whose clock runs ahead saved the first turn. The store has had it, so its later time says nothing.
    if (why === "was in the store before") await (await s.turn(undefined, { completedAt: later() })).keep();
    await (await s.turn()).leave();
    const stored = why === "was in the store before" ? "turn 2" : "turn 1";
    if (why !== "was in the store before") await (await s.turn(undefined, { unstored: true, completedAt: why === "is earlier" ? new Date(0) : later(),
      ...(why === "is another session's" ? { of: randomUUID() } : {}) })).keep();
    const words = join(s.backupRoot, "current", SESSION);
    if (why === "is damaged") await writeFile(words, (await readFile(words, "utf8")).replace("turn 2", "turn X"));
    if (why === "lacks a file") await rm(words);
    expect(await s.restore(undefined, undefined, why === "is given up by the caller")).toBe(true);
    expect(await s.here()).toBe(stored);
    expect(await s.leftovers()).toEqual([]);
  });
});

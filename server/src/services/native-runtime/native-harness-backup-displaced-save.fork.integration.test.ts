// Fork-only: what may happen to a local saved session when another copy takes its slot, or when a restore is refused.
import { createHash, randomUUID } from "node:crypto";
import { chmod, cp, mkdir, readFile, readdir, stat, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { publishNativeHarnessBackup } from "./native-harness-backup-publication.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { receiveObject, reference } from "./native-harness-object.js";

const DAY = 86_400_000;

describeEmbeddedPostgres("displaced and refused saved sessions", () => {
  const environment = nativeRestartFixture();
  const owned: string[] = [];
  afterEach(async () => {
    for (const root of owned.splice(0)) await removeNativeHarnessBackup(root);
    vi.unstubAllEnvs();
  });

  async function fixture() {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "51".repeat(32));
    const f = await environment.seedRun(randomUUID());
    const { companyId, runtimeRoot, successor } = environment.current;
    await f.db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: "backup-writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, f.runId));
    const owner = await nativeHarnessBackupOwner(f.db, { companyId, issueId: f.issueId, runId: f.runId, bootId: successor.bootId });
    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    const stateBase = join(runtimeRoot, randomUUID()), home = join(stateBase, scopeDigest), backupRoot = join(home, "failover-backups");
    owned.push(stateBase);
    await mkdir(backupRoot, { recursive: true, mode: 0o700 });
    const storage = createStorageService(createLocalDiskStorageProvider(join(stateBase, "objects")));
    const identity = { normalizedSessionId: randomUUID(), providerSessionId: randomUUID() };
    /** One complete save with this turn as its history. */
    const save = async (root: string, turn: string) => {
      await mkdir(join(root, "codex", "sessions"), { recursive: true, mode: 0o700 });
      await mkdir(join(root, "runner"));
      await writeFile(join(root, "codex", "sessions", "history.json"), JSON.stringify({ turn }), { mode: 0o600 });
      await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId: f.runId, lifecycle: "suspended" }), { mode: 0o600 });
      await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", ...identity, turn }), { mode: 0o600 });
      await chmod(join(root, "codex", "sessions"), 0o500);
      return root;
    };
    const persist = (root: string) => persistNativeHarnessBackup({ db: f.db, owner, storage, scopeDigest, root });
    const publish = (pendingRoot: string, extra: { backupRoot?: string; stamp?: () => Promise<void> } = {}) => {
      const input = { db: f.db, storage, companyId, scopeDigest, backupRoot, pendingRoot, ...extra };
      return publishNativeHarnessBackup(input);
    };
    const restore = (replaceLocal = false) => restoreDurableNativeHarnessBackup({ db: f.db, storage, companyId, scopeDigest, backupRoot, replaceLocal });
    const rows = () => f.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, scopeDigest))
      .orderBy(nativeHarnessBackups.createdAt);
    /** The turns held by each quarantined copy, wherever below the session root a quarantine is. */
    const quarantined = async () => {
      const turns: string[] = [];
      const visit = async (root: string, inside: boolean): Promise<void> => {
        for (const entry of await readdir(root, { withFileTypes: true }).catch(() => [])) {
          const path = join(root, entry.name);
          if (entry.isDirectory()) await visit(path, inside || entry.name === "quarantine");
          else if (inside && entry.name === "history.json") turns.push(JSON.parse(await readFile(path, "utf8")).turn);
        }
      };
      await visit(home, false);
      return turns.sort();
    };
    const sweep = (days: number) => nativeHarnessBackupExpirationService(f.db, { storage, stateBase, duty: "evidence",
      isSessionBusy: () => false, now: new Date(Date.now() + days * DAY) }).tick();
    const turnAt = async (root: string) => JSON.parse(await readFile(join(root, "codex", "sessions", "history.json"), "utf8")).turn;
    return { ...f, companyId, scopeDigest, stateBase, home, backupRoot, current: join(backupRoot, "current"), storage,
      save, persist, publish, restore, rows, quarantined, sweep, turnAt };
  }

  it("keeps a local slot with un-stored turns and the live session directory untouched across restore and refusal", async () => {
    const f = await fixture();
    await f.persist(await f.save(f.current, "stored"));
    await removeNativeHarnessBackup(f.current);
    // New local turns that never reached the durable store.
    await f.save(f.current, "not-yet-in-store");
    const localManifest = await readFile(join(f.current, "manifest.json"), "utf8");
    // The live session directory, outside failover-backups.
    const liveFile = join(f.home, "runner", "live-state.json");
    await mkdir(join(f.home, "runner"), { mode: 0o700 });
    await writeFile(liveFile, JSON.stringify({ live: true }), { mode: 0o600 });

    // A refusal after the store copy was unpacked keeps that copy; the local slot and the live directory stay.
    const [stored] = await f.rows();
    const other = `sha256:${"f".repeat(64)}`;
    await f.db.update(nativeHarnessBackups).set({ manifestSha256: other,
      reference: sql`jsonb_set(${nativeHarnessBackups.reference}, '{manifestSha256}', to_jsonb(${other}::text))` })
      .where(eq(nativeHarnessBackups.id, stored!.id));
    await expect(f.restore(true)).rejects.toThrow("manifest_mismatch");
    expect(await f.turnAt(f.current)).toBe("not-yet-in-store");
    expect(await readFile(join(f.current, "manifest.json"), "utf8")).toBe(localManifest);
    expect(await f.quarantined()).toEqual(["stored"]);

    // A later successful restore installs the store copy and keeps the displaced local turns.
    await f.db.update(nativeHarnessBackups).set({ manifestSha256: stored!.manifestSha256, reference: stored!.reference })
      .where(eq(nativeHarnessBackups.id, stored!.id));
    expect(await f.restore(true)).toBe(true);
    expect(await f.turnAt(f.current)).toBe("stored");
    expect(await f.quarantined()).toEqual(["not-yet-in-store", "stored"]);
    expect(await readFile(liveFile, "utf8")).toBe(JSON.stringify({ live: true }));
  });

  it("removes each ordinary historical save that its own stored version proves", async () => {
    const f = await fixture();
    for (const turn of ["one", "two", "three", "four"]) {
      const pending = await f.save(join(f.backupRoot, `.pending-${randomUUID()}`), turn);
      await f.persist(pending);
      await f.publish(pending);
      expect(await f.turnAt(f.current)).toBe(turn);
    }
    expect((await f.rows()).map(row => row.status)).toEqual(["superseded", "superseded", "superseded", "current"]);
    expect(await f.quarantined()).toEqual([]);
    expect(await readdir(f.backupRoot)).toEqual(["current"]);
  });

  it("does not take an equal manifest as proof of equal bytes", async () => {
    const f = await fixture();
    await f.persist(await f.save(f.current, "aaaa"));
    const history = join(f.current, "codex", "sessions", "history.json");
    // The same manifest and the same size, but a turn the store does not hold.
    await writeFile(history, JSON.stringify({ turn: "bbbb" }));
    expect(await f.restore(true)).toBe(true);
    expect(await f.turnAt(f.current)).toBe("aaaa");
    expect(await f.quarantined()).toEqual(["bbbb"]);
  });

  it("keeps an unlisted extra file and a lost mode as differences from the stored version", async () => {
    const f = await fixture();
    await f.persist(await f.save(f.current, "saved"));
    await writeFile(join(f.current, "unlisted.txt"), "only here");
    expect(await f.restore(true)).toBe(true);
    await chmod(join(f.current, "codex", "sessions", "history.json"), 0o640);
    expect(await f.restore(true)).toBe(true);
    expect(await f.quarantined()).toEqual(["saved", "saved"]);
    expect((await stat(join(f.current, "codex", "sessions", "history.json"))).mode & 0o777).toBe(0o600);
  });

  it("keeps a published save whose lease stamp failed when the store never received it", async () => {
    const f = await fixture();
    await f.persist(await f.save(f.current, "predecessor"));
    const pending = await f.save(join(f.backupRoot, ".pending"), "never-stored");
    await expect(f.publish(pending, { stamp: async () => { throw new Error("stamp rejected"); } })).rejects.toThrow("stamp rejected");
    expect(await f.turnAt(f.current)).toBe("predecessor");
    expect(await f.quarantined()).toEqual(["never-stored"]);
  });

  it("does not accept a pending, abandoned or retired row, or a missing object, as the stored version", async () => {
    const f = await fixture();
    for (const status of ["pending", "abandoned", "retired", "missing object"]) {
      await f.persist(await f.save(join(f.stateBase, status), status));
      await cp(join(f.stateBase, status), f.current, { recursive: true, preserveTimestamps: true });
      const row = (await f.rows()).find(candidate => candidate.status === "current")!;
      if (status === "missing object") await f.storage.deleteObject(f.companyId, reference(row).objectKey);
      else await f.db.update(nativeHarnessBackups).set({ status }).where(eq(nativeHarnessBackups.id, row.id));
      const pending = await f.save(join(f.backupRoot, ".pending"), "next");
      await f.persist(pending);
      await f.publish(pending);
      expect(await f.quarantined()).toContain(status);
      await removeNativeHarnessBackup(f.current);
    }
  });

  it("keeps the same refused copy once, however many times it is refused", async () => {
    const f = await fixture();
    await f.persist(await f.save(join(f.stateBase, "source"), "refused"));
    const other = `sha256:${"e".repeat(64)}`;
    await f.db.update(nativeHarnessBackups).set({ manifestSha256: other,
      reference: sql`jsonb_set(${nativeHarnessBackups.reference}, '{manifestSha256}', to_jsonb(${other}::text))` })
      .where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
    for (let attempt = 0; attempt < 3; attempt++) await expect(f.restore()).rejects.toThrow("manifest_mismatch");
    expect(await f.quarantined()).toEqual(["refused"]);
    expect(await readdir(f.backupRoot)).toEqual(["quarantine"]);
  });

  it("keeps an unproven private warm copy outside the warm slot that a settled close removes", async () => {
    const f = await fixture();
    const warm = join(f.backupRoot, "warm");
    await f.save(join(warm, "current"), "warm-turn");
    const pending = await f.save(join(warm, ".pending"), "next");
    await f.persist(pending);
    await f.publish(pending, { backupRoot: warm });
    await removeNativeHarnessBackup(warm);
    expect(await f.quarantined()).toEqual(["warm-turn"]);
  });

  it("sweeps a quarantined save only after its age and its own stored version are both proven", async () => {
    const f = await fixture();
    await f.persist(await f.save(f.current, "first"));
    await removeNativeHarnessBackup(f.current);
    await f.save(f.current, "late");
    const copy = join(f.stateBase, "late-copy");
    await cp(f.current, copy, { recursive: true, preserveTimestamps: true });
    expect(await f.restore(true)).toBe(true);
    expect(await f.quarantined()).toEqual(["late"]);
    expect((await f.sweep(1)).evidenceRemoved).toBe(0);
    // Old, and the store does not hold it: kept and reported.
    expect.soft(await f.sweep(8)).toMatchObject({ evidenceRemoved: 0, failed: 0, skipped: { unproven_evidence: 1 } });
    expect(await f.quarantined()).toEqual(["late"]);
    // Its exact bytes reach the store later. The row is from a release that kept no content digest.
    await f.persist(copy);
    const row = (await f.rows()).find(candidate => candidate.status === "current")!;
    const material = (key: Record<string, unknown>) => createLocalEncryptedCipher("write").encrypt(JSON.stringify(key));
    const key = JSON.parse(createLocalEncryptedCipher("read").decrypt(reference(row).material as never));
    delete key.plaintext.contentSha256;
    await f.db.update(nativeHarnessBackups).set({ reference: { ...row.reference, material: material(key) } }).where(eq(nativeHarnessBackups.id, row.id));
    expect((await f.sweep(1)).evidenceRemoved).toBe(0);
    expect.soft(await f.sweep(8)).toMatchObject({ evidenceRemoved: 1, failed: 0 });
    expect.soft(await f.quarantined()).toEqual([]);
    expect(await f.turnAt(f.current)).toBe("first");
  });

  it("sweeps every quarantined save across small budgets and never retires state that still holds an unproven one", async () => {
    const f = await fixture();
    await f.persist(await f.save(f.current, "stored"));
    for (const turn of ["a", "b", "c"]) {
      await removeNativeHarnessBackup(f.current);
      await f.save(f.current, turn);
      expect(await f.restore(true)).toBe(true);
    }
    expect(await f.quarantined()).toEqual(["a", "b", "c"]);
    const retired = join(f.home, "continuity-breaks", `${Date.now() - 1000}-${randomUUID()}`);
    await mkdir(retired, { recursive: true });
    await cp(f.backupRoot, join(retired, "failover-backups"), { recursive: true, preserveTimestamps: true });
    const service = nativeHarnessBackupExpirationService(f.db, { storage: f.storage, stateBase: f.stateBase, duty: "evidence",
      isSessionBusy: () => false, now: new Date(Date.now() + 8 * DAY), maxEntries: 2 });
    let unproven = 0, passes = 0;
    for (let truncated = true; truncated && passes < 20; passes++) {
      const result = await service.tick();
      truncated = result.truncated; unproven += result.skipped.unproven_evidence ?? 0;
      expect(result.failed).toBe(0);
    }
    expect.soft(passes).toBeLessThan(20);
    // Three in place, and at least one that holds the whole retired session back.
    expect.soft(unproven).toBeGreaterThanOrEqual(4);
    expect(await f.quarantined()).toEqual(["a", "a", "b", "b", "c", "c"]);
  });

  it("names a failed upload abandoned at the next save, and keeps its row and bytes", async () => {
    const f = await fixture();
    const root = await f.save(f.current, "upload");
    const get = vi.spyOn(f.storage, "getObject").mockRejectedValue(new Error("read-back lost"));
    await expect(f.persist(root)).rejects.toThrow("read-back lost");
    get.mockRestore();
    const [failed] = await f.rows();
    await receiveObject(await f.storage.getObject(f.companyId, reference(failed!).objectKey), reference(failed!));
    await f.persist(root);
    const rows = await f.rows();
    expect(rows).toHaveLength(2);
    expect.soft(rows.find(row => row.id === failed!.id)!.status).toBe("abandoned");
    expect(rows.find(row => row.id === failed!.id)).toMatchObject({ reference: failed!.reference, manifestSha256: failed!.manifestSha256 });
    expect(rows.find(row => row.id !== failed!.id)!.status).toBe("current");
    expect(basename(dirname(root))).toBe("failover-backups");
  });

  it("refuses a late writer whose upload was fenced as abandoned", async () => {
    const f = await fixture();
    const root = await f.save(f.current, "late");
    const get = f.storage.getObject.bind(f.storage);
    vi.spyOn(f.storage, "getObject").mockImplementationOnce(async (...args) => {
      await f.db.update(nativeHarnessBackups).set({ status: "abandoned" }).where(eq(nativeHarnessBackups.scopeDigest, f.scopeDigest));
      return get(...args);
    });
    await expect(f.persist(root)).rejects.toThrow("publication_retired");
    expect((await f.rows()).map(row => row.status)).toEqual(["abandoned"]);
  });
});

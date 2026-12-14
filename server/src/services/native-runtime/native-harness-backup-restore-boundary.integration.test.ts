// Restore keeps its order after the object reader moved to
// native-harness-object.ts for the session export: the key is unwrapped and
// bound before the local cache is consulted, a cache hit never reads the
// store, the decrypted archive is re-read from disk for its plaintext check,
// and a stopped restore publishes nothing.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readFile, stat, writeFile } from "node:fs/promises";
import type * as NodeFs from "node:fs";
import { join } from "node:path";
import { Transform } from "node:stream";
import { eq } from "drizzle-orm";
import { nativeRunFinalizations } from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";

const reads = vi.hoisted(() => ({ hook: null as null | ((path: string, stream: NodeJS.ReadableStream) => NodeJS.ReadableStream) }));
vi.mock("node:fs", async importOriginal => {
  const original = await importOriginal<typeof NodeFs>();
  const createReadStream = ((path: NodeFs.PathLike, options?: unknown) => {
    const stream = original.createReadStream(path, options as never);
    return reads.hook ? reads.hook(String(path), stream) : stream;
  }) as typeof original.createReadStream;
  return { ...original, default: { ...original, createReadStream }, createReadStream };
});

describeEmbeddedPostgres("restore order around the shared object reader", () => {
  const environment = nativeRestartFixture();
  const owned: string[] = [];
  const key = randomBytes(32).toString("base64");
  afterEach(async () => {
    reads.hook = null;
    vi.restoreAllMocks();
    for (const path of owned.splice(0)) await removeNativeHarnessBackup(path);
    vi.unstubAllEnvs();
  });
  async function backup() {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", key);
    const f = await environment.seedRun(randomUUID());
    const { companyId, runtimeRoot, successor } = environment.current;
    await f.db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: "backup-writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, f.runId));
    const owner = await nativeHarnessBackupOwner(f.db, { companyId, issueId: f.issueId, runId: f.runId, bootId: successor.bootId });
    const home = join(runtimeRoot, randomUUID()), root = join(home, "failover-backups", "current");
    owned.push(home);
    await mkdir(join(root, "codex", "sessions"), { recursive: true });
    await mkdir(join(root, "runner"));
    const history = JSON.stringify({ session: randomUUID(), text: "restored history" });
    await writeFile(join(root, "codex", "sessions", "history.json"), history);
    await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId: f.runId, lifecycle: "suspended" }));
    await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", directories: ["codex", "runner"] }));
    const scopeDigest = createHash("sha256").update(randomUUID()).digest("hex");
    const storage = createStorageService(createLocalDiskStorageProvider(join(runtimeRoot, "restore-boundary-objects")));
    await persistNativeHarnessBackup({ db: f.db, storage, owner, scopeDigest, root });
    const backupRoot = join(runtimeRoot, randomUUID(), "failover-backups"); owned.push(backupRoot);
    return { ...f, companyId, storage, scopeDigest, backupRoot, history };
  }

  it("unwraps and binds the key before using a matching local cache", async () => {
    const f = await backup();
    expect(await restoreDurableNativeHarnessBackup(f)).toBe(true);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    await expect(restoreDurableNativeHarnessBackup(f)).rejects.toThrow(/Secret decryption failed/);
  });

  it("answers a matching local cache without reading the store", async () => {
    const f = await backup();
    expect(await restoreDurableNativeHarnessBackup(f)).toBe(true);
    const get = vi.spyOn(f.storage, "getObject").mockRejectedValue(new Error("store read on a cache hit"));
    expect(await restoreDurableNativeHarnessBackup(f)).toBe(true);
    expect(get).not.toHaveBeenCalled();
    expect(await readFile(join(f.backupRoot, "current", "codex", "sessions", "history.json"), "utf8")).toBe(f.history);
  });

  it("checks the plaintext digest by re-reading the decrypted archive from disk and publishes nothing on a mismatch", async () => {
    const f = await backup();
    let corrupted = false;
    reads.hook = (path, stream) => {
      if (corrupted || !path.endsWith("/archive")) return stream;
      corrupted = true;
      let offset = 0;
      return stream.pipe(new Transform({ transform(chunk: Buffer, _encoding, callback) {
        const copy = Buffer.from(chunk);
        if (offset <= 700 && offset + copy.length > 700) copy[700 - offset] ^= 0xff;
        offset += copy.length; callback(null, copy);
      } }));
    };
    await expect(restoreDurableNativeHarnessBackup(f)).rejects.toThrow("native_harness_storage_plaintext_mismatch");
    expect(corrupted).toBe(true);
    await expect(stat(join(f.backupRoot, "current"))).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("fails a restore stopped mid-transfer and publishes nothing", async () => {
    const f = await backup();
    const stop = new AbortController();
    reads.hook = (path, stream) => {
      if (path.endsWith("/encrypted")) stop.abort(new Error("operator stop during restore"));
      return stream;
    };
    await expect(restoreDurableNativeHarnessBackup({ ...f, signal: stop.signal })).rejects.toMatchObject({ name: "AbortError" });
    expect(stop.signal.aborted).toBe(true);
    await expect(stat(join(f.backupRoot, "current"))).rejects.toMatchObject({ code: "ENOENT" });
  });
});

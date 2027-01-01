/**
 * Linux: pnpm --filter @paperclipai/server exec tsx scripts/benchmark-workspace-save-io.ts
 * A real capture, then identical downloads of it. Measure the server from the
 * first download request through verified upload, not the sandbox's own I/O.
 * Keep the loopback multipart store off the tested disk. Needs 6 GiB free
 * in /dev/shm, a disposable PostgreSQL and about 10 GiB of disk.
 */
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { closeRegisteredClients, createDb, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { captureRemoteWorkspaceDirectory } from "../src/services/remote-workspace-snapshot-archive.js";
import { beginWorkspaceSnapshot, uploadWorkspaceSnapshot } from "../src/services/remote-workspace-snapshot-storage.js";
import { admitWorkspaceSave } from "../src/services/workspace-save-admission.js";
import { createS3StorageProvider } from "../src/storage/s3-provider.js";
import { createStorageService } from "../src/storage/service.js";

const folderBytes = 1_300_000_000, files = 84_000;
async function fixture(root: string) {
  const cwd = path.join(root, "folder"), archivePath = path.join(root, "sandbox.pcws");
  await fs.mkdir(cwd);
  const size = Math.floor(folderBytes / files), block = randomBytes(size + 1);
  for (let i = 0; i < files; i++) {
    const dir = path.join(cwd, String(Math.floor(i / 1000)));
    if (!(i % 1000)) await fs.mkdir(dir);
    block.writeUInt32BE(i);
    await fs.writeFile(path.join(dir, String(i)), block.subarray(0, size + Number(i < folderBytes % files)));
  }
  const receipt = await captureRemoteWorkspaceDirectory({ cwd, archivePath });
  return { receipt, archivePath };
}

async function run() {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "workspace-save-io-"));
  process.env.PAPERCLIP_HOME = root;
  process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
  process.env.AWS_ACCESS_KEY_ID = "benchmark"; process.env.AWS_SECRET_ACCESS_KEY = "benchmark"; process.env.AWS_SESSION_TOKEN = "";
  const database = await startEmbeddedPostgresTestDatabase("workspace-save-io-");
  const db = createDb(database.connectionString);
  try {
    const { receipt, archivePath } = await fixture(root);
    console.log(JSON.stringify({ files, folderBytes, archiveBytes: receipt.byteSize, entries: receipt.entries,
      postgres: await db.$client.unsafe("select current_setting('fsync') as fsync, current_setting('synchronous_commit') as sync") }));
    await db.$client.unsafe("create table save_io_probe (id bigint generated always as identity, written_at timestamptz default clock_timestamp())");
    for (const count of [1, 4]) for (const enabled of [false, true]) {
      const bucket = await fs.mkdtemp("/dev/shm/save-io-store-");
      const store = fork(new URL("./benchmark-workspace-snapshot-crypto.ts", import.meta.url), ["--role=store", "--root=" + bucket]);
      const exited = once(store, "exit");
      try {
        const [{ port }] = await Promise.race([once(store, "message"), exited.then(() => { throw new Error("store stopped"); })]);
        const storage = createStorageService(createS3StorageProvider({ bucket: "bucket", region: "us-east-1", forcePathStyle: true,
          endpoint: "http://127.0.0.1:" + port }));
        process.env.PAPERCLIP_LARGE_WORKSPACE_SAVE_CONCURRENCY = enabled ? "1" : "0";
        const dbMs: number[] = [];
        let done = false, active = 0, peak = 0;
        const probe = (async () => {
          while (!done && count > 1) {
            const start = performance.now();
            await db.$client.unsafe("insert into save_io_probe default values");
            dbMs.push(performance.now() - start);
          }
        })();
        const written = process.resourceUsage().fsWrite, started = performance.now();
        const results = await Promise.allSettled(Array.from({ length: count }, async () => {
          const companyId = randomUUID(), workspaceId = randomUUID(), operationId = randomUUID();
          const row = await beginWorkspaceSnapshot(db, { companyId, workspaceId, operationId, generation: 1, epoch: 0 });
          const admission = await admitWorkspaceSave(receipt.byteSize, started);
          const file = path.join(root, operationId);
          peak = Math.max(peak, ++active);
          try {
            await fs.copyFile(archivePath, file);
            const ref = await uploadWorkspaceSnapshot({ db, storage, snapshotId: row.id, companyId, workspaceId, archivePath: file,
              manifestDigest: receipt.manifestDigest, expectedArchive: receipt, streamUpload: enabled, signal: admission?.signal });
            assert.equal(ref.byteSize, receipt.byteSize + 35);
            return { totalMs: Math.round(performance.now() - started), waitMs: admission?.waitMs ?? 0 };
          } finally {
            await fs.rm(file, { force: true });
            active--; admission?.release();
          }
        }));
        const wallMs = Math.round(performance.now() - started);
        // Linux getrusage(RUSAGE_SELF) counts writes in 512-byte units across
        // this process's threads, not the store or database subprocesses.
        const bytesWritten = (process.resourceUsage().fsWrite - written) * 512;
        done = true; await probe;
        dbMs.sort((a, b) => a - b);
        const percentile = (q: number) => dbMs[Math.ceil(dbMs.length * q) - 1]?.toFixed(2);
        const saves = results.map(r => { if (r.status === "rejected") throw r.reason; return r.value; });
        assert.equal(peak, enabled ? 1 : count);
        // Round to disk blocks and allow small metadata writes. A reflink
        // filesystem can account fewer bytes, but never another full copy.
        assert(bytesWritten <= count * (receipt.byteSize * (enabled ? 1 : 2) + 1024 ** 2));
        console.log(JSON.stringify({ count, enabled, peak, wallMs, bytesWritten, saves,
          db: { commits: dbMs.length, p50ms: percentile(.5), p99ms: percentile(.99), maxMs: percentile(1) } }));
      } finally {
        if (store.connected) store.send({ kind: "close" });
        await exited;
        await fs.rm(bucket, { recursive: true, force: true });
      }
    }
  } finally {
    await closeRegisteredClients(database.connectionString);
    await database.cleanup();
    await fs.rm(root, { recursive: true, force: true });
  }
}
await run();

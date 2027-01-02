// test-budget:allow-standalone-db: the key change goes through every table and needs a database of its own.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { companies, createDb, executionWorkspaceSnapshots as snapshots, secretsMasterKeys, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { localEncryptedMasterKeyIds } from "../secrets/local-encrypted-provider.js";
import { sealAgainRound } from "../secrets/master-key-change.fork.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { beginWorkspaceSnapshot, loadWorkspaceSnapshotArchive, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";

// Fork. An import of a work folder can run as a program of its own, beside the servers. It reads the key of an earlier
// upload, looks for the stored file, and only then publishes. A change of the secrets master key can come in between.
let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let root: string;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("snapshot-key-change-", { localOnly: true });
  db = createDb(postgres.connectionString);
  root = await mkdtemp(path.join(tmpdir(), "snapshot-key-change-"));
}, 120_000);
afterAll(async () => {
  vi.unstubAllEnvs();
  await postgres?.cleanup();
  if (root) await rm(root, { recursive: true, force: true });
});

it("publishes an earlier upload with the key as it was encrypted again meanwhile", async () => {
  const older = randomBytes(32).toString("base64"), newer = randomBytes(32).toString("base64");
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", older);
  const storage = createStorageService(createLocalDiskStorageProvider(path.join(root, "objects")));
  const companyId = randomUUID(), workspaceId = randomUUID(), operationId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Made-up", issuePrefix: "SNAP" });
  const { id } = await beginWorkspaceSnapshot(db, { companyId, workspaceId, operationId, runId: null, parentSnapshotId: null, generation: 1, epoch: 1 });
  const content = Buffer.from("made-up work folder"), archivePath = path.join(root, "archive");
  await writeFile(archivePath, content, { mode: 0o600 });
  const upload = { db, storage, companyId, workspaceId, snapshotId: id, archivePath, manifestDigest: createHash("sha256").update(content).digest("hex") };
  await uploadWorkspaceSnapshot(upload);
  // The upload's answer got lost two days ago: the file is there, the record is still waiting.
  await db.update(snapshots).set({ status: "pending", objectKey: null, sha256: null, byteSize: null, key: null, manifestDigest: null,
    createdAt: new Date(Date.now() - 2 * 86_400_000), updatedAt: new Date(Date.now() - 86_400_000) }).where(eq(snapshots.id, id));

  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", newer);
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", older);
  const [writing, before] = localEncryptedMasterKeyIds();
  await db.insert(secretsMasterKeys).values([{ keyId: before!, writingSince: new Date(0) }, { keyId: writing!, writingSince: sql`now()` }]);
  let replaced = 0;
  const between: typeof storage = { ...storage, async headObject(...args) {
    const answer = await storage.headObject(...args);
    if (!replaced) replaced = (await sealAgainRound(db, { quietMinutes: 0, megabytesPerSecond: 0 })).sealedAgain;
    return answer;
  } };
  const saved = await uploadWorkspaceSnapshot({ ...upload, storage: between });
  expect(replaced).toBe(1);

  // The old key has gone.
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_READ_ONLY", "");
  const targetPath = path.join(root, "restored");
  await loadWorkspaceSnapshotArchive({ storage, reference: saved, targetPath, bypassCache: true });
  expect(await readFile(targetPath)).toEqual(content);
});

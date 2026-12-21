import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import { join } from "node:path";
import { Readable } from "node:stream";
import { and, eq, inArray, sql } from "drizzle-orm";
import {
  agentTaskSessions,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { afterEach, expect, it, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { nativeHarnessBackupExpirationService } from "./native-harness-backup-expiration.js";
import { nativeCheckpointRetirement, readNativeCheckpointRetirement } from "./native-runner-checkpoint-retirement.js";
import { compactSettledNativeRunnerCheckpoints } from "./native-runner-checkpoint-compaction.js";

const ARCHIVE_NAMESPACE = "native-runner-checkpoint-archive/v1";
const ARCHIVE_SCHEMA = "paperclip.native-runner-checkpoint-archive.v1";

type StoredRow = { runId: string; part: string; material: string };
type ArchivePart = { part: string; bytes: number; sha256: string };
type Archive = {
  schema: string;
  companyId: string;
  agentId: string;
  issueId: string;
  runId: string;
  nativeSessionId: string;
  exportedAt: string;
  manifest: { partCount: number; totalBytes: number; parts: ArchivePart[] };
  parts: Array<{ part: string; updatedAt: string; material: string }>;
};
type ArchiveProof = {
  runId: string;
  objectKey: string;
  versionId: string | null;
  byteSize: number;
  sha256: string;
  parts: ArchivePart[];
};
type RetirementMaterial = {
  schema?: string;
  archives?: ArchiveProof[];
};

function proofFor(material: unknown, runId: string): ArchiveProof | undefined {
  const value = material as RetirementMaterial | null;
  return Array.isArray(value?.archives) ? value.archives.find(entry => entry.runId === runId) : undefined;
}

async function readStreamBytes(stream: NodeJS.ReadableStream): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as unknown as Uint8Array));
  return Buffer.concat(chunks);
}

function sha256(value: string) {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

describeEmbeddedPostgres("checkpoint archive before checkpoint expiration", () => {
  const environment = nativeRestartFixture();

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
  });

  async function oldSessionFixture() {
    const first = await environment.seedRun(`checkpoint-archive-${randomUUID()}`);
    const db = first.db;
    const companyId = environment.current.companyId;
    const agentId = environment.current.agentId;
    const sessionId = randomUUID();
    const closedAt = new Date(Date.now() - 8 * 86_400_000);
    const runs = [first];
    for (let index = 2; index <= 3; index++) {
      runs.push(await environment.seedRun(`checkpoint-archive-${randomUUID()}`, db));
    }
    for (const run of runs) {
      await db.update(heartbeatRuns).set({
        status: "failed",
        finishedAt: closedAt,
        nativeSessionId: sessionId,
      }).where(eq(heartbeatRuns.id, run.runId));
      await db.update(issues).set({
        status: "done",
        completedAt: closedAt,
        cancelledAt: null,
        executionRunId: null,
      }).where(eq(issues.id, run.issueId));
      await db.update(nativeRunFinalizations).set({
        phase: "terminal_failure",
        leaseOwner: null,
        leaseExpiresAt: null,
        recoveryState: null,
      }).where(eq(nativeRunFinalizations.runId, run.runId));
    }
    await db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.companyId, companyId));
    for (const [runIndex, run] of runs.entries()) {
      await db.insert(nativeRunnerCheckpoints).values([
        {
          companyId,
          issueId: run.issueId,
          runId: run.runId,
          part: "header",
          material: {
            schema: "paperclip.native-runner-checkpoint.v1",
            runIndex,
            marker: `header-bytes-${runIndex}`,
          },
        },
        {
          companyId,
          issueId: run.issueId,
          runId: run.runId,
          part: "records",
          material: {
            runIndex,
            sequence: 1,
            payload: `checkpoint-record-bytes-${runIndex}-1`,
          },
        },
        {
          companyId,
          issueId: run.issueId,
          runId: run.runId,
          part: "state",
          material: {
            runIndex,
            nested: { bytes: `checkpoint-state-bytes-${runIndex}`, values: [1, 2, 3] },
          },
        },
      ]);
    }
    const storageRoot = join(environment.current.runtimeRoot, `checkpoint-objects-${randomUUID()}`);
    const storage = createStorageService(createLocalDiskStorageProvider(storageRoot));
    const originalRows = await readRows(db, runs.map(run => run.runId));
    return {
      db,
      companyId,
      agentId,
      sessionId,
      closedAt,
      runs,
      storage,
      storageRoot,
      originalRows,
    };
  }

  async function readRows(
    db: Awaited<ReturnType<typeof environment.seedRun>>["db"],
    runIds: string[],
  ): Promise<StoredRow[]> {
    if (runIds.length === 0) return [];
    const rows = await db.select({
      runId: nativeRunnerCheckpoints.runId,
      part: nativeRunnerCheckpoints.part,
      material: sql<string>`${nativeRunnerCheckpoints.material}::text`,
    }).from(nativeRunnerCheckpoints).where(inArray(nativeRunnerCheckpoints.runId, runIds));
    return rows.map(row => ({ runId: row.runId, part: row.part, material: row.material }))
      .sort((left, right) => left.runId.localeCompare(right.runId) || left.part.localeCompare(right.part));
  }

  async function readArchiveObjects(f: Awaited<ReturnType<typeof oldSessionFixture>>) {
    const root = join(f.storageRoot, f.companyId, ARCHIVE_NAMESPACE, f.sessionId);
    const archives: Array<{ key: string; runId: string; archive: Archive; bytes: Buffer }> = [];
    for (const run of f.runs) {
      const directory = join(root, run.runId);
      const names = await fs.readdir(directory).catch((error: NodeJS.ErrnoException) => {
        if (error.code === "ENOENT") return [] as string[];
        throw error;
      });
      for (const name of names.filter(entry => entry.endsWith(".json")).sort()) {
        const key = `${f.companyId}/${ARCHIVE_NAMESPACE}/${f.sessionId}/${run.runId}/${name}`;
        const object = await f.storage.getObject(f.companyId, key);
        const chunks: Buffer[] = [];
        for await (const chunk of object.stream) {
          chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array));
        }
        const bytes = Buffer.concat(chunks);
        archives.push({
          key,
          runId: run.runId,
          archive: JSON.parse(bytes.toString("utf8")) as Archive,
          bytes,
        });
      }
    }
    return archives;
  }

  function archiveMatchesRows(
    f: Awaited<ReturnType<typeof oldSessionFixture>>,
    entry: { runId: string; archive: Archive },
  ) {
    const run = f.runs.find(candidate => candidate.runId === entry.runId)!;
    const expected = f.originalRows.filter(row => row.runId === entry.runId)
      .sort((left, right) => left.part.localeCompare(right.part));
    const archive = entry.archive;
    const carried = Array.isArray(archive.parts)
      ? [...archive.parts].sort((left, right) => left.part.localeCompare(right.part))
      : [];
    const manifestParts = Array.isArray(archive.manifest?.parts)
      ? [...archive.manifest.parts].sort((left, right) => left.part.localeCompare(right.part))
      : [];
    const totalBytes = expected.reduce((sum, row) => sum + Buffer.byteLength(row.material, "utf8"), 0);
    return archive.schema === ARCHIVE_SCHEMA
      && archive.companyId === f.companyId
      && archive.agentId === f.agentId
      && archive.issueId === run.issueId
      && archive.runId === entry.runId
      && archive.nativeSessionId === f.sessionId
      && typeof archive.exportedAt === "string"
      && Number.isFinite(Date.parse(archive.exportedAt))
      && carried.length === expected.length
      && carried.every((part, index) => part.part === expected[index]!.part && part.material === expected[index]!.material)
      && archive.manifest?.partCount === expected.length
      && archive.manifest?.totalBytes === totalBytes
      && manifestParts.length === expected.length
      && manifestParts.every((part, index) => part.part === expected[index]!.part
        && part.bytes === Buffer.byteLength(expected[index]!.material, "utf8")
        && part.sha256 === sha256(expected[index]!.material));
  }

  it("cross-build (b): the reader build parses a proof-keyed retirement and keeps every row and part", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const archives = runIds.map(runId => {
      const parts = f.originalRows.filter(row => row.runId === runId)
        .sort((left, right) => left.part.localeCompare(right.part))
        .map(row => ({ part: row.part, bytes: Buffer.byteLength(row.material, "utf8"), sha256: sha256(row.material) }));
      return {
        runId,
        objectKey: `${f.companyId}/${ARCHIVE_NAMESPACE}/${f.sessionId}/${runId}/${randomUUID()}.json`,
        versionId: null,
        byteSize: parts.reduce((sum, part) => sum + part.bytes, 0),
        sha256: sha256(`proof-${runId}`),
        parts,
      };
    });
    const proofKeyed = {
      schema: "paperclip.native-runner-checkpoint-retirement.v1",
      companyId: f.companyId,
      agentId: f.agentId,
      sessionId: f.sessionId,
      runIds,
      retiredAt: new Date().toISOString(),
      archives,
    };
    expect(readNativeCheckpointRetirement(proofKeyed, { companyId: f.companyId, runId: runIds[0]! }))
      .not.toBeNull();
    await f.db.update(nativeRunnerCheckpoints).set({ material: proofKeyed, updatedAt: new Date() })
      .where(and(eq(nativeRunnerCheckpoints.companyId, f.companyId),
        inArray(nativeRunnerCheckpoints.runId, runIds), eq(nativeRunnerCheckpoints.part, "header")));
    const before = await readRows(f.db, runIds);

    const result = await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    expect({ failed: result.failed, expiredCheckpoints: result.expiredCheckpoints })
      .toEqual({ failed: 0, expiredCheckpoints: 0 });
    expect(await readRows(f.db, runIds)).toEqual(before);

    const compaction = await compactSettledNativeRunnerCheckpoints(f.db, { maxRuns: 50 });
    expect({ failedRuns: compaction.failedRuns, compactedRuns: compaction.compactedRuns })
      .toEqual({ failedRuns: 0, compactedRuns: 0 });
    expect(await readRows(f.db, runIds)).toEqual(before);
  });

  it("persists an archive proof with each retirement and verifies it again after a restart", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const first = await nativeHarnessBackupExpirationService(f.db, { storage: f.storage, maxRemovals: 1 }).tickCheckpoints();
    expect(first.truncated).toBe(true);
    const remaining = [...new Set((await readRows(f.db, runIds)).map(row => row.runId))];
    expect(remaining).toHaveLength(2);
    const headers = await f.db.select({ runId: nativeRunnerCheckpoints.runId, material: nativeRunnerCheckpoints.material })
      .from(nativeRunnerCheckpoints).where(and(eq(nativeRunnerCheckpoints.companyId, f.companyId),
        eq(nativeRunnerCheckpoints.part, "header"), inArray(nativeRunnerCheckpoints.runId, remaining)));
    for (const header of headers) {
      const proof = proofFor(header.material, header.runId);
      expect(proof).toBeDefined();
      expect(proof!.objectKey.startsWith(`${f.companyId}/${ARCHIVE_NAMESPACE}/${f.sessionId}/${header.runId}/`)).toBe(true);
      expect(proof!.objectKey.endsWith(".json")).toBe(true);
      expect(proof!.versionId === null || typeof proof!.versionId === "string").toBe(true);
      expect(proof!.sha256).toMatch(/^[a-f0-9]{64}$/);
      const expected = f.originalRows.filter(row => row.runId === header.runId)
        .sort((left, right) => left.part.localeCompare(right.part));
      expect(proof!.parts).toEqual(expected.map(row => ({ part: row.part,
        bytes: Buffer.byteLength(row.material, "utf8"), sha256: sha256(row.material) })));
      const stored = await readStreamBytes((await f.storage.getObject(f.companyId, proof!.objectKey)).stream);
      expect(stored.length).toBe(proof!.byteSize);
      expect(sha256(stored.toString("utf8"))).toBe(proof!.sha256);
    }
    const second = await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    expect(second.expiredCheckpoints).toBe(2);
    expect(await readRows(f.db, runIds)).toEqual([]);
    expect((await readArchiveObjects(f)).length).toBe(runIds.length);
  });

  it("keeps a retired run when its archived object no longer matches the proof", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage, maxRemovals: 1 }).tickCheckpoints();
    const target = [...new Set((await readRows(f.db, runIds)).map(row => row.runId))][0]!;
    const [header] = await f.db.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints)
      .where(and(eq(nativeRunnerCheckpoints.companyId, f.companyId), eq(nativeRunnerCheckpoints.runId, target),
        eq(nativeRunnerCheckpoints.part, "header")));
    const proof = proofFor(header?.material, target);
    expect(proof).toBeDefined();
    await fs.writeFile(join(f.storageRoot, proof!.objectKey), Buffer.from("tampered archive bytes", "utf8"));
    const before = await readRows(f.db, [target]);
    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    expect(await readRows(f.db, [target])).toEqual(before);
  });

  it("keeps a retired run when its part rows no longer match the recorded set", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage, maxRemovals: 1 }).tickCheckpoints();
    const targetRunId = [...new Set((await readRows(f.db, runIds)).map(row => row.runId))][0]!;
    const targetRun = f.runs.find(run => run.runId === targetRunId)!;
    const [header] = await f.db.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints)
      .where(and(eq(nativeRunnerCheckpoints.companyId, f.companyId), eq(nativeRunnerCheckpoints.runId, targetRun.runId),
        eq(nativeRunnerCheckpoints.part, "header")));
    expect(proofFor(header?.material, targetRun.runId)).toBeDefined();
    await f.db.insert(nativeRunnerCheckpoints).values({ companyId: f.companyId, issueId: targetRun.issueId,
      runId: targetRun.runId, part: "late-extra", material: { arrived: "after retirement" } });
    const before = await readRows(f.db, [targetRun.runId]);
    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    expect(await readRows(f.db, [targetRun.runId])).toEqual(before);
  });

  it("keeps a retired run when its receipt pins a different object version", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage, maxRemovals: 1 }).tickCheckpoints();
    const target = [...new Set((await readRows(f.db, runIds)).map(row => row.runId))][0]!;
    const [header] = await f.db.select({ material: nativeRunnerCheckpoints.material }).from(nativeRunnerCheckpoints)
      .where(and(eq(nativeRunnerCheckpoints.companyId, f.companyId), eq(nativeRunnerCheckpoints.runId, target),
        eq(nativeRunnerCheckpoints.part, "header")));
    const material = structuredClone(header!.material) as { archives: ArchiveProof[] };
    material.archives.find(entry => entry.runId === target)!.versionId = "version-that-does-not-exist";
    await f.db.update(nativeRunnerCheckpoints).set({ material: material as Record<string, unknown>, updatedAt: new Date() })
      .where(and(eq(nativeRunnerCheckpoints.companyId, f.companyId), eq(nativeRunnerCheckpoints.runId, target),
        eq(nativeRunnerCheckpoints.part, "header")));
    const before = await readRows(f.db, [target]);
    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    expect(await readRows(f.db, [target])).toEqual(before);
  });

  it("keeps every legacy retirement that has no archive proof", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const legacy = nativeCheckpointRetirement({ companyId: f.companyId, agentId: f.agentId,
      sessionId: f.sessionId, runIds });
    await f.db.update(nativeRunnerCheckpoints).set({ material: legacy, updatedAt: new Date() })
      .where(and(eq(nativeRunnerCheckpoints.companyId, f.companyId), inArray(nativeRunnerCheckpoints.runId, runIds),
        eq(nativeRunnerCheckpoints.part, "header")));
    const before = await readRows(f.db, runIds);
    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    expect(await readRows(f.db, runIds)).toEqual(before);
  });

  it("serializes two concurrent controllers so each run is archived once", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const [left, right] = await Promise.all([
      nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints(),
      nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints(),
    ]);
    expect(await readRows(f.db, runIds)).toEqual([]);
    const archives = await readArchiveObjects(f);
    expect(archives).toHaveLength(runIds.length);
    expect(archives.every(entry => archiveMatchesRows(f, entry))).toBe(true);
    expect(left.expiredCheckpoints + right.expiredCheckpoints).toBe(runIds.length);
    expect(left.failed + right.failed).toBe(0);
  });

  it("aborts the pass on a failed archive export and leaves every row and part unchanged", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const baseProvider = createLocalDiskStorageProvider(f.storageRoot);
    let archiveAttempts = 0;
    const provider = {
      ...baseProvider,
      async putObject(input: Parameters<typeof baseProvider.putObject>[0]) {
        if ((input.objectKey ?? "").includes(`${ARCHIVE_NAMESPACE}/`) && (input.objectKey ?? "").includes(`/${f.sessionId}/`)) {
          archiveAttempts++;
          if (archiveAttempts === 2) throw new Error("controlled mid-family archive failure");
        }
        return baseProvider.putObject(input);
      },
    };
    const storage = createStorageService(provider);
    const result = await nativeHarnessBackupExpirationService(f.db, { storage }).tickCheckpoints();
    const remainingRows = await readRows(f.db, runIds);
    expect(archiveAttempts).toBeGreaterThanOrEqual(2);
    expect(result.expiredCheckpoints).toBe(0);
    expect(remainingRows).toEqual(f.originalRows);
  });

  it("keeps the attempt object and issues no delete when the provider stores bytes then fails the PUT", async () => {
    const root = join(environment.current.runtimeRoot, `failed-put-${randomUUID()}`);
    const baseProvider = createLocalDiskStorageProvider(root);
    let deletes = 0;
    const provider = {
      ...baseProvider,
      async putObject(input: Parameters<typeof baseProvider.putObject>[0]) {
        await baseProvider.putObject(input);
        throw new Error("controlled put reply loss");
      },
      async deleteObject(input: Parameters<typeof baseProvider.deleteObject>[0]) {
        deletes++;
        return baseProvider.deleteObject(input);
      },
    };
    const storage = createStorageService(provider);
    const companyId = environment.current.companyId;
    const objectKey = `${companyId}/${ARCHIVE_NAMESPACE}/${randomUUID()}/attempt.json`;
    const body = Buffer.from("{\"made-up\":\"attempt bytes\"}", "utf8");
    await expect(storage.putFile({ companyId, namespace: ARCHIVE_NAMESPACE, objectKey,
      originalFilename: "attempt.json", contentType: "application/json", body }))
      .rejects.toThrow("controlled put reply loss");
    expect(deletes).toBe(0);
    const head = await storage.headObject(companyId, objectKey);
    expect(head.exists).toBe(true);
    expect(head.contentLength).toBe(body.length);
    expect(await readStreamBytes((await storage.getObject(companyId, objectKey)).stream)).toEqual(body);
  });

  it("keeps local backup and evidence files when only checkpoint archive expiry is enabled", async () => {
    vi.stubEnv("PAPERCLIP_NATIVE_RUNNER_CHECKPOINT_EXPIRATION_ENABLED", "true");
    vi.stubEnv("PAPERCLIP_NATIVE_HARNESS_BACKUP_EXPIRATION_ENABLED", "false");
    const { loadConfig } = await import("../../config.js");
    const config = loadConfig() as ReturnType<typeof loadConfig> & { nativeRunnerCheckpointExpirationEnabled?: boolean };
    expect(config.nativeRunnerCheckpointExpirationEnabled).toBe(true);
    expect(config.nativeHarnessBackupExpirationEnabled).toBe(false);
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const stateBase = join(environment.current.runtimeRoot, `state-${randomUUID()}`);
    const scope = "a".repeat(64);
    const backupFile = join(stateBase, scope, "failover-backups", "current", "keep.txt");
    await fs.mkdir(join(stateBase, scope, "failover-backups", "current"), { recursive: true });
    await fs.writeFile(backupFile, "keep");
    const evidencePath = join(stateBase, scope, "continuity-breaks", `1-${randomUUID()}`);
    await fs.mkdir(evidencePath, { recursive: true });
    await fs.writeFile(join(evidencePath, "keep.txt"), "keep");
    const result = await nativeHarnessBackupExpirationService(f.db, { storage: f.storage, stateBase }).tickCheckpoints();
    expect(result.expiredCheckpoints).toBe(runIds.length);
    expect(await readRows(f.db, runIds)).toEqual([]);
    expect(await fs.readFile(backupFile, "utf8")).toBe("keep");
    expect(await fs.readFile(join(evidencePath, "keep.txt"), "utf8")).toBe("keep");
  });

  it("archives each run of a session closed 8 days with byte-equal rows before deleting any checkpoint row", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);

    const result = await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    const archives = await readArchiveObjects(f);
    const remainingRows = await readRows(f.db, runIds);

    expect({
      archiveRuns: archives.map(entry => entry.runId).sort(),
      archivesReadBackByteEqual: archives.length === runIds.length
        && archives.every(entry => archiveMatchesRows(f, entry)),
      remainingRows: remainingRows.length,
      expiredCheckpoints: result.expiredCheckpoints,
      checkpointCandidates: result.checkpointCandidates,
      failed: result.failed,
    }).toEqual({
      archiveRuns: [...runIds].sort(),
      archivesReadBackByteEqual: true,
      remainingRows: 0,
      expiredCheckpoints: 3,
      checkpointCandidates: 3,
      failed: 0,
    });
  });

  it("deletes no checkpoint row when the archive export fails", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const put = f.storage.putFile.bind(f.storage);
    const archivePuts: string[] = [];
    vi.spyOn(f.storage, "putFile").mockImplementation(async input => {
      if ((input.namespace ?? "").includes(ARCHIVE_NAMESPACE)
        || (input.objectKey ?? "").includes(`${ARCHIVE_NAMESPACE}/`)) {
        archivePuts.push(input.objectKey ?? "(generated)");
        throw new Error("controlled archive export failure");
      }
      return put(input);
    });

    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    const remainingRows = await readRows(f.db, runIds);
    const archives = await readArchiveObjects(f);

    expect({
      archivePutAttempts: archivePuts.length,
      archiveCount: archives.length,
      remainingRows: remainingRows.length,
      originalRows: f.originalRows.length,
      rowsUnchanged: JSON.stringify(remainingRows) === JSON.stringify(f.originalRows),
    }).toMatchObject({
      archiveCount: 0,
      remainingRows: f.originalRows.length,
      rowsUnchanged: true,
    });
    expect(archivePuts.length).toBeGreaterThan(0);
  });

  it("deletes no checkpoint row when the archive does not read back byte-equal", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const get = f.storage.getObject.bind(f.storage);
    let archiveReads = 0;
    vi.spyOn(f.storage, "getObject").mockImplementation(async (companyId, key, options) => {
      const object = await get(companyId, key, options);
      if (!key.includes(`${ARCHIVE_NAMESPACE}/`)) return object;
      archiveReads++;
      const chunks: Buffer[] = [];
      for await (const chunk of object.stream) {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array));
      }
      const corrupt = Buffer.from(Buffer.concat(chunks));
      if (corrupt.length > 0) corrupt[corrupt.length - 2] = corrupt[corrupt.length - 2]! ^ 0xff;
      return { ...object, stream: Readable.from([corrupt]), contentLength: corrupt.length };
    });

    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    const remainingRows = await readRows(f.db, runIds);

    expect({
      archiveReads,
      remainingRows: remainingRows.length,
      originalRows: f.originalRows.length,
      rowsUnchanged: JSON.stringify(remainingRows) === JSON.stringify(f.originalRows),
    }).toMatchObject({
      remainingRows: f.originalRows.length,
      rowsUnchanged: true,
    });
    expect(archiveReads).toBeGreaterThan(0);
  });

  it.each(["lastRunId", "sessionParams"] as const)(
    "skips a session pointed at by agent_task_sessions (%s)",
    async mode => {
      const f = await oldSessionFixture();
      const runIds = f.runs.map(run => run.runId);
      await f.db.insert(agentTaskSessions).values({
        companyId: f.companyId,
        agentId: f.agentId,
        adapterType: "paperclip_runner",
        taskKey: `task-session-${randomUUID()}`,
        lastRunId: mode === "lastRunId" ? f.runs[0]!.runId : null,
        sessionParamsJson: mode === "sessionParams" ? { sessionId: f.sessionId } : null,
      });

      await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
      const remainingRows = await readRows(f.db, runIds);
      const archives = await readArchiveObjects(f);

      expect({
        archiveCount: archives.length,
        remainingRows: remainingRows.length,
        rowsUnchanged: JSON.stringify(remainingRows) === JSON.stringify(f.originalRows),
      }).toEqual({
        archiveCount: 0,
        remainingRows: f.originalRows.length,
        rowsUnchanged: true,
      });
    },
  );

  it("keeps the backup expiration flag off unless PAPERCLIP_NATIVE_HARNESS_BACKUP_EXPIRATION_ENABLED is true", async () => {
    const { loadConfig } = await import("../../config.js");
    vi.stubEnv("PAPERCLIP_NATIVE_HARNESS_BACKUP_EXPIRATION_ENABLED", "false");
    const off = loadConfig().nativeHarnessBackupExpirationEnabled;
    vi.stubEnv("PAPERCLIP_NATIVE_HARNESS_BACKUP_EXPIRATION_ENABLED", "true");
    const on = loadConfig().nativeHarnessBackupExpirationEnabled;
    expect({ off, on }).toEqual({ off: false, on: true });
  });

  it("skips a blocked session with incomplete native recovery", async () => {
    const f = await oldSessionFixture();
    const runIds = f.runs.map(run => run.runId);
    const [run] = await f.db.select({ profile: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runs[0]!.runId));
    await f.db.update(heartbeatRuns).set({
      runnerProfileJson: {
        ...(run?.profile ?? {}),
        nativeControllerRecovery: {
          schema: "paperclip.native-controller-recovery.v1",
          checkpoint: null,
        },
      },
    }).where(eq(heartbeatRuns.id, f.runs[0]!.runId));

    await nativeHarnessBackupExpirationService(f.db, { storage: f.storage }).tickCheckpoints();
    const remainingRows = await readRows(f.db, runIds);
    const archives = await readArchiveObjects(f);

    expect({
      archiveCount: archives.length,
      remainingRows: remainingRows.length,
      rowsUnchanged: JSON.stringify(remainingRows) === JSON.stringify(f.originalRows),
    }).toEqual({
      archiveCount: 0,
      remainingRows: f.originalRows.length,
      rowsUnchanged: true,
    });
  });
});

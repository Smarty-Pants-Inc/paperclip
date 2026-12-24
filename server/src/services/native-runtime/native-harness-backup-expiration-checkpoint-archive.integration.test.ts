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
import { readNativeCheckpointRetirement } from "./native-runner-checkpoint-retirement.js";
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
    await f.db.delete(nativeRunnerCheckpoints).where(and(
      eq(nativeRunnerCheckpoints.companyId, f.companyId), inArray(nativeRunnerCheckpoints.runId, runIds)));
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

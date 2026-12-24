import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import {
  agentTaskSessions, agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, heartbeatRuns, issues,
  nativeRunFinalizations, nativeRunnerCheckpoints,
} from "@paperclipai/db";
import {
  decryptNativeRunnerCheckpointParts,
  insertMigratedNativeRunnerCheckpoint,
  loadNativeRunnerCheckpoint,
  nativeRunnerCheckpointWriter,
  restoreNativeRunnerCheckpoint,
} from "./native-runner-checkpoint.js";
import { nativeCheckpointRetirement } from "./native-runner-checkpoint-retirement.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import {
  NATIVE_CHECKPOINT_ARCHIVE_PREFIX,
  NATIVE_CHECKPOINT_ARCHIVE_SCHEMA,
  readNativeCheckpointKeepSweepMode,
  registerNativeCheckpointKeepSweepWork,
  restoreNativeRunnerCheckpointArchive,
  sweepNativeRunnerCheckpointsKeepNewest,
  type NativeCheckpointArchive,
  type NativeCheckpointKeepSweepMode,
  type NativeCheckpointKeepSweepWalkTotals,
} from "./native-runner-checkpoint-keep-sweep.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { logger } from "../../middleware/logger.js";
import { createLocalEncryptedCipher } from "../../secrets/local-encrypted-provider.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { DurablePrpControlPlane, decodeDurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";

const support = await getEmbeddedPostgresTestSupport();
const RUNNER_VERSION = "0.3.0";
const RUNNER_DIGEST = `sha256:${"a".repeat(64)}`;
const HOUR = 3_600_000;

type Task = { companyId: string; agentId: string; issueId: string };
type Run = Task & { runId: string; sessionId: string; runnerInstanceId: string };
type StoredRow = { part: string; material: string };

(support.supported ? describe : describe.skip)("native runner checkpoint keep sweep", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let otherDb: ReturnType<typeof createDb>;
  const roots: string[] = [];
  const tempDir = (prefix = "checkpoint-keep-sweep-") => {
    const dir = mkdtempSync(resolve(tmpdir(), prefix));
    roots.push(dir);
    return dir;
  };

  beforeAll(async () => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-checkpoint-keep-sweep-");
    db = createDb(temporary.connectionString);
    otherDb = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await otherDb?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    for (const dir of roots) rmSync(dir, { recursive: true, force: true });
  });
  // Each sweep reads the whole database; no case may leave candidates for the next.
  afterEach(async () => {
    await db.execute(sql`delete from native_runner_checkpoints`);
  });

  const newTask = async (): Promise<Task> => {
    const [company] = await db.insert(companies).values({ name: "Keep sweep", issuePrefix: uniqueIssuePrefix("KS") }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Keep sweep agent", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Made-up task" }).returning();
    return { companyId: company!.id, agentId: agent!.id, issueId: issue!.id };
  };

  /** A run of the session with a real Runner checkpoint (made-up content), stored by the migration writer. */
  const addRun = async (task: Task, sessionId: string, createdAt: Date, options: {
    status?: string; phase?: string; neverOpened?: boolean; storeCheckpoint?: boolean; inheritsFrom?: string;
  } = {}): Promise<Run> => {
    const runId = randomUUID(), runnerInstanceId = randomUUID();
    const status = options.status ?? (options.neverOpened ? "failed" : "succeeded");
    const live = ["queued", "running"].includes(status);
    await db.insert(heartbeatRuns).values({
      id: runId, companyId: task.companyId, agentId: task.agentId, status, runtimeMode: "native",
      nativeIssueId: task.issueId, issueId: task.issueId, nativeSessionId: sessionId, runnerInstanceId, createdAt,
      finishedAt: live ? null : new Date(createdAt.getTime() + 1_000),
      runnerProfileJson: { sessionCheckpoint: {
        identity: { companyId: task.companyId, agentId: task.agentId, issueId: task.issueId, runId, sessionId },
        backendKind: "native", driverKind: "made-up", sessionId: "made-up-provider-session",
        providerSessionId: "made-up-provider-session", cursor: null,
      }, ...(options.inheritsFrom ? { inheritedProcessIdentityRunId: options.inheritsFrom } : {}) },
    });
    await db.insert(nativeRunFinalizations).values({
      runId, companyId: task.companyId, issueId: task.issueId, attempt: 0, controllerGeneration: 1,
      phase: options.phase ?? (live ? "observed" : options.neverOpened ? "terminal_failure" : "committed"),
    });
    if (options.neverOpened) {
      const [environment] = await db.insert(environments).values({ name: `env-${randomUUID()}`, driver: "sandbox" }).returning();
      await db.insert(environmentLeases).values({
        companyId: task.companyId, environmentId: environment!.id, heartbeatRunId: runId, provider: "test",
        providerLeaseId: `lease-${randomUUID()}`, status: "released", releasedAt: new Date(createdAt.getTime() + 1_000),
      });
    }
    const run = { ...task, runId, sessionId, runnerInstanceId };
    if (options.storeCheckpoint !== false) await storeCheckpoint(run, options.neverOpened ? "bootstrap" : "turns");
    return run;
  };

  const storeCheckpoint = async (run: Run, kind: "bootstrap" | "turns") => {
    const core = new DurablePrpControlPlane({
      stateDirectory: resolve(tempDir(), "control-plane"),
      identity: { runnerInstanceId: run.runnerInstanceId, environmentLeaseId: `lease-${run.runId}`, runId: run.runId,
        normalizedSessionId: run.sessionId, turnId: `turn-${run.runId}`, itemId: `item-${run.runId}` },
      expectedRunnerVersion: RUNNER_VERSION,
      expectedRunnerDigest: RUNNER_DIGEST,
    });
    let captured: Parameters<Parameters<typeof core.setCheckpointPersistence>[0]>[0] | undefined;
    core.setCheckpointPersistence(async checkpoint => { captured = checkpoint; });
    core.queueCommand("run.prepare", { prompt: `made-up prompt for ${run.runId}` });
    core.queueCommand("session.open", { reuse: "same_session" });
    if (kind === "turns") core.queueCommand("turn.start", { prompt: `made-up turn ${"x".repeat(4_000)}` });
    await core.flushCheckpoint();
    await core.stop();
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, run, captured!));
  };

  const rows = async (runId: string): Promise<StoredRow[]> => [...await db.execute<StoredRow>(sql`
    select part, material::text as material from native_runner_checkpoints where run_id = ${runId}::uuid order by part`)];
  const storedBytes = async (runIds: string[]) => (await db.execute<{ total: number }>(sql`
    select coalesce(sum(pg_column_size(material)), 0)::int as total from native_runner_checkpoints
    where run_id in (${sql.join(runIds.map(id => sql`${id}::uuid`), sql`, `)})`))[0]!.total;
  const snapshot = async (runs: Run[]): Promise<Record<string, StoredRow[]>> =>
    Object.fromEntries(await Promise.all(runs.map(async (run): Promise<[string, StoredRow[]]> => [run.runId, await rows(run.runId)])));
  const sha256 = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");

  const localStore = () => {
    const root = tempDir("checkpoint-keep-store-");
    return { root, storage: createStorageService(createLocalDiskStorageProvider(root)) };
  };
  type Exported = { objectKey: string; archive: NativeCheckpointArchive };
  /** Every object the sweep wrote for a session, by run id: `<session>/<runId>/<attemptId>.json`. */
  const archives = (root: string, run: Pick<Run, "companyId" | "sessionId">): Record<string, Exported[]> => {
    const prefix = [run.companyId, ...NATIVE_CHECKPOINT_ARCHIVE_PREFIX.split("/"), run.sessionId];
    const dir = join(root, ...prefix);
    if (!existsSync(dir)) return {};
    return Object.fromEntries(readdirSync(dir).map(runId => [runId, readdirSync(join(dir, runId)).map(name => ({
      objectKey: [...prefix, runId, name].join("/"),
      archive: JSON.parse(readFileSync(join(dir, runId, name), "utf8")) as NativeCheckpointArchive,
    }))]));
  };
  /** Runs `act` and returns the warn lines it logged with the given code. */
  const warningsWith = async <T,>(code: string, act: () => Promise<T>): Promise<[T, Record<string, unknown>[]]> => {
    const warn = vi.spyOn(logger, "warn");
    try {
      const value = await act();
      return [value, warn.mock.calls.map(call => call[0] as unknown as Record<string, unknown>).filter(line => line?.code === code)];
    } finally { warn.mockRestore(); }
  };
  const sweep = (mode: NativeCheckpointKeepSweepMode, storage: StorageService | null) =>
    sweepNativeRunnerCheckpointsKeepNewest(db, { mode, storage, maxRuns: 200 });

  /** A session of four settled runs, oldest first, an hour apart. */
  const fourSettledRuns = async (task?: Task) => {
    const owner = task ?? await newTask();
    const sessionId = randomUUID();
    const start = Date.now() - 10 * HOUR;
    const runs: Run[] = [];
    for (let index = 0; index < 4; index += 1) runs.push(await addRun(owner, sessionId, new Date(start + index * HOUR)));
    return runs;
  };

  it("keeps the newest two runs of a session and exports, verifies and deletes the two oldest", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const oldestBytes = await storedBytes([runs[0]!.runId, runs[1]!.runId]);
    const { root, storage } = localStore();

    const result = await sweep("on", storage);

    expect(await rows(runs[2]!.runId)).toEqual(before[runs[2]!.runId]);
    expect(await rows(runs[3]!.runId)).toEqual(before[runs[3]!.runId]);
    expect(await rows(runs[0]!.runId)).toEqual([]);
    expect(await rows(runs[1]!.runId)).toEqual([]);
    expect(result).toMatchObject({ exportedRuns: 2, deletedRuns: 2, deletedBytes: oldestBytes });
    expect(result.notDeleted).toEqual({});

    const exported = archives(root, runs[0]!);
    expect(Object.keys(exported).sort()).toEqual([runs[0]!.runId, runs[1]!.runId].sort());
    const cipher = createLocalEncryptedCipher("read");
    for (const run of runs.slice(0, 2)) {
      expect(exported[run.runId]).toHaveLength(1);
      const archive = exported[run.runId]![0]!.archive;
      const deleted = before[run.runId]!;
      expect(archive).toMatchObject({ schema: NATIVE_CHECKPOINT_ARCHIVE_SCHEMA, companyId: run.companyId, agentId: run.agentId,
        issueId: run.issueId, runId: run.runId, nativeSessionId: run.sessionId });
      expect(archive.manifest).toEqual({
        partCount: deleted.length,
        totalBytes: deleted.reduce((sum, row) => sum + Buffer.byteLength(row.material), 0),
        parts: deleted.map(row => ({ part: row.part, bytes: Buffer.byteLength(row.material), sha256: sha256(row.material) })),
      });
      expect(archive.parts.map(part => ({ part: part.part, material: part.material }))).toEqual(deleted);
      // The copy is the encrypted material as stored; the real decrypt and decode read it back.
      const records = await decryptNativeRunnerCheckpointParts(cipher, run,
        archive.parts.map(part => ({ part: part.part, material: JSON.parse(part.material) as Record<string, unknown> })));
      expect(decodeDurablePrpCheckpoint(records).runId).toBe(run.runId);
    }

    const again = await sweep("on", storage);
    expect(again).toMatchObject({ exportedRuns: 0, deletedRuns: 0 });
  });

  it("resumes a new run from the newest kept run after the sweep, and nothing reads the third-newest", async () => {
    const task = await newTask();
    const sessionId = randomUUID();
    const start = Date.now() - 10 * HOUR;
    const runs: Run[] = [];
    for (let index = 0; index < 5; index += 1) runs.push(await addRun(task, sessionId, new Date(start + index * HOUR)));
    const newest = runs[4]!;
    const kept = await loadNativeRunnerCheckpoint(db, newest);
    const { storage } = localStore();

    expect(await sweep("on", storage)).toMatchObject({ deletedRuns: 3 });

    const next = await addRun(task, sessionId, new Date(), { status: "running", storeCheckpoint: false });
    const source = await findNativeSessionResumeRun(db, { ...task, normalizedSessionId: sessionId,
      currentRunId: next.runId, beforeCreatedAt: new Date(), includeProgressBarrier: true });
    expect(source?.id).toBe(newest.runId);
    const root = tempDir();
    const restored = await restoreNativeRunnerCheckpoint(db, { ...task, runId: source!.id }, root, sessionId);
    expect(restored?.runId).toBe(newest.runId);
    expect([...restored!.records].sort()).toEqual([...kept!.records].sort());
    expect(existsSync(resolve(root, "control-plane", "control-plane-state.json"))).toBe(true);

    // The new run's first checkpoint names that predecessor, and the writer accepts it.
    const leaseOwner = randomUUID(), bootId = randomUUID();
    await db.update(nativeRunFinalizations).set({ controllerBootId: bootId, controllerPid: process.pid,
      controllerProcessStartedAt: new Date(), leaseOwner, leaseExpiresAt: new Date(Date.now() + HOUR) })
      .where(eq(nativeRunFinalizations.runId, next.runId));
    const write = nativeRunnerCheckpointWriter(db, { ...task, runId: next.runId, authorityRunId: next.runId, bootId, generation: 1, leaseOwner });
    await write({ runId: next.runId, records: new Map([["header", "{}"]]), changedRecords: new Map([["header", "{}"]]),
      removedRecords: [], reset: true, workCommandIds: [], predecessor: { runId: newest.runId, normalizedSessionId: sessionId },
    } as unknown as Parameters<typeof write>[0]);
    expect((await rows(next.runId)).map(row => row.part)).toEqual(["header"]);

    expect(await rows(runs[2]!.runId)).toEqual([]);
    expect(await loadNativeRunnerCheckpoint(db, runs[2]!)).toBeNull();
    expect(await loadNativeRunnerCheckpoint(db, runs[3]!)).not.toBeNull();
  });

  it("changes nothing when off, and in a dry run reports the runs, rows and bytes it would export and delete", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const { root, storage } = localStore();

    expect(readNativeCheckpointKeepSweepMode(undefined)).toBe("off");
    expect(readNativeCheckpointKeepSweepMode(" ON ")).toBe("on");
    expect(readNativeCheckpointKeepSweepMode("true")).toBe("off");
    const off = await sweep("off", storage);
    expect(off).toMatchObject({ inspectedRuns: 0, deletedRuns: 0, compaction: null });
    expect(await snapshot(runs)).toEqual(before);

    const dry = await sweep("dry", storage);
    expect(dry).toMatchObject({
      eligibleRuns: 2,
      eligibleRows: before[runs[0]!.runId]!.length + before[runs[1]!.runId]!.length,
      eligibleBytes: await storedBytes([runs[0]!.runId, runs[1]!.runId]),
      exportedRuns: 0, deletedRuns: 0, compaction: null,
    });
    expect(await snapshot(runs)).toEqual(before);
    expect(readdirSync(root)).toEqual([]);
  });

  it("keeps old runs whose finalization is not settled, or whose issue has a live run", async () => {
    const unsettled = await fourSettledRuns();
    await db.update(nativeRunFinalizations).set({ recoveryState: "awaiting_evidence" })
      .where(eq(nativeRunFinalizations.runId, unsettled[0]!.runId));
    const liveIssue = await fourSettledRuns();
    const elsewhere = await addRun(liveIssue[0]!, randomUUID(), new Date(), { status: "running", storeCheckpoint: false });
    await db.update(issues).set({ executionRunId: elsewhere.runId }).where(eq(issues.id, liveIssue[0]!.issueId));
    const before = await snapshot([...unsettled, ...liveIssue]);
    const { storage } = localStore();

    const result = await sweep("on", storage);

    expect(await rows(unsettled[0]!.runId)).toEqual(before[unsettled[0]!.runId]);
    expect(await rows(unsettled[1]!.runId)).toEqual([]);
    for (const run of liveIssue) expect(await rows(run.runId)).toEqual(before[run.runId]);
    expect(result.kept.issue_has_live_run).toBe(2);
  });

  it("deletes nothing whose export was not written or does not read back exactly, and counts each", async () => {
    const unwritable = await fourSettledRuns();
    const before = await snapshot(unwritable);
    const notADirectory = join(tempDir(), "store-is-a-file");
    writeFileSync(notADirectory, "not a directory");
    const failed = await sweep("on", createStorageService(createLocalDiskStorageProvider(notADirectory)));
    expect(failed.notDeleted).toEqual({ export_put_failed: 2 });
    expect(failed.deletedRuns).toBe(0);
    expect(await snapshot(unwritable)).toEqual(before);

    // The store keeps a copy that differs from what it acknowledged (same length, one byte changed).
    const { root, storage } = localStore();
    const changed: StorageService = {
      ...storage,
      async putFile(input) {
        const written = await storage.putFile(input);
        const path = join(root, written.objectKey);
        const bytes = readFileSync(path);
        bytes[bytes.length - 2] = bytes[bytes.length - 2] === 0x7d ? 0x5d : 0x7d;
        writeFileSync(path, bytes);
        return written;
      },
    };
    const [mismatched, unused] = await warningsWith("export_attempt_kept_unused", () => sweep("on", changed));
    expect(mismatched.notDeleted).toEqual({ export_verification_mismatch: 2 });
    expect(mismatched.deletedRuns).toBe(0);
    expect(await snapshot(unwritable)).toEqual(before);
    // The sweep never deletes from the archive: each failed attempt's object stays, and a warning names its key.
    expect(mismatched.exportedRuns).toBe(2);
    const sessionDir = join(root, unwritable[0]!.companyId, ...NATIVE_CHECKPOINT_ARCHIVE_PREFIX.split("/"), unwritable[0]!.sessionId);
    const left = readdirSync(sessionDir).flatMap(runId => readdirSync(join(sessionDir, runId)).map(name => `${runId}/${name}`));
    expect(left).toHaveLength(2);
    expect(unused.map(line => String(line.objectKey).split("/").slice(-2).join("/")).sort()).toEqual(left.sort());
  });

  it("keeps the export when the delete's COMMIT fails after the transaction body finished", async () => {
    const runs = await fourSettledRuns();
    const oldest = runs[0]!;
    const before = await snapshot(runs);
    const { root, storage } = localStore();
    // A deferred constraint trigger raises only at COMMIT, after the body deleted the oldest run's rows.
    await db.execute(sql.raw(`
      create function keep_sweep_test_fail_commit() returns trigger language plpgsql as $$
      begin
        if old.run_id = '${oldest.runId}'::uuid then raise exception 'made-up commit failure'; end if;
        return null;
      end $$;
      create constraint trigger keep_sweep_test_fail_commit after delete on native_runner_checkpoints
        deferrable initially deferred for each row execute function keep_sweep_test_fail_commit();`));
    let result: Awaited<ReturnType<typeof sweep>>;
    let unknown: Record<string, unknown>[];
    try {
      [result, unknown] = await warningsWith("export_attempt_kept_commit_unknown", () => sweep("on", storage));
    } finally {
      await db.execute(sql.raw(`drop trigger keep_sweep_test_fail_commit on native_runner_checkpoints;
        drop function keep_sweep_test_fail_commit();`));
    }
    const kept = archives(root, oldest)[oldest.runId] ?? [];
    expect(kept).toHaveLength(1);
    expect(kept[0]!.archive.parts.map(part => ({ part: part.part, material: part.material }))).toEqual(before[oldest.runId]);
    expect(await rows(oldest.runId)).toEqual(before[oldest.runId]);
    expect(result.notDeleted).toEqual({ delete_commit_unknown: 1 });
    expect(result.deletedRuns).toBe(1);
    expect(unknown).toEqual([expect.objectContaining({ runId: oldest.runId, objectKey: kept[0]!.objectKey })]);
  });

  it("keeps an unused export when the run's rows are gone by the time the sweep would delete them", async () => {
    const runs = await fourSettledRuns();
    const oldest = runs[0]!;
    const before = await rows(oldest.runId);
    const { root, storage } = localStore();
    // Another writer deletes the oldest run's rows between the upload and the delete transaction.
    const racing: StorageService = {
      ...storage,
      async putFile(input) {
        const written = await storage.putFile(input);
        if (input.objectKey?.includes(`/${oldest.runId}/`)) {
          await db.execute(sql`delete from native_runner_checkpoints where run_id = ${oldest.runId}::uuid`);
        }
        return written;
      },
    };
    const [result, unused] = await warningsWith("export_attempt_kept_unused", () => sweep("on", racing));
    expect(result.deletedRuns).toBe(1);
    expect(result.kept).toMatchObject({ header_missing: 1 });
    const kept = archives(root, oldest)[oldest.runId]!;
    expect(kept).toHaveLength(1);
    expect(kept[0]!.archive.parts.map(part => ({ part: part.part, material: part.material }))).toEqual(before);
    expect(unused).toEqual([expect.objectContaining({ runId: oldest.runId, objectKey: kept[0]!.objectKey })]);
  });

  it("keeps an export whose upload reported a failure after the store wrote it, and deletes nothing", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const { root } = localStore();
    const provider = createLocalDiskStorageProvider(root);
    // The store writes the whole object, then the response is lost. The storage service must not delete the key.
    const lost = createStorageService({ ...provider, async putObject(input) {
      await provider.putObject(input);
      throw new Error("response_lost");
    } });

    const result = await sweep("on", lost);

    expect(result.notDeleted).toEqual({ export_put_failed: 2 });
    expect(result.deletedRuns).toBe(0);
    expect(await snapshot(runs)).toEqual(before);
    const exported = archives(root, runs[0]!);
    for (const run of runs.slice(0, 2)) {
      expect(exported[run.runId]).toHaveLength(1);
      expect(exported[run.runId]![0]!.archive.parts.map(part => ({ part: part.part, material: part.material })))
        .toEqual(before[run.runId]);
    }
  });

  it("keeps the export when the backup expiration retires the session between the upload and the delete", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const { root, storage } = localStore();
    // The expiration's own retirement write (native-harness-backup-expiration.ts): every header of the session
    // becomes a retirement marker. It lands right after the first upload, whichever run that is. The rows stay;
    // that run's original header now exists only in its export.
    let first: Run | undefined;
    const retiring: StorageService = {
      ...storage,
      async putFile(input) {
        const written = await storage.putFile(input);
        if (!first) {
          first = runs.find(run => input.objectKey?.includes(`/${run.runId}/`));
          await db.update(nativeRunnerCheckpoints).set({ material: nativeCheckpointRetirement({ companyId: runs[0]!.companyId,
            agentId: runs[0]!.agentId, sessionId: runs[0]!.sessionId, runIds: runs.map(run => run.runId) }), updatedAt: new Date() })
            .where(sql`${nativeRunnerCheckpoints.runId} in (${sql.join(runs.map(run => sql`${run.runId}::uuid`), sql`, `)})
              and ${nativeRunnerCheckpoints.part} = 'header'`);
        }
        return written;
      },
    };

    const [result, unused] = await warningsWith("export_attempt_kept_unused", () => sweep("on", retiring));

    expect(first).toBeDefined();
    expect(result.deletedRuns).toBe(0);
    expect(result.exportedRuns).toBe(1);
    const kept = archives(root, first!)[first!.runId]!;
    expect(kept).toHaveLength(1);
    expect(kept[0]!.archive.parts.map(part => ({ part: part.part, material: part.material }))).toEqual(before[first!.runId]);
    expect((await rows(first!.runId)).map(row => row.part)).toEqual(before[first!.runId]!.map(row => row.part));
    expect(unused).toEqual([expect.objectContaining({ runId: first!.runId, objectKey: kept[0]!.objectKey })]);
  });

  it("skips a run whose finalization row another transaction holds, as the compaction does", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const { storage } = localStore();
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(done => { release = done; });
    const holding = new Promise<void>(done => { locked = done; });
    const holder = otherDb.transaction(async tx => {
      await tx.execute(sql`select run_id from native_run_finalizations where run_id = ${runs[0]!.runId}::uuid for update`);
      locked();
      await released;
    });
    await holding;
    let result: Awaited<ReturnType<typeof sweep>>;
    try { result = await sweep("on", storage); } finally { release(); await holder; }
    expect(result.kept.finalization_locked).toBe(1);
    expect(await rows(runs[0]!.runId)).toEqual(before[runs[0]!.runId]);
    expect(await rows(runs[1]!.runId)).toEqual([]);
  });

  it("ranks each session alone: an older session with two runs keeps both", async () => {
    const task = await newTask();
    const older = randomUUID();
    const olderRuns = [await addRun(task, older, new Date(Date.now() - 30 * HOUR)), await addRun(task, older, new Date(Date.now() - 29 * HOUR))];
    const newer = await fourSettledRuns(task);
    const before = await snapshot(olderRuns);
    const { storage } = localStore();

    await sweep("on", storage);

    expect(await snapshot(olderRuns)).toEqual(before);
    expect(await rows(newer[0]!.runId)).toEqual([]);
    expect(await rows(newer[1]!.runId)).toEqual([]);
    expect((await rows(newer[2]!.runId)).length).toBeGreaterThan(0);
  });

  it("never counts a retirement header as a complete checkpoint, and leaves the retired run alone", async () => {
    const runs = await fourSettledRuns();
    const retired = runs[3]!;
    await db.update(nativeRunnerCheckpoints).set({ material: nativeCheckpointRetirement({ companyId: retired.companyId,
      agentId: retired.agentId, sessionId: retired.sessionId, runIds: [retired.runId] }) })
      .where(sql`${nativeRunnerCheckpoints.runId} = ${retired.runId}::uuid and ${nativeRunnerCheckpoints.part} = 'header'`);
    const before = await snapshot(runs);
    const { storage } = localStore();

    const result = await sweep("on", storage);

    expect(await rows(runs[0]!.runId)).toEqual([]);
    for (const run of runs.slice(1)) expect(await rows(run.runId)).toEqual(before[run.runId]);
    expect(result.deletedRuns).toBe(1);
  });

  it("keeps the run a resume falls back to past newer runs that never opened their session", async () => {
    const task = await newTask();
    const sessionId = randomUUID();
    const start = Date.now() - 10 * HOUR;
    const oldest = await addRun(task, sessionId, new Date(start));
    const beforeSource = await addRun(task, sessionId, new Date(start + HOUR));
    // A failed run that did work: the newest committed run is older, so only the resume selector protects it.
    const source = await addRun(task, sessionId, new Date(start + 2 * HOUR), { status: "failed", phase: "terminal_failure" });
    const neverOpened = [await addRun(task, sessionId, new Date(start + 3 * HOUR), { neverOpened: true }),
      await addRun(task, sessionId, new Date(start + 4 * HOUR), { neverOpened: true })];
    const picked = await findNativeSessionResumeRun(db, { ...task, normalizedSessionId: sessionId, beforeCreatedAt: new Date(),
      includeProgressBarrier: true });
    expect(picked?.id).toBe(source.runId);
    const before = await snapshot([beforeSource, source, ...neverOpened]);
    const { storage } = localStore();

    const result = await sweep("on", storage);

    expect(result.kept).toEqual({ resume_source: 1, resume_source_predecessor: 1 });
    expect(result.deletedRuns).toBe(1);
    expect(await snapshot([beforeSource, source, ...neverOpened])).toEqual(before);
    expect(await rows(oldest.runId)).toEqual([]);
    expect(await loadNativeRunnerCheckpoint(db, source)).not.toBeNull();
  });

  /** A warm chain: each run after the first took over the previous run's process. */
  const warmChain = async (length: number, options: (index: number) => { status?: string; phase?: string } = () => ({})) => {
    const owner = await newTask();
    const sessionId = randomUUID();
    const start = Date.now() - 10 * HOUR;
    const runs: Run[] = [];
    for (let index = 0; index < length; index += 1) {
      runs.push(await addRun(owner, sessionId, new Date(start + index * HOUR), { ...options(index), inheritsFrom: runs.at(-1)?.runId }));
    }
    return runs;
  };

  it("sweeps a settled warm chain past the newest two, and keeps a run whose inheritor is one of them or is not settled", async () => {
    const chain = await warmChain(5);
    const unsettled = await warmChain(4, index => index === 1 ? { status: "failed", phase: "retryable_failure" } : {});
    const before = await snapshot([...chain, ...unsettled]);
    const [newest, swept] = [chain[4]!, chain[1]!];
    const newestRecords = (await loadNativeRunnerCheckpoint(db, newest))!.records;
    const sweptRecords = (await loadNativeRunnerCheckpoint(db, swept))!.records;
    const { root, storage } = localStore();

    const result = await sweep("on", storage);

    expect(await rows(chain[0]!.runId)).toEqual([]);
    expect(await rows(chain[1]!.runId)).toEqual([]);
    for (const run of chain.slice(2)) expect(await rows(run.runId)).toEqual(before[run.runId]);
    for (const run of unsettled) expect(await rows(run.runId)).toEqual(before[run.runId]);
    // chain[2] is held by chain[3], one of the newest two; unsettled[0] by unsettled[1], whose finalization is open.
    expect(result.kept).toMatchObject({ inherited_process_identity: 2 });
    expect(result.deletedRuns).toBe(2);

    // A new turn resumes from the newest kept run.
    const next = await addRun(newest, newest.sessionId, new Date(), { status: "running", storeCheckpoint: false, inheritsFrom: newest.runId });
    const source = await findNativeSessionResumeRun(db, { ...newest, normalizedSessionId: newest.sessionId,
      currentRunId: next.runId, beforeCreatedAt: new Date(), includeProgressBarrier: true });
    expect(source?.id).toBe(newest.runId);
    const resumed = await restoreNativeRunnerCheckpoint(db, newest, tempDir(), newest.sessionId);
    expect([...resumed!.records].sort()).toEqual([...newestRecords].sort());
    // A swept link comes back from its export byte for byte, and the restore path decodes it.
    const exported = archives(root, swept)[swept.runId]!;
    expect(exported).toHaveLength(1);
    await restoreNativeRunnerCheckpointArchive(db, storage, { companyId: swept.companyId, objectKey: exported[0]!.objectKey });
    expect(await rows(swept.runId)).toEqual(before[swept.runId]);
    const restored = await restoreNativeRunnerCheckpoint(db, swept, tempDir(), swept.sessionId);
    expect([...restored!.records].sort()).toEqual([...sweptRecords].sort());
  });

  it("keeps every run of a session with a live run, and a task session's last run", async () => {
    const live = await fourSettledRuns();
    await addRun(live[0]!, live[0]!.sessionId, new Date(), { status: "running", storeCheckpoint: false });
    const pointed = await fourSettledRuns();
    await db.insert(agentTaskSessions).values({ companyId: pointed[0]!.companyId, agentId: pointed[0]!.agentId,
      adapterType: "process", taskKey: `task-${randomUUID()}`, lastRunId: pointed[0]!.runId });
    const before = await snapshot([...live, ...pointed]);
    const { storage } = localStore();

    const result = await sweep("on", storage);

    for (const run of live) expect(await rows(run.runId)).toEqual(before[run.runId]);
    expect(await rows(pointed[0]!.runId)).toEqual(before[pointed[0]!.runId]);
    expect(await rows(pointed[1]!.runId)).toEqual([]);
    expect(result.kept).toMatchObject({ session_has_live_run: 2, task_session_last_run: 1 });
  });

  it("walks the backlog after start in pages of the given size, logs one line of totals, then schedules nothing", async () => {
    const task = await newTask();
    const sessionId = randomUUID();
    const start = Date.now() - 10 * HOUR;
    const runs: Run[] = [];
    for (let index = 0; index < 6; index += 1) runs.push(await addRun(task, sessionId, new Date(start + index * HOUR)));
    const before = await snapshot(runs);
    const oldest = runs.slice(0, 4);
    const oldestRows = oldest.reduce((sum, run) => sum + before[run.runId]!.length, 0);
    const oldestBytes = await storedBytes(oldest.map(run => run.runId));
    const { root, storage } = localStore();
    const info = vi.spyOn(logger, "info");
    const walk = async (mode: NativeCheckpointKeepSweepMode) => {
      info.mockClear();
      const finished = () => info.mock.calls.filter(([, message]) => String(message).startsWith("native checkpoint keep sweep finished"));
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
      try {
        registerNativeCheckpointKeepSweepWork(coordinator, db, { mode, storage: () => storage, maxRuns: 1, pageDelayMs: 10 });
        await vi.waitFor(() => expect(finished()).toHaveLength(1), { timeout: 15_000, interval: 25 });
        await vi.waitFor(() => expect(coordinator.nextWakeAt()).toBeNull(), { timeout: 5_000, interval: 25 });
      } finally { await coordinator.stop(); }
      expect(finished()).toHaveLength(1);
      return finished()[0]![0] as unknown as NativeCheckpointKeepSweepWalkTotals;
    };

    try {
      const dry = await walk("dry");
      expect(dry).toMatchObject({ mode: "dry", complete: true, failedPages: 0, eligibleRuns: 4, eligibleRows: oldestRows,
        eligibleBytes: oldestBytes, exportedRuns: 0, deletedRuns: 0, notDeleted: {} });
      expect(dry.pages).toBeGreaterThanOrEqual(4);
      expect(await snapshot(runs)).toEqual(before);

      const on = await walk("on");
      expect(on).toMatchObject({ mode: "on", complete: true, exportedRuns: 4, deletedRuns: 4, deletedRows: oldestRows,
        deletedBytes: oldestBytes, notDeleted: {} });
    } finally { info.mockRestore(); }
    for (const run of oldest) expect(await rows(run.runId)).toEqual([]);
    expect(await snapshot(runs.slice(4))).toEqual(Object.fromEntries(runs.slice(4).map(run => [run.runId, before[run.runId]!])));
    const exported = archives(root, runs[0]!);
    expect(Object.keys(exported).sort()).toEqual(oldest.map(run => run.runId).sort());
    for (const run of oldest) expect(exported[run.runId]).toHaveLength(1);
  });

  it("does not call a page walked when it stops before it looks at a run, and counts a run too large to copy, also in dry", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const stopped = new AbortController();
    stopped.abort();
    const cut = await sweepNativeRunnerCheckpointsKeepNewest(db, { mode: "dry", maxRuns: 200, signal: stopped.signal });
    expect(cut).toMatchObject({ inspectedRuns: 0, walked: false, truncated: true, nextCursor: null, eligibleRuns: 0 });
    const whole = await sweepNativeRunnerCheckpointsKeepNewest(db, { mode: "dry", maxRuns: 200 });
    expect(whole).toMatchObject({ inspectedRuns: 2, walked: true, truncated: false, eligibleRuns: 2 });
    const tooLarge = await sweepNativeRunnerCheckpointsKeepNewest(db, { mode: "dry", maxRuns: 200, maxRunBytes: 1 });
    expect(tooLarge).toMatchObject({ eligibleRuns: 0, notDeleted: { export_too_large: 2 } });
    expect(await snapshot(runs)).toEqual(before);
  });

  it("restores a deleted run from its export, byte for byte, and the restore path decodes it", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const [oldest, second] = [runs[0]!, runs[1]!];
    const original = await loadNativeRunnerCheckpoint(db, oldest);
    const { root, storage } = localStore();
    expect(await sweep("on", storage)).toMatchObject({ deletedRuns: 2 });
    const exported = archives(root, oldest);

    const restored = await restoreNativeRunnerCheckpointArchive(db, storage, {
      companyId: oldest.companyId, objectKey: exported[oldest.runId]![0]!.objectKey });
    expect(restored).toMatchObject({ runId: oldest.runId, parts: before[oldest.runId]!.length });
    expect(await rows(oldest.runId)).toEqual(before[oldest.runId]);
    const checkpoint = await restoreNativeRunnerCheckpoint(db, oldest, tempDir(), oldest.sessionId);
    expect([...checkpoint!.records].sort()).toEqual([...original!.records].sort());
    await expect(restoreNativeRunnerCheckpointArchive(db, storage, {
      companyId: oldest.companyId, objectKey: exported[oldest.runId]![0]!.objectKey })).rejects.toThrow("native_checkpoint_archive_restore_conflict");

    // A copy whose carried parts no longer match its manifest is refused, and nothing is written.
    const changedKey = exported[second.runId]![0]!.objectKey;
    const changed = JSON.parse(readFileSync(join(root, changedKey), "utf8")) as NativeCheckpointArchive;
    changed.parts[0]!.material = JSON.stringify({ changed: true });
    writeFileSync(join(root, changedKey), JSON.stringify(changed));
    await expect(restoreNativeRunnerCheckpointArchive(db, storage, { companyId: second.companyId, objectKey: changedKey }))
      .rejects.toThrow("native_checkpoint_archive_invalid");
    expect(await rows(second.runId)).toEqual([]);
  });

  it("a failed upload by an overlapping sweep cannot remove the copy another sweep verified", async () => {
    const runs = await fourSettledRuns();
    const before = await snapshot(runs);
    const { root, storage } = localStore();
    // A second server's sweep reads the same run, and its upload to the same store fails only after the first
    // sweep has exported, verified and deleted. The storage service then cleans up the failed upload's key.
    let release!: () => void, waiting = false;
    const firstDone = new Promise<void>(done => { release = done; });
    const provider = createLocalDiskStorageProvider(root);
    // The late upload fails inside the real provider: its file write is cut off.
    const late = createStorageService({ ...provider, async putObject(input) {
      waiting = true;
      await firstDone;
      return provider.putObject({ ...input, signal: AbortSignal.abort() });
    } });
    const overlapping = sweepNativeRunnerCheckpointsKeepNewest(db, { mode: "on", storage: late, maxRuns: 200 });
    await vi.waitFor(() => expect(waiting).toBe(true), { timeout: 10_000, interval: 10 });
    expect(await sweep("on", storage)).toMatchObject({ deletedRuns: 2 });
    release();
    expect((await overlapping).notDeleted).toMatchObject({ export_put_failed: 1 });

    const exported = archives(root, runs[0]!);
    for (const run of runs.slice(0, 2)) {
      expect(await rows(run.runId)).toEqual([]);
      expect(exported[run.runId]).toHaveLength(1);
      expect(exported[run.runId]![0]!.archive.parts.map(part => ({ part: part.part, material: part.material })))
        .toEqual(before[run.runId]);
    }
  });
});

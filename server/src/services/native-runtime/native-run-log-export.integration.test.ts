import { randomUUID, createHash, generateKeyPairSync } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, gt, lt, sql } from "drizzle-orm";
import {
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  agentIdentityKeys,
  type Db,
} from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  S3Client,
  CreateBucketCommand,
  DeleteBucketCommand,
  DeleteObjectsCommand,
  ListObjectsV2Command,
} from "@aws-sdk/client-s3";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createObjectRunLogStore } from "../object-run-log-store.js";
import { readArchivedRunLogExcerpts } from "../run-log-excerpts.js";
import { createDurableRunLogStore, type RunLogFinalizeSummary, type RunLogStore } from "../run-log-store.js";
import { MAX_EXCERPT_BYTES } from "../../adapters/utils.js";
import { createNativeRunLogExporter, formatNativeRunLogEvent, nativeRunLogPrefixCursor } from "./native-run-log-export.js";
import { recoverSettledNativeRunLog, readRecoverableRunLog } from "./native-run-log-recovery.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { createNativeRunLogTestTables } from "../../__tests__/helpers/native-run-log-database.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import type { StorageProvider } from "../../storage/types.js";
import { appendNativeCredentialUpdate } from "./native-credential-updates.js";
import { appendRetainedNativeCleanupEvent } from "./native-session-executor.js";
import { idleWorkSnapshot } from "../task-admission.js";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch } from "../heartbeat-run-events.js";
import { localEncryptedProvider } from "../../secrets/local-encrypted-provider.js";
import { buildRunLogExcerptSettlement, createHeartbeatRunOutput } from "../heartbeat/run-output.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { createObjectByteJournal, ObjectJournalConflictError } from "../object-byte-journal.js";
import type { AdapterRuntimeEvent } from "../../adapters/index.js";
import { mergeRunSpanEvents, readRunSpanEvents, runSpanEventSnapshotColumns } from "../heartbeat/run-span-events.js";
import { latestRunSpanAtSql, runSpanCountSql } from "../heartbeat/run-span-index.js";
import { readRunFailureStage } from "../run-failure-stage.js";
import { classifiedRunFailure } from "../recovery/stranded-notice.js";
import { NATIVE_RUN_SPAN_EVENT_TYPE, NATIVE_RUN_SPAN_SCHEMA, NATIVE_RUN_TRACE_SCHEMA_VERSION, createNativeRunTrace, recordNativeRunnerStartupStep } from "./native-run-trace.js";

const url = resolveExternalTestDatabaseUrl("PAPERCLIP_RUN_EVIDENCE_MIGRATION_DATABASE_URL");
const endpoint = process.env.PAPERCLIP_LOG_TEST_S3_ENDPOINT;
describe.skipIf(!url || !endpoint)("native run log source recovery", () => {
  const schema = `native_log_${randomUUID().replaceAll("-", "")}`,
    bucket = `pc-native-log-${randomUUID()}`;
  let db: Db,
    client: S3Client,
    bucketCreated = false;
  beforeAll(async () => {
    db = createDb(url!, { maxConnections: 1, idleTimeoutSeconds: 0 });
    await db.execute(sql.raw(`create schema ${schema}`));
    await db.execute(sql.raw(`set search_path=${schema}`));
    await createNativeRunLogTestTables(db);
    client = new S3Client({ endpoint, region: "us-east-1", forcePathStyle: true });
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    bucketCreated = true;
  });
  afterEach(() => vi.unstubAllEnvs());
  afterAll(async () => {
    if (client && bucketCreated) {
      for (;;) {
        const page = await client.send(new ListObjectsV2Command({ Bucket: bucket }));
        if (!page.Contents?.length) break;
        await client.send(
          new DeleteObjectsCommand({
            Bucket: bucket,
            Delete: { Objects: page.Contents.map((item) => ({ Key: item.Key! })) },
          }),
        );
      }
      await client.send(new DeleteBucketCommand({ Bucket: bucket }));
      client.destroy();
    }
    if (db) {
      await db.execute(sql.raw(`drop schema ${schema} cascade`));
      await db.$client.end();
    }
  });
  async function fixture() {
    const binding = {
      companyId: randomUUID(),
      runId: randomUUID(),
      agentId: randomUUID(),
      sessionId: randomUUID(),
      issueId: randomUUID(),
      sourceInstanceId: randomUUID(),
      controlPlaneSourceInstanceId: randomUUID(),
      completionContractId: randomUUID(),
      completionContractSha256: "test",
    };
    await db.execute(
      sql`insert into heartbeat_runs(id,company_id,agent_id,status) values(${binding.runId},${binding.companyId},${binding.agentId},'running')`,
    );
    const provider = createS3StorageProvider({
      endpoint,
      bucket,
      region: "us-east-1",
      forcePathStyle: true,
    });
    const store = (storage: StorageProvider = provider) =>
      createObjectRunLogStore({
        provider: storage,
        keyPrefix: "logs",
        flushMs: 30_000,
        assertWriterAuthority: async (input) => {
          await input.assertWriterAuthority?.();
        },
      });
    const begin = { companyId: binding.companyId, agentId: binding.agentId, runId: binding.runId };
    const port = new PaperclipControlPlanePort(db, binding);
    const event = (seq: number): PrpEvent => ({
      schema: "paperclip.prp.event.v1",
      schemaVersion: 1,
      sourceInstanceId: binding.sourceInstanceId,
      sourceEventId: `${binding.sourceInstanceId}:${seq}`,
      sourceSeq: seq,
      sourceKind: "runner",
      runId: binding.runId,
      normalizedSessionId: binding.sessionId,
      eventType: "item.delta",
      priority: 2,
      emittedAt: new Date().toISOString(),
      payload: { text: `step ${seq} 再開` },
    });
    return { binding, store, begin, port, event, provider };
  }
  function runRow(f: Awaited<ReturnType<typeof fixture>>) {
    return {
      id: f.binding.runId,
      companyId: f.binding.companyId,
      agentId: f.binding.agentId,
      scopeKind: "company",
      issueId: null,
      status: "running",
      runtimeMode: "native",
      logStore: null,
      logRef: null,
      logBytes: null,
      logSha256: null,
      lastOutputSeq: 0,
      lastOutputAt: null,
      contextSnapshot: null,
    } as typeof heartbeatRuns.$inferSelect;
  }
  function eventInput(f: Awaited<ReturnType<typeof fixture>>, event: AdapterRuntimeEvent) {
    return {
      companyId: f.binding.companyId,
      runId: f.binding.runId,
      agentId: f.binding.agentId,
      eventType: event.eventType,
      stream: event.stream,
      level: event.level,
      color: event.color,
      message: event.message,
      payload: event.payload,
    };
  }
  function outputFor(
    f: Awaited<ReturnType<typeof fixture>>,
    runLogStore: ReturnType<typeof createObjectRunLogStore>,
    onPersistenceFailure?: () => void,
    run = runRow(f),
  ) {
    return createHeartbeatRunOutput(db, {
      run,
      runId: f.binding.runId,
      issueId: null,
      runLogStore,
      identityRedactor: createAgentIdentityRedactor(),
      secretKeys: new Set(),
      appendRunEvent: async (_run, event) => {
        await appendHeartbeatRunEvent(db, eventInput(f, event));
        if (event.payload?.reason === "object_log_persistence_failed") onPersistenceFailure?.();
      },
      appendRunEventBatch: async (_run, events) => {
        await appendHeartbeatRunEventBatch(db, events.map(event => eventInput(f, event)));
      },
      getCurrentUserRedactionOptions: async () => ({ enabled: false }),
    });
  }
  const excerptNoise = createHash("shake256", { outputLength: MAX_EXCERPT_BYTES })
    .update("native run excerpt fixture").digest("base64url");
  const stderrSuffix = ' \t{"apiKey":"fictional-diagnostic-value"}\r\n ';
  const expectedExcerpts = {
    stdoutExcerpt: ` \t${excerptNoise.slice(0, MAX_EXCERPT_BYTES - 6)}再\n`,
    stderrExcerpt: `${excerptNoise.slice(0, MAX_EXCERPT_BYTES - 2 - Buffer.byteLength(stderrSuffix))}${stderrSuffix}`,
  };
  async function recordExcerpts(f: Awaited<ReturnType<typeof fixture>>, run = runRow(f), store = f.store()) {
    const output = outputFor(f, store, undefined, run);
    const { onLog } = await output.begin(run);
    await onLog("stdout", "discarded stdout");
    await onLog("stderr", `discarded stderr🚀${expectedExcerpts.stderrExcerpt.slice(0, -stderrSuffix.length)}`);
    await onLog("stdout", expectedExcerpts.stdoutExcerpt);
    await onLog("stderr", ' \t{"apiKey":"');
    await onLog("stderr", 'fictional-diagnostic-value"}\r\n ');
    const { stdoutExcerpt, stderrExcerpt } = output;
    expect({ stdoutExcerpt, stderrExcerpt }).toEqual(expectedExcerpts);
    return { run, store, output, handle: output.handle!, excerpts: { stdoutExcerpt, stderrExcerpt } };
  }
  async function settleExcerpts(
    { run, handle, output }: Awaited<ReturnType<typeof recordExcerpts>>,
    logSummary: RunLogFinalizeSummary,
    sealedExcerpts?: typeof expectedExcerpts,
  ) {
    const { fields, writeCondition } = buildRunLogExcerptSettlement({
      run, handle, logSummary, sealedExcerpts, succeeded: true, excerptAttemptId: output.excerptAttemptId,
      excerpts: { stdoutExcerpt: output.stdoutExcerpt, stderrExcerpt: output.stderrExcerpt },
    });
    const updated = await db.update(heartbeatRuns).set({
      ...fields, status: "succeeded", finishedAt: new Date(), logBytes: logSummary.bytes, logSha256: logSummary.sha256,
    }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, run.status), writeCondition))
      .returning({ id: heartbeatRuns.id });
    return updated.length;
  }
  async function excerptRow(f: Awaited<ReturnType<typeof fixture>>) {
    const [row] = await db.select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      status: heartbeatRuns.status,
      logStore: heartbeatRuns.logStore,
      logRef: heartbeatRuns.logRef,
      logBytes: heartbeatRuns.logBytes,
      logSha256: heartbeatRuns.logSha256,
      logExcerptRef: heartbeatRuns.logExcerptRef,
      resultJson: heartbeatRuns.resultJson,
      stdoutExcerpt: heartbeatRuns.stdoutExcerpt,
      stderrExcerpt: heartbeatRuns.stderrExcerpt,
      stdoutOctets: sql<number | null>`octet_length(${heartbeatRuns.stdoutExcerpt})`,
      stderrOctets: sql<number | null>`octet_length(${heartbeatRuns.stderrExcerpt})`,
      textColumnBytes: sql<number>`coalesce(pg_column_size(${heartbeatRuns.stdoutExcerpt}), 0)
        + coalesce(pg_column_size(${heartbeatRuns.stderrExcerpt}), 0)`,
      refColumnBytes: sql<number | null>`pg_column_size(${heartbeatRuns.logExcerptRef})`,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.binding.runId));
    return row!;
  }
  const noReads = { logicalCalls: 0, rangeBytes: 0, s3GetCalls: 0, s3GetBytes: 0 };
  function measureObjectReads(f: Awaited<ReturnType<typeof fixture>>) {
    const reads = { ...noReads };
    const reader = f.store({
      ...f.provider,
      async getObject(input) {
        reads.s3GetCalls++;
        const object = await f.provider.getObject(input);
        expect(object.contentLength).toBeTypeOf("number");
        reads.s3GetBytes += object.contentLength!;
        return object;
      },
    });
    const store: Pick<RunLogStore, "read"> = {
      read(handle, options) {
        reads.logicalCalls++;
        reads.rangeBytes += options?.limitBytes ?? 0;
        return reader.read(handle, options);
      },
    };
    return { store, reads };
  }
  function spanEvent(span: string, outcome: "ok" | "failed"): AdapterRuntimeEvent {
    return {
      eventType: NATIVE_RUN_SPAN_EVENT_TYPE,
      stream: "system",
      level: outcome === "failed" ? "warn" : "info",
      message: `runner span: ${span}`,
      payload: {
        schema: NATIVE_RUN_SPAN_SCHEMA,
        traceSchemaVersion: NATIVE_RUN_TRACE_SCHEMA_VERSION,
        span,
        parentSpan: "runner.session.startup",
        startOffsetMs: 1,
        durationMs: 2,
        outcome,
        wallStartedAtMs: Date.now(),
      },
    };
  }
  async function spanSnapshot(f: Awaited<ReturnType<typeof fixture>>) {
    const [snapshot] = await db.select(runSpanEventSnapshotColumns).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, f.binding.runId));
    return snapshot!;
  }
  async function persistedRunRow(f: Awaited<ReturnType<typeof fixture>>) {
    const [run] = await db.select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      scopeKind: heartbeatRuns.scopeKind,
      issueId: heartbeatRuns.issueId,
      status: heartbeatRuns.status,
      runtimeMode: heartbeatRuns.runtimeMode,
      logStore: heartbeatRuns.logStore,
      logRef: heartbeatRuns.logRef,
      logBytes: heartbeatRuns.logBytes,
      logSha256: heartbeatRuns.logSha256,
      lastOutputSeq: heartbeatRuns.lastOutputSeq,
      lastOutputAt: heartbeatRuns.lastOutputAt,
      contextSnapshot: heartbeatRuns.contextSnapshot,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.binding.runId));
    return run! as typeof heartbeatRuns.$inferSelect;
  }
  async function spanLivenessStats(f: Awaited<ReturnType<typeof fixture>>) {
    const [stats] = await db.select({
      spanCount: runSpanCountSql.mapWith(Number),
      latestSpanAt: latestRunSpanAtSql.mapWith(heartbeatRuns.updatedAt),
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.binding.runId));
    return stats!;
  }
  async function mergedEventPages(
    f: Awaited<ReturnType<typeof fixture>>,
    store: ReturnType<typeof createObjectRunLogStore>,
    afterSeq: number,
    limit: number,
  ) {
    const snapshot = await spanSnapshot(f);
    const events: (typeof heartbeatRunEvents.$inferSelect)[] = [];
    let cursor = afterSeq;
    for (;;) {
      const rows = await db.select().from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, snapshot.companyId),
        eq(heartbeatRunEvents.runId, snapshot.id),
        gt(heartbeatRunEvents.seq, cursor),
        lt(heartbeatRunEvents.seq, snapshot.nextEventSeq),
      )).orderBy(asc(heartbeatRunEvents.seq)).limit(limit);
      const page = await mergeRunSpanEvents(snapshot, rows, {
        afterSeq: cursor,
        throughSeq: snapshot.nextEventSeq - 1,
        limit,
        store,
      });
      if (page.length === 0) return events;
      events.push(...page);
      cursor = page[page.length - 1]!.seq;
    }
  }
  it("cuts SQL excerpts only at sealed successor settlement and reads exact flag-off parity from cold S3", async () => {
    vi.stubEnv("PAPERCLIP_RUN_LOG_EXCERPTS_IN_S3", "false");
    const baselineFixture = await fixture();
    const baselineAttempt = await recordExcerpts(baselineFixture);
    expect(baselineAttempt.output.excerptAttemptId).toBeUndefined();
    const baselineSummary = await baselineAttempt.store.finalize(baselineAttempt.handle);
    expect(await settleExcerpts(baselineAttempt, baselineSummary)).toBe(1);
    const baseline = await excerptRow(baselineFixture);
    expect(baseline).toMatchObject({
      ...expectedExcerpts, logExcerptRef: null, stdoutOctets: MAX_EXCERPT_BYTES, stderrOctets: MAX_EXCERPT_BYTES - 2,
    });

    vi.stubEnv("PAPERCLIP_RUN_LOG_EXCERPTS_IN_S3", "true");
    const historical = measureObjectReads(baselineFixture);
    await expect(readArchivedRunLogExcerpts(baseline, historical)).resolves.toBeNull();
    expect(historical.reads).toEqual(noReads);

    const f = await fixture();
    const previousStore = f.store();
    const previousOutput = outputFor(f, previousStore);
    const { onLog } = await previousOutput.begin(runRow(f));
    await onLog("stdout", excerptNoise);
    await onLog("stderr", "再".repeat(64 * 1024));
    const priorExcerpts = { stdoutExcerpt: previousOutput.stdoutExcerpt, stderrExcerpt: previousOutput.stderrExcerpt };
    const previous = await previousStore.finalize(previousOutput.handle!, { excerpts: priorExcerpts });
    expect(previous.excerptRef).toMatchObject({ attemptId: previousOutput.handle!.attemptId, offset: 0 });
    await db.update(heartbeatRuns).set(priorExcerpts).where(eq(heartbeatRuns.id, f.binding.runId));

    const attempt = await recordExcerpts(f, await persistedRunRow(f));
    const { store, handle, excerpts } = attempt;
    const sealed = await store.finalize(handle, { excerpts });
    expect(sealed.excerptRef).toEqual({
      attemptId: handle.attemptId, offset: previous.bytes, sha256: expect.stringMatching(/^[a-f0-9]{64}$/),
    });
    const pending = await excerptRow(f);
    expect(pending).toMatchObject({ ...priorExcerpts, status: "running" });
    expect(pending.logExcerptRef).toEqual({ attemptId: handle.attemptId });
    expect(handle.attemptId).not.toBe(previous.excerptRef!.attemptId);
    const cold = measureObjectReads(f);
    await expect(readArchivedRunLogExcerpts(pending, cold)).resolves.toBeNull();
    expect(cold.reads).toEqual(noReads);
    expect(await settleExcerpts(attempt, sealed, excerpts)).toBe(1);
    const archived = await excerptRow(f);
    expect(archived).toMatchObject({
      status: "succeeded", logExcerptRef: sealed.excerptRef, logBytes: sealed.bytes, logSha256: sealed.sha256,
      stdoutExcerpt: null, stderrExcerpt: null, stdoutOctets: null, stderrOctets: null, textColumnBytes: 0,
    });
    expect(archived.refColumnBytes).toBeGreaterThan(0);
    expect(archived.refColumnBytes).toBeLessThan(baseline.textColumnBytes);

    vi.stubEnv("PAPERCLIP_RUN_LOG_EXCERPTS_IN_S3", "false");
    await expect(readArchivedRunLogExcerpts(archived, cold)).resolves.toEqual({
      stdoutExcerpt: baseline.stdoutExcerpt, stderrExcerpt: baseline.stderrExcerpt,
    });
    expect(cold.reads.logicalCalls).toBe(1);
    expect(cold.reads.rangeBytes).toBe(sealed.bytes! - sealed.excerptRef!.offset);
    expect(cold.reads.s3GetCalls).toBeGreaterThan(1);
    expect(cold.reads.s3GetCalls).toBeLessThanOrEqual(5);
    expect(cold.reads.s3GetBytes).toBeGreaterThan(cold.reads.rangeBytes);
    expect(cold.reads.s3GetBytes).toBeLessThan(previous.bytes!);

    await db.update(heartbeatRuns).set({ resultJson: { contentDeletedAt: new Date().toISOString() } })
      .where(eq(heartbeatRuns.id, f.binding.runId));
    const tombstoned = measureObjectReads(f);
    await expect(readArchivedRunLogExcerpts(await excerptRow(f), tombstoned)).resolves.toBeNull();
    expect(tombstoned.reads).toEqual(noReads);
    console.info(JSON.stringify({
      inlineTextOctets: baseline.stdoutOctets! + baseline.stderrOctets!, inlineTextColumnBytes: baseline.textColumnBytes,
      archivedTextColumnBytes: archived.textColumnBytes, excerptRefColumnBytes: archived.refColumnBytes,
      ...cold.reads,
    }));
  });
  it("keeps excerpts in SQL for stale, incomplete, and unsupported attempts", async () => {
    vi.stubEnv("PAPERCLIP_RUN_LOG_EXCERPTS_IN_S3", "true");
    const staleFixture = await fixture();
    const retained = { stdoutExcerpt: "prior SQL stdout", stderrExcerpt: "prior SQL stderr" };
    await db.update(heartbeatRuns).set(retained).where(eq(heartbeatRuns.id, staleFixture.binding.runId));
    const stale = await recordExcerpts(staleFixture);
    const valid = await stale.store.finalize(stale.handle, { excerpts: stale.excerpts });
    expect(valid.excerptRef?.attemptId).toBe(stale.handle.attemptId);
    const nextRun = await persistedRunRow(staleFixture);
    const nextStore = staleFixture.store();
    const nextOutput = outputFor(staleFixture, nextStore, undefined, nextRun);
    await nextOutput.begin(nextRun);
    await nextStore.finalize(nextOutput.handle!);
    expect(await settleExcerpts(stale, valid, stale.excerpts)).toBe(0);
    expect(await excerptRow(staleFixture)).toMatchObject({
      ...retained, status: "running", logExcerptRef: { attemptId: nextOutput.handle!.attemptId }, logBytes: null,
    });

    const incompleteFixture = await fixture();
    const incomplete = await recordExcerpts(incompleteFixture);
    await incomplete.store.flush!(incomplete.handle);
    const replacement = incompleteFixture.store();
    const replacementHandle = await replacement.begin(incompleteFixture.begin);
    const unsealed = await incomplete.store.finalize(incomplete.handle, { excerpts: incomplete.excerpts });
    await replacement.finalize(replacementHandle);
    expect(unsealed).toEqual({ bytes: null, sha256: null, compressed: false });
    expect(await settleExcerpts(incomplete, unsealed, incomplete.excerpts)).toBe(1);
    const inline = await excerptRow(incompleteFixture);
    expect(inline).toMatchObject({ ...expectedExcerpts, status: "succeeded", logBytes: null, logExcerptRef: null });
    const noArchive = measureObjectReads(incompleteFixture);
    await expect(readArchivedRunLogExcerpts(inline, noArchive)).resolves.toBeNull();
    expect(noArchive.reads).toEqual(noReads);

    const basePath = await mkdtemp(join(tmpdir(), "native-run-excerpts-"));
    try {
      const f = await fixture();
      const local = await recordExcerpts(f, runRow(f), createDurableRunLogStore({ basePath }));
      const summary = await local.store.finalize(local.handle);
      expect(local.output.excerptAttemptId).toBeUndefined();
      expect(await settleExcerpts(local, summary)).toBe(1);
      expect(await excerptRow(f)).toMatchObject({
        ...expectedExcerpts, status: "succeeded", logStore: "local_file", logExcerptRef: null,
      });
    } finally {
      await rm(basePath, { recursive: true, force: true });
    }
  });
  it("replays acknowledged native records into a new writer, repairs gaps, and ignores late duplicates", async () => {
    const f = await fixture(),
      a = f.store(),
      h = await a.begin(f.begin);
    await db.execute(
      sql`update heartbeat_runs set log_store='s3_segments', log_ref=${h.logRef} where id=${f.binding.runId}`,
    );
    const events = [f.event(1), f.event(2), f.event(3)];
    const cursors = await Promise.all(events.slice(0, 2).map((event) => f.port.appendEvent(event)));
    const receipt = await a.enqueue!(h, {
      stream: "stdout",
      chunk: formatNativeRunLogEvent(events[0]!),
      ts: "then",
      seq: 1,
      sourceCursor: cursors[0]!.cursor,
    });
    await a.flush!(h);
    await receipt.committed;
    const b = f.store(),
      successor = await b.begin(f.begin);
    let seq = successor.initialSequence!;
    const exporter = createNativeRunLogExporter({
      db,
      companyId: f.binding.companyId,
      runId: f.binding.runId,
      afterCursor: successor.initialSourceCursor!,
      enqueue: async (sourceCursor, chunk) => {
        const queued = await b.enqueue!(successor, {
          stream: "stdout",
          chunk,
          ts: "now",
          seq: ++seq,
          sourceCursor,
        });
        void queued.committed.catch(() => undefined);
      },
      flush: () => b.flush!(successor),
    });
    const third = await f.port.appendEvent(events[2]!);
    await exporter.record(third.cursor, formatNativeRunLogEvent(events[2]!));
    await exporter.record(cursors[0]!.cursor, formatNativeRunLogEvent(events[0]!));
    await b.finalize(successor);
    const entries = (await b.read(successor)).content
      .trim()
      .split("\n")
      .map((line) => JSON.parse(JSON.parse(line).chunk).event);
    expect(entries.map((event) => event.sourceSeq)).toEqual([1, 2, 3]);
    expect(
      await db
        .select()
        .from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, f.binding.runId)),
    ).toHaveLength(3);
  });
  it("repairs a settled run on demand after its controller lease expires, without extending source retention", async () => {
    const f = await fixture(),
      a = f.store(),
      h = await a.begin(f.begin);
    await f.port.appendEvent(f.event(1));
    await db.execute(
      sql`update heartbeat_runs set status='succeeded', log_store='s3_segments', log_ref=${h.logRef} where id=${f.binding.runId}`,
    );
    await db.execute(
      sql`insert into native_run_finalizations values(${f.binding.runId},${f.binding.companyId},now()+interval '1 minute')`,
    );
    const b = f.store();
    await recoverSettledNativeRunLog(db, b, h.logRef, async () => ({ enabled: false }));
    expect((await b.read(h)).content).toBe("");
    await db.execute(
      sql`update native_run_finalizations set lease_expires_at=now()-interval '1 second' where run_id=${f.binding.runId}`,
    );
    await Promise.all(
      [1, 2].map(() =>
        recoverSettledNativeRunLog(db, b, h.logRef, async () => ({ enabled: false })),
      ),
    );
    expect((await b.read(h)).content.trim().split("\n")).toHaveLength(1);
    const [run] = await db
      .select({ bytes: heartbeatRuns.logBytes })
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, f.binding.runId));
    expect(run!.bytes).toBeGreaterThan(0);
  });
  it.each(["hash", "payload", "identity"])(
    "rejects a corrupt canonical source %s without marking the partial archive complete",
    async (kind) => {
      const f = await fixture(),
        a = f.store(),
        h = await a.begin(f.begin);
      await f.port.appendEvent(f.event(1));
      if (kind === "hash")
        await db.execute(
          sql`update heartbeat_run_events set source_payload_sha256='wrong' where run_id=${f.binding.runId}`,
        );
      else if (kind === "payload")
        await db.execute(
          sql`update heartbeat_run_events set payload='{}'::jsonb where run_id=${f.binding.runId}`,
        );
      else
        await db.execute(
          sql`update heartbeat_run_events set source_instance_id='wrong' where run_id=${f.binding.runId}`,
        );
      await db.execute(
        sql`update heartbeat_runs set status='succeeded', log_store='s3_segments', log_ref=${h.logRef} where id=${f.binding.runId}`,
      );
      await expect(
        recoverSettledNativeRunLog(db, f.store(), h.logRef, async () => ({ enabled: false })),
      ).rejects.toThrow("integrity");
      const [run] = await db
        .select({ bytes: heartbeatRuns.logBytes })
        .from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, f.binding.runId));
      expect(run!.bytes).toBeNull();
    },
  );
  it("ignores credential and retained cleanup projections when replaying canonical log sources", async () => {
    const f = await fixture(),
      a = f.store(),
      h = await a.begin(f.begin);
    await f.port.appendEvent(f.event(1));
    const credential = (sourceSeq: number): PrpEvent => ({
      ...f.event(sourceSeq),
      schema: "paperclip.prp.event.v3",
      schemaVersion: 3,
      priority: 0,
      eventType: "auth.credentials.updated",
      payload: {
        schema: "paperclip.auth.credentials.updated.v1",
        provider: "codex",
        bindingId: "test-auth",
        revision: 1,
        detection: "credential_store",
      },
    });
    await f.port.appendEvent(credential(2));
    await db.execute(sql`update heartbeat_runs set status='succeeded', log_store='s3_segments', log_ref=${h.logRef},
      native_session_id=${f.binding.sessionId}, runner_instance_id=${f.binding.sourceInstanceId} where id=${f.binding.runId}`);
    await appendNativeCredentialUpdate(db, {
      companyId: f.binding.companyId,
      agentId: f.binding.agentId,
      normalizedSessionId: f.binding.sessionId,
      runnerInstanceId: f.binding.sourceInstanceId,
      event: credential(20),
    });
    await appendRetainedNativeCleanupEvent(db, {
      companyId: f.binding.companyId,
      agentId: f.binding.agentId,
      runId: f.binding.runId,
      nativeSessionId: f.binding.sessionId,
      runnerInstanceId: f.binding.sourceInstanceId,
      requestId: "test-cleanup",
      event: f.event(21),
    });
    await appendHeartbeatRunEvent(db, {
      companyId: f.binding.companyId,
      agentId: f.binding.agentId,
      runId: f.binding.runId,
      eventType: "workspace.diff.recorded",
      payload: { complete: true },
      nativeSource: {
        sourceInstanceId: "provider-trace-reproject:test",
        sourceEventId: "provider-trace-reproject:test:change",
        sourceSeq: 1,
        protocolSchemaVersion: 1,
        canonicalPayload: { complete: true },
      },
    });
    const b = f.store();
    await recoverSettledNativeRunLog(db, b, h.logRef, async () => ({ enabled: false }));
    const entries = (await b.read(h)).content.trim().split("\n");
    expect(entries).toHaveLength(2);
    expect(JSON.parse(JSON.parse(entries[0]!).chunk).event.sourceSeq).toBe(1);
    expect(JSON.parse(JSON.parse(entries[1]!).chunk).event.eventType).toBe(
      "auth.credentials.updated",
    );
    const [run] = await db
      .select({ bytes: heartbeatRuns.logBytes })
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, f.binding.runId));
    expect(run!.bytes).toBeGreaterThan(0);
  });
  it("aborts in-flight archive writes when its last reader cancels, then resumes without loss", async () => {
    const f = await fixture(),
      a = f.store(),
      h = await a.begin(f.begin),
      baseline = idleWorkSnapshot().active;
    await f.port.appendEvent(f.event(1));
    await db.execute(
      sql`update heartbeat_runs set status='succeeded', log_store='s3_segments', log_ref=${h.logRef} where id=${f.binding.runId}`,
    );
    let entered = false,
      aborted = false;
    const blocked: StorageProvider = {
      ...f.provider,
      async putObjectConditional(input) {
        if (input.objectKey.includes("/objects/")) {
          entered = true;
          await new Promise<void>((_resolve, reject) =>
            input.signal!.addEventListener(
              "abort",
              () => {
                aborted = true;
                reject(input.signal!.reason);
              },
              { once: true },
            ),
          );
        }
        return f.provider.putObjectConditional!(input);
      },
    };
    const controller = new AbortController();
    const repairing = recoverSettledNativeRunLog(
      db,
      f.store(blocked),
      h.logRef,
      async () => ({ enabled: false }),
      controller.signal,
    );
    const rejected = expect(repairing).rejects.toThrow("reader cancelled");
    const lastReader = new AbortController();
    const joined = recoverSettledNativeRunLog(
      db,
      f.store(blocked),
      h.logRef,
      async () => ({ enabled: false }),
      lastReader.signal,
    );
    const joinedRejected = expect(joined).rejects.toThrow("last reader cancelled");
    await vi.waitFor(() => expect(entered).toBe(true));
    controller.abort(new Error("reader cancelled"));
    await rejected;
    expect(aborted).toBe(false);
    lastReader.abort(new Error("last reader cancelled"));
    await joinedRejected;
    await vi.waitFor(() => {
      expect(aborted).toBe(true);
      expect(idleWorkSnapshot().active).toBe(baseline);
    });
    const b = f.store();
    await vi.waitFor(async () => {
      await recoverSettledNativeRunLog(db, b, h.logRef, async () => ({ enabled: false }));
    });
    expect((await b.read(h)).content.trim().split("\n")).toHaveLength(1);
  });
  it("redacts the existing agent identity and registered secrets before publishing recovered native output", async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "e".repeat(64));
    const f = await fixture();
    const keys = generateKeyPairSync("ed25519"),
      privateKeyPem = keys.privateKey.export({ type: "pkcs8", format: "pem" }).toString();
    const publicKeyPem = keys.publicKey.export({ type: "spki", format: "pem" }).toString();
    const keyId = `sha256:${createHash("sha256")
      .update(keys.publicKey.export({ type: "spki", format: "der" }))
      .digest("base64url")}`;
    const encrypted = await localEncryptedProvider.createSecret({ value: privateKeyPem });
    await db.insert(agentIdentityKeys).values({
      agentId: f.binding.agentId,
      companyId: f.binding.companyId,
      algorithm: "Ed25519",
      keyId,
      publicKeyPem,
      privateKeyMaterial: encrypted.material,
    });
    const secret = "registered-native-fixture-secret";
    const redactor = createAgentIdentityRedactor(privateKeyPem);
    redactor.values.push(secret);
    const run = {
      id: f.binding.runId,
      companyId: f.binding.companyId,
      agentId: f.binding.agentId,
      status: "running",
      runtimeMode: "native",
      logStore: null,
      logRef: null,
      logBytes: null,
      lastOutputSeq: 0,
      lastOutputAt: null,
    } as typeof heartbeatRuns.$inferSelect;
    const output = createHeartbeatRunOutput(db, {
      run,
      runId: run.id,
      issueId: null,
      runLogStore: f.store(),
      identityRedactor: redactor,
      secretKeys: new Set(),
      runtimeLogSecretValues: [secret],
      appendRunEvent: async () => undefined,
      getCurrentUserRedactionOptions: async () => ({ enabled: false }),
    });
    await output.begin(run);
    const h = output.handle!;
    await f.port.appendEvent({ ...f.event(1), payload: { text: `${privateKeyPem}\n${secret}` } });
    await db.execute(
      sql`update heartbeat_runs set status='succeeded', log_store='s3_segments',log_ref=${h.logRef} where id=${f.binding.runId}`,
    );
    const b = f.store();
    await recoverSettledNativeRunLog(db, b, h.logRef, async () => ({ enabled: false }));
    const content = (await b.read(h)).content;
    expect(content).not.toContain(privateKeyPem.split("\n")[1]!);
    expect(content).not.toContain(secret);
    expect(content).toContain("REDACTED");
    const [snapshot] = await db
      .select({ context: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, f.binding.runId));
    expect(JSON.stringify(snapshot!.context)).not.toContain(privateKeyPem.split("\n")[1]!);
  });
  it("serves the published snapshot when another writer wins a repair claim", async () => {
    const f = await fixture(),
      a = f.store(),
      h = await a.begin(f.begin);
    const event = f.event(1),
      receipt = await f.port.appendEvent(event);
    const queued = await a.enqueue!(h, {
      stream: "stdout",
      chunk: formatNativeRunLogEvent(event),
      ts: "then",
      seq: 1,
      sourceCursor: receipt.cursor,
    });
    await a.flush!(h);
    await queued.committed;
    await f.port.appendEvent(f.event(2));
    await db.execute(
      sql`update heartbeat_runs set status='succeeded',log_store='s3_segments',log_ref=${h.logRef} where id=${f.binding.runId}`,
    );
    let enter!: () => void, release!: () => void;
    const entered = new Promise<void>((resolve) => {
        enter = resolve;
      }),
      blocked = new Promise<void>((resolve) => {
        release = resolve;
      });
    const store = {
      ...f.store(),
      async begin() {
        enter();
        await blocked;
        throw new ObjectJournalConflictError();
      },
    };
    const repairing = recoverSettledNativeRunLog(db, store, h.logRef, async () => ({
      enabled: false,
    }));
    const rejected = expect(repairing).rejects.toBeInstanceOf(ObjectJournalConflictError);
    await entered;
    const read = readRecoverableRunLog(db, store, h);
    release();
    await rejected;
    expect((await read).content.trim().split("\n")).toHaveLength(1);
    await a.finalize(h);
  });
  it("journals eligible native spans only after S3 commit while DB rows advance and paginate without gaps", async () => {
    vi.stubEnv("PAPERCLIP_RUN_LOG_SPANS_IN_S3", "true");
    const f = await fixture();
    let enterUpload!: () => void;
    let releaseUpload!: () => void;
    const uploadEntered = new Promise<void>(resolve => { enterUpload = resolve; });
    const uploadReleased = new Promise<void>(resolve => { releaseUpload = resolve; });
    let paused = false;
    const gatedProvider: StorageProvider = {
      ...f.provider,
      async putObjectConditional(input) {
        if (!paused && /\/objects\/[a-f0-9]{64}$/.test(input.objectKey)) {
          paused = true;
          enterUpload();
          await uploadReleased;
        }
        return f.provider.putObjectConditional!(input);
      },
    };
    const store = f.store(gatedProvider);
    const output = outputFor(f, store);
    const callbacks = await output.begin(runRow(f));
    const handle = output.handle!;
    expect(callbacks.onSpanEvent).toBeTypeOf("function");
    await callbacks.onSpanEvent!(spanEvent("heartbeat.queue", "ok"));
    let observedCursor = 0;
    let beforeProjection: Awaited<ReturnType<typeof mergedEventPages>> = [];
    const flushing = store.flush!(handle);
    try {
      await uploadEntered;
      await callbacks.onDeferredSpanEvents!([spanEvent("runner.ingress.acquire", "failed")]);
      await callbacks.onAdapterEvent({
        eventType: "lifecycle",
        stream: "system",
        level: "info",
        message: "control while S3 span upload is pending",
        payload: { reason: "s3_span_upload_pending" },
      });
      const trace = createNativeRunTrace({
        runId: f.binding.runId,
        onEvent: callbacks.onAdapterEvent,
        onSpanEvent: callbacks.onSpanEvent,
        onDeferredSpanEvents: callbacks.onDeferredSpanEvents,
      });
      const launchStartedAtMs = Date.now();
      recordNativeRunnerStartupStep(trace, {
        name: "runner.process.launch",
        mode: "bootstrap",
        startedAtMs: launchStartedAtMs,
        endedAtMs: launchStartedAtMs + 5,
        outcome: "ok",
      });
      await trace.finish("ok");
      const [during] = await db.select({
        nextEventSeq: heartbeatRuns.nextEventSeq,
        logSpanIndex: heartbeatRuns.logSpanIndex,
      }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.binding.runId));
      expect(during!.nextEventSeq).toBe(4);
      expect(during!.logSpanIndex).toMatchObject({ attemptId: handle.attemptId, ranges: [] });
      const rows = await db.select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload })
        .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.binding.runId))
        .orderBy(asc(heartbeatRunEvents.seq));
      expect(rows.map(row => row.seq)).toEqual([1, 2, 3]);
      expect(rows.map(row => row.payload?.span)).toEqual([
        "runner.ingress.acquire",
        undefined,
        "runner.process.launch",
      ]);
      beforeProjection = await mergedEventPages(f, store, 0, 2);
      expect(beforeProjection.map(event => event.seq)).toEqual([1, 2, 3]);
      observedCursor = beforeProjection[beforeProjection.length - 1]!.seq;
    } finally {
      releaseUpload();
    }
    await flushing;
    await store.finalize(handle, { computeDigest: false });
    let snapshot = await spanSnapshot(f);
    expect(snapshot.logSpanIndex).toMatchObject({
      attemptId: handle.attemptId,
      ranges: [
        { offset: 0, count: 1, firstSeq: 4 },
        { count: 1, firstSeq: 5 },
      ],
    });
    const ranges = snapshot.logSpanIndex!.ranges;
    expect(ranges[1]!.offset).toBe(ranges[0]!.offset + ranges[0]!.length);
    const firstRecord = await store.read(handle, { offset: ranges[0]!.offset, limitBytes: ranges[0]!.length });
    expect(Buffer.byteLength(firstRecord.content)).toBe(ranges[0]!.length);
    expect(firstRecord.nextOffset).toBe(ranges[0]!.offset + ranges[0]!.length);
    expect(JSON.parse(firstRecord.content)).toMatchObject({
      attemptId: handle.attemptId,
      stream: "system",
      chunk: "",
      spanEvents: [{ payload: { span: "heartbeat.queue" } }],
    });
    const archived = await readRunSpanEvents(snapshot, { store });
    expect(archived.map(event => [event.seq, event.payload?.span])).toEqual([
      [4, "heartbeat.queue"],
      [5, "task.provider_session.measured"],
    ]);
    expect(snapshot.logSpanIndex?.spanCount).toBe(2);
    const records = await Promise.all(ranges.map(async range => {
      const result = await store.read(handle, { offset: range.offset, limitBytes: range.length });
      return JSON.parse(result.content) as { ts: string };
    }));
    const latestSpanAt = records.map(record => record.ts).sort().at(-1)!;
    const livenessStats = await spanLivenessStats(f);
    expect(livenessStats.spanCount).toBe(2);
    expect(livenessStats.latestSpanAt?.toISOString()).toBe(latestSpanAt);
    await callbacks.onAdapterEvent({
      eventType: "lifecycle",
      stream: "system",
      message: "later valid DB event",
      payload: { reason: "after_span_commit" },
    });
    snapshot = await spanSnapshot(f);
    expect(snapshot.nextEventSeq).toBe(7);
    await db.update(heartbeatRuns).set({
      status: "failed",
      errorCode: "native_session_interrupted",
      error: "Native session interrupted during runner ingress",
    }).where(eq(heartbeatRuns.id, f.binding.runId));
    const failureStage = await readRunFailureStage(db, f.binding.companyId, f.binding.runId);
    expect(failureStage).toMatchObject({ failedStage: "runner.ingress.acquire", previousSessionUnconfirmed: false });
    expect(classifiedRunFailure({ errorCode: "native_session_interrupted", ...failureStage }).code)
      .toBe("agent_machine_unreachable");
    const resumedEvents = await mergedEventPages(f, store, observedCursor, 2);
    expect(resumedEvents.map(event => event.seq)).toEqual([4, 5, 6]);
    const observedEvents = [...beforeProjection, ...resumedEvents];
    expect(observedEvents.map(event => event.seq)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(new Set(observedEvents.map(event => event.seq)).size).toBe(observedEvents.length);
    expect(beforeProjection[2]).toMatchObject({
      eventType: "run.performance.span",
      message: expect.stringMatching(/^runner span: runner\.process\.launch \(\d+\.\dms\)$/),
      payload: { span: "runner.process.launch", outcome: "ok" },
    });
    expect(resumedEvents.at(-1)).toMatchObject({ eventType: "lifecycle", message: "later valid DB event" });
  });
  it("skips a committed span receipt after writer loss and reads the successor batch", async () => {
    vi.stubEnv("PAPERCLIP_RUN_LOG_SPANS_IN_S3", "true");
    const f = await fixture();
    const successorAttemptId = randomUUID();
    let interruptBeforeReceipt = false;
    let headCommitted = false;
    let resolveHeadCommit!: () => void;
    const committedHead = new Promise<void>(resolve => { resolveHeadCommit = resolve; });
    const ownerLossProvider: StorageProvider = {
      ...f.provider,
      async putObjectConditional(input) {
        const result = await f.provider.putObjectConditional!(input);
        if (interruptBeforeReceipt && input.ifMatch && input.objectKey.endsWith("/head.json")) {
          interruptBeforeReceipt = false;
          await db.update(heartbeatRuns).set({
            logSpanIndex: { attemptId: successorAttemptId, ranges: [] },
          }).where(eq(heartbeatRuns.id, f.binding.runId));
          headCommitted = true;
          resolveHeadCommit();
        }
        return result;
      },
    };
    let resolveFailure!: () => void;
    const failureRecorded = new Promise<void>(resolve => { resolveFailure = resolve; });
    const oldStore = f.store(ownerLossProvider);
    const oldOutput = outputFor(f, oldStore, resolveFailure);
    const oldCallbacks = await oldOutput.begin(runRow(f));
    const oldHandle = oldOutput.handle!;
    await oldCallbacks.onSpanEvent!(spanEvent("heartbeat.queue.orphan", "ok"));
    interruptBeforeReceipt = true;
    await oldStore.flush!(oldHandle);
    await committedHead;
    expect(headCommitted).toBe(true);
    await oldStore.finalize(oldHandle, { computeDigest: false });
    await failureRecorded;
    const orphaned = await oldStore.read(oldHandle, { offset: 0, limitBytes: 256_000 });
    const orphanedRecord = JSON.parse(orphaned.content) as { spanEvents: Array<{ payload: { span: string } }> };
    expect(orphanedRecord.spanEvents[0]?.payload.span).toBe("heartbeat.queue.orphan");
    const orphanedBytes = Buffer.byteLength(orphaned.content);
    const lostReceipt = await spanSnapshot(f);
    expect(lostReceipt.logSpanIndex).toMatchObject({ attemptId: successorAttemptId, ranges: [] });
    expect(await spanLivenessStats(f)).toEqual({ spanCount: 0, latestSpanAt: null });
    const successorStore = f.store();
    const successorRun = await persistedRunRow(f);
    const successorOutput = outputFor(f, successorStore, undefined, successorRun);
    const successorCallbacks = await successorOutput.begin(successorRun);
    const successorHandle = successorOutput.handle!;
    await successorCallbacks.onSpanEvent!(spanEvent("heartbeat.queue.successor", "ok"));
    await successorStore.finalize(successorHandle, { computeDigest: false });
    const successorSnapshot = await spanSnapshot(f);
    expect(successorSnapshot.logSpanIndex).toMatchObject({
      attemptId: successorHandle.attemptId,
      spanCount: 1,
      ranges: [{ offset: orphanedBytes, count: 1, firstSeq: 2 }],
    });
    const successorSpans = await readRunSpanEvents(successorSnapshot, { store: successorStore });
    expect(successorSpans.map(event => [event.seq, event.payload?.span])).toEqual([
      [2, "heartbeat.queue.successor"],
    ]);
    const [successorRange] = successorSnapshot.logSpanIndex!.ranges;
    const successorRecord = await successorStore.read(successorHandle, {
      offset: successorRange!.offset,
      limitBytes: successorRange!.length,
    });
    const latestSpanAt = (JSON.parse(successorRecord.content) as { ts: string }).ts;
    const livenessStats = await spanLivenessStats(f);
    expect(livenessStats.spanCount).toBe(1);
    expect(livenessStats.latestSpanAt?.toISOString()).toBe(latestSpanAt);
    await successorCallbacks.onAdapterEvent({
      eventType: "lifecycle",
      stream: "system",
      message: "valid DB event after successor span",
      payload: { reason: "after_successor_span" },
    });
    const events = await mergedEventPages(f, successorStore, 0, 2);
    expect(events.map(event => event.seq)).toEqual([1, 2, 3]);
    expect(events.map(event => event.payload?.span)).toEqual([
      undefined,
      "heartbeat.queue.successor",
      undefined,
    ]);
    expect(events[2]?.message).toBe("valid DB event after successor span");
  });
  it.each([
    { shape: "a nonempty zero-output prefix that cannot be proved", sequence: 0, sourceDelta: 0, verified: false },
    { shape: "a verified zero-output prefix claiming a source cursor", sequence: 0, sourceDelta: 0, verified: true },
    { shape: "a verified positive sequence claiming a missing source cursor", sequence: 1, sourceDelta: 1, verified: true },
  ])("rejects $shape on restart", async ({ sequence, sourceDelta, verified }) => {
    const f = await fixture();
    const source = f.event(1);
    const { cursor } = await f.port.appendEvent(source);
    const watermark = verified ? cursor + sourceDelta : 0;
    const { companyId, agentId, runId } = f.binding;
    const journal = createObjectByteJournal({ provider: f.provider, prefix: `logs/segments-v1/${companyId}/${agentId}/${runId}` });
    const writer = await journal.claim({ assertAuthority: async () => undefined });
    const bytes = Buffer.from(verified
      ? `${JSON.stringify({ ts: source.emittedAt, stream: "stdout", chunk: formatNativeRunLogEvent(source) })}\n`
      : "not a complete NDJSON record\n");
    const written = await journal.append(writer, bytes, undefined, sequence, watermark);
    if (verified) await journal.recordVerifiedSourcePrefix(written, watermark);
    const store = f.store();
    const handle = await store.begin(f.begin);
    expect(handle).toMatchObject({ initialBytes: bytes.length, initialSequence: sequence,
      initialSourceCursor: watermark, initialSourcePrefixVerified: verified });
    await expect(nativeRunLogPrefixCursor({ db, companyId, runId, store, handle, redactChunks: chunk => [chunk] }))
      .rejects.toThrow("native_log_source_coverage_unproven");
    await store.finalize(handle, { computeDigest: false });
  });
  it("keeps native spans in DB when S3 span journaling is disabled", async () => {
    vi.stubEnv("PAPERCLIP_RUN_LOG_SPANS_IN_S3", "false");
    const f = await fixture();
    const store = f.store();
    const output = outputFor(f, store);
    const callbacks = await output.begin(runRow(f));
    expect(callbacks.onSpanEvent).toBeUndefined();
    const trace = createNativeRunTrace({
      runId: f.binding.runId,
      onEvent: callbacks.onAdapterEvent,
      onSpanEvent: callbacks.onSpanEvent,
      onDeferredSpanEvents: callbacks.onDeferredSpanEvents,
    });
    await trace.record({ name: "heartbeat.queue", startedAtMs: 1, endedAtMs: 2, outcome: "ok" });
    await trace.record({ name: "provider.session.load", startedAtMs: 3, endedAtMs: 4, outcome: "failed" });
    await callbacks.onDeferredSpanEvents!([spanEvent("runner.process.launch", "ok")]);
    await trace.finish("ok");
    await store.finalize(output.handle!, { computeDigest: false });
    const rows = await db.select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload })
      .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.binding.runId))
      .orderBy(asc(heartbeatRunEvents.seq));
    expect(rows.map(row => row.payload?.span)).toEqual([
      "heartbeat.queue",
      "provider.session.load",
      "runner.process.launch",
      "task.provider_session.measured",
    ]);
    const snapshot = await spanSnapshot(f);
    expect(snapshot.logSpanIndex).toBeNull();
    expect(await readRunSpanEvents(snapshot, { store })).toEqual([]);
  });
  it("does not reserve span sequences when S3 refuses the conditional head and serves later DB rows", async () => {
    vi.stubEnv("PAPERCLIP_RUN_LOG_SPANS_IN_S3", "true");
    const f = await fixture();
    let refuseHead = false;
    const refusals: string[] = [];
    const refusingProvider: StorageProvider = {
      ...f.provider,
      async putObjectConditional(input) {
        if (refuseHead && input.ifMatch && input.objectKey.endsWith("/head.json")) {
          refuseHead = false;
          refusals.push(input.objectKey);
          throw Object.assign(new Error("S3 conditional head refused"), {
            name: "PreconditionFailed",
            $metadata: { httpStatusCode: 412 },
          });
        }
        return f.provider.putObjectConditional!(input);
      },
    };
    const store = f.store(refusingProvider);
    let resolveFailure!: () => void;
    const failureRecorded = new Promise<void>(resolve => { resolveFailure = resolve; });
    const output = outputFor(f, store, resolveFailure);
    const callbacks = await output.begin(runRow(f));
    const handle = output.handle!;
    refuseHead = true;
    await callbacks.onSpanEvent!(spanEvent("heartbeat.queue", "ok"));
    await expect(store.flush!(handle)).rejects.toBeInstanceOf(ObjectJournalConflictError);
    await failureRecorded;
    expect(refusals).toHaveLength(1);
    const [failed] = await db.select({
      nextEventSeq: heartbeatRuns.nextEventSeq,
      logSpanIndex: heartbeatRuns.logSpanIndex,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.binding.runId));
    expect(failed!.logSpanIndex).toMatchObject({ attemptId: handle.attemptId, ranges: [] });
    const beforeLaterEvent = failed!.nextEventSeq;
    await callbacks.onAdapterEvent({
      eventType: "lifecycle",
      stream: "system",
      message: "later valid DB event",
      payload: { reason: "after_head_refusal" },
    });
    const [after] = await db.select({
      nextEventSeq: heartbeatRuns.nextEventSeq,
      logSpanIndex: heartbeatRuns.logSpanIndex,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.binding.runId));
    expect(after!.nextEventSeq).toBe(beforeLaterEvent + 1);
    expect(after!.logSpanIndex).toMatchObject({ attemptId: handle.attemptId, ranges: [] });
    expect(await spanLivenessStats(f)).toEqual({ spanCount: 0, latestSpanAt: null });
    const rows = await db.select({ seq: heartbeatRunEvents.seq, message: heartbeatRunEvents.message })
      .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.binding.runId))
      .orderBy(asc(heartbeatRunEvents.seq));
    expect(rows.map(row => row.seq)).toEqual(Array.from({ length: rows.length }, (_, index) => index + 1));
    expect(rows.at(-1)?.message).toBe("later valid DB event");
    const snapshot = await spanSnapshot(f);
    const missingEvidence = {
      ...snapshot,
      nextEventSeq: snapshot.nextEventSeq + 1,
      logSpanIndex: {
        attemptId: handle.attemptId!,
        ranges: [{ offset: 0, length: 1, count: 1, firstSeq: snapshot.nextEventSeq }],
      },
    };
    await expect(readRunSpanEvents(missingEvidence, { store })).rejects.toMatchObject({
      status: 503,
      details: { code: "run_span_events_unavailable" },
    });
    await store.finalize(handle, { computeDigest: false });
  });
});

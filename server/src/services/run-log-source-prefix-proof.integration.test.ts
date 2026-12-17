// test-budget:allow-standalone-db: fork-only RED for the server's composed run-log store over a real S3 backend and real Postgres; upstream suites stay unedited
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { S3Client, CreateBucketCommand, DeleteBucketCommand, DeleteObjectsCommand, ListObjectsV2Command } from "@aws-sdk/client-s3";
import { agents, companies, createDb, heartbeatRuns, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import type { RunLogHandle, RunLogStore } from "./run-log-store.js";
import { createNativeRunLogExporter, nativeRunLogPrefixCursor } from "./native-runtime/native-run-log-export.js";
import { PaperclipControlPlanePort } from "./native-runtime/paperclip-control-plane-port.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";

// Ours (#23520). A run that outlives its server is re-attached by the next one, whose writer claims the same object log.
// It may append native records only after it knows the inherited log is an exact prefix of the run's events: either the
// last writer left a proof for that exact log, or it re-reads and checks the whole log (megabytes for a long run), and
// one failed check drops every native record for the rest of the run. The proof is written by the object store; the
// server reaches that store only through getRunLogStore's composed store. Real S3 (PAPERCLIP_LOG_TEST_S3_ENDPOINT, a
// loopback backend), real Postgres, the server's own store from instance configuration, and the calls the run output
// makes (run-output.ts): the prefix check when the native exporter is built, then the exporter.
const endpoint = process.env.PAPERCLIP_LOG_TEST_S3_ENDPOINT;
describe.skipIf(!endpoint)("the server's run log store leaves the proof a re-attached writer of the same run needs", () => {
  const bucket = `pc-prefix-proof-${randomUUID()}`;
  const saved = new Map<string, string | undefined>();
  const setEnv = (key: string, value: string | undefined) => {
    if (!saved.has(key)) saved.set(key, process.env[key]);
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  };
  let client: S3Client, directory: string, store: RunLogStore, database: EmbeddedPostgresTestDatabase, db: Db;
  let bucketCreated = false;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("run-log-source-prefix-proof-");
    db = createDb(database.connectionString);
    directory = await fs.mkdtemp(path.join(tmpdir(), "run-log-prefix-proof-"));
    // The instance's own storage settings, as a deployment sets them; nothing else selects the store.
    setEnv("PAPERCLIP_HOME", directory);
    setEnv("PAPERCLIP_CONFIG", path.join(directory, "config.json"));
    setEnv("PAPERCLIP_DISABLE_CWD_ENV_FILE", "true");
    setEnv("RUN_LOG_BASE_PATH", path.join(directory, "logs"));
    for (const key of ["RUN_LOG_STORE", "PROVIDER_TRACE_STORE", "RUN_LOG_S3_BUCKET", "RUN_LOG_S3_PREFIX", "PROVIDER_TRACE_S3_PREFIX"])
      setEnv(key, undefined);
    setEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    setEnv("PAPERCLIP_STORAGE_S3_BUCKET", bucket);
    setEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    setEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint!);
    setEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    setEnv("PAPERCLIP_STORAGE_S3_PREFIX", "main");
    client = new S3Client({ endpoint, region: "us-east-1", forcePathStyle: true });
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    bucketCreated = true;
    const { getRunLogStore } = await import("./run-log-store.js");
    store = getRunLogStore();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    if (client && bucketCreated) {
      for (;;) {
        const page = await client.send(new ListObjectsV2Command({ Bucket: bucket }));
        if (!page.Contents?.length) break;
        await client.send(new DeleteObjectsCommand({ Bucket: bucket,
          Delete: { Objects: page.Contents.map(item => ({ Key: item.Key! })) } }));
      }
      await client.send(new DeleteBucketCommand({ Bucket: bucket }));
      client.destroy();
    }
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    for (const [key, value] of saved) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

  /** A running native run, its Runner binding and a writer of its log, as an executing server holds them. */
  async function nativeRun() {
    const binding = {
      companyId: randomUUID(), runId: randomUUID(), agentId: randomUUID(), sessionId: randomUUID(), issueId: randomUUID(),
      sourceInstanceId: randomUUID(), controlPlaneSourceInstanceId: randomUUID(), completionContractId: randomUUID(),
      completionContractSha256: "test",
    };
    await db.insert(companies).values({ id: binding.companyId, name: "Prefix proof", issuePrefix: `PP${binding.companyId.slice(0, 4).toUpperCase()}` });
    await db.insert(agents).values({ id: binding.agentId, companyId: binding.companyId, name: "Runner", role: "engineer",
      status: "running", adapterType: "paperclip_runner" });
    await db.insert(heartbeatRuns).values({ id: binding.runId, companyId: binding.companyId, agentId: binding.agentId,
      status: "running", runtimeMode: "native", invocationSource: "on_demand" });
    const port = new PaperclipControlPlanePort(db, binding);
    const event = (seq: number): PrpEvent => ({
      schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceInstanceId: binding.sourceInstanceId,
      sourceEventId: `${binding.sourceInstanceId}:${seq}`, sourceSeq: seq, sourceKind: "runner", runId: binding.runId,
      normalizedSessionId: binding.sessionId, eventType: "item.delta", priority: 2, emittedAt: new Date().toISOString(),
      payload: { text: `step ${seq}` },
    });
    return { binding, port, event, ids: { companyId: binding.companyId, agentId: binding.agentId, runId: binding.runId } };
  }

  /** A server's writer of the run's log and its native exporter, built the way the run output builds them. */
  async function writer(ids: { companyId: string; agentId: string; runId: string }, newRun: boolean) {
    const handle = await store.begin({ ...ids, ...(newRun ? { newRun: true } : {}), assertWriterAuthority: async () => undefined,
      publishAdmittedBytesPastAbort: true });
    let seq = handle.initialSequence ?? 0;
    const append = async (chunk: string, sourceCursor: number | undefined, preservesSourceCoverage: boolean) => {
      const { committed } = await store.enqueue!(handle, { stream: "stdout", chunk, ts: new Date().toISOString(), seq: ++seq,
        ...(sourceCursor === undefined ? {} : { sourceCursor }), preservesSourceCoverage });
      void committed.catch(() => undefined);
    };
    const afterCursor = await nativeRunLogPrefixCursor({ db, companyId: ids.companyId, runId: ids.runId, store, handle,
      redactChunks: chunk => [chunk] });
    const exporter = createNativeRunLogExporter({ db, companyId: ids.companyId, runId: ids.runId, afterCursor,
      enqueue: (cursor, chunk) => append(chunk, cursor, true), flush: () => store.flush!(handle) });
    return { handle, afterCursor, exporter, append };
  }

  async function proofs(handle: RunLogHandle) {
    const page = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: `main/run-logs/segments-v1/${handle.logRef}/` }));
    return (page.Contents ?? []).map(item => item.Key!).filter(key => key.includes("/source-prefix-proof-v1-"));
  }

  it("RED: after the first server wrote native records, the next server's writer of the run takes the proven prefix", async () => {
    const run = await nativeRun();
    const first = await writer(run.ids, true);
    expect(first.handle.store).toBe("s3_segments");
    const cursors: number[] = [];
    for (const seq of [1, 2]) cursors.push((await run.port.appendEvent(run.event(seq))).cursor);
    // The run's native records as the exporter publishes them from the run's events.
    await first.exporter.recover();
    await first.append("[paperclip] a plain diagnostic line\n", undefined, true);
    await store.flush!(first.handle);

    // The restart: the next server re-attaches the run and claims its log while the first writer is still open.
    const next = await writer(run.ids, false);
    const observed = {
      proofs: (await proofs(next.handle)).length > 0,
      inheritedPrefixVerified: next.handle.initialSourcePrefixVerified === true,
      inheritedCursor: next.handle.initialSourceCursor,
      afterCursor: next.afterCursor,
    };
    process.stdout.write(`PREFIX_PROOF ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ proofs: true, inheritedPrefixVerified: true, inheritedCursor: cursors[1], afterCursor: cursors[1] });

    // What must still work: the next writer appends the run's later native records after the inherited ones.
    await run.port.appendEvent(run.event(3));
    await next.exporter.recover();
    await store.finalize(next.handle);
    const native = (await store.read(next.handle)).content.trim().split("\n")
      .map(line => JSON.parse(line).chunk as string).filter(chunk => chunk.includes("paperclip.prp.event"))
      .map(chunk => JSON.parse(chunk).event.sourceSeq);
    expect(native).toEqual([1, 2, 3]);
  }, 120_000);

  it("a log holding a native-looking line that is not the run's own record is never proven: the next writer re-checks it", async () => {
    const run = await nativeRun();
    const first = await writer(run.ids, true);
    await run.port.appendEvent(run.event(1));
    await first.exporter.recover();
    // Output of the run's process that merely looks like a native record (run-output.ts marks it as not preserving coverage).
    await first.append(`${JSON.stringify({ type: "paperclip.prp.event", event: { note: "printed by the agent" } })}\n`, undefined, false);
    await store.flush!(first.handle);
    const next = await store.begin({ ...run.ids, assertWriterAuthority: async () => undefined, publishAdmittedBytesPastAbort: true });
    const observed = { inheritedPrefixVerified: next.initialSourcePrefixVerified === true };
    process.stdout.write(`PREFIX_UNPROVEN ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ inheritedPrefixVerified: false });
    await store.finalize(next);
  }, 120_000);
});

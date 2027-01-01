// test-budget:allow-standalone-db: fork-only REDs for the server's composed run-log store over a real S3 backend and real Postgres; upstream suites stay unedited
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import { S3Client, CreateBucketCommand, DeleteBucketCommand, DeleteObjectsCommand, ListObjectsV2Command } from "@aws-sdk/client-s3";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import type { RunLogHandle, RunLogStore } from "./run-log-store.js";
import { createNativeRunLogExporter, formatNativeRunLogEvent, nativeRunLogPrefixCursor } from "./native-runtime/native-run-log-export.js";
import { PaperclipControlPlanePort } from "./native-runtime/paperclip-control-plane-port.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { createHeartbeatRunOutput } from "./heartbeat/run-output.js";
import { createAgentIdentityRedactor } from "./agent-identity-redaction.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";

// A run that outlives its server is re-attached by the next one, whose writer claims the same object log. It may append
// native records only after it knows the inherited log is an exact prefix of the run's events: either the last writer
// left a proof for that exact log, or it re-reads and checks the whole log (megabytes for a long run). The proof is
// written by the object store, which the server reaches only through getRunLogStore's composed store, and it is optional:
// a proof that cannot be recorded must cost only the proof, never log bytes or the run's native records. A run whose
// native records did stop reaching its log must not be recorded as complete.
//
// Real S3 (PAPERCLIP_LOG_TEST_S3_ENDPOINT, a loopback backend), real Postgres, the server's own store from instance
// configuration, and the calls the run output makes (run-output.ts). The store reaches S3 through a loopback HTTP hop that
// forwards every request unchanged, except where a case has it refuse a proof write (S3 AccessDenied) or hold the log
// head's reads unanswered, as a backend or a network can.
const endpoint = process.env.PAPERCLIP_LOG_TEST_S3_ENDPOINT;

async function faultHop(target: string) {
  const faults = { refuseProofWrites: false, holdHeadReads: false, loseHeadWriteReply: false, failHeadReads: false };
  const held = new Set<http.ServerResponse>();
  const upstream = new URL(target);
  const server = http.createServer((request, response) => {
    const url = request.url ?? "";
    if (faults.refuseProofWrites && request.method === "PUT" && url.includes("/source-prefix-proof-v1-")) {
      request.resume();
      response.writeHead(403, { "content-type": "application/xml" });
      response.end("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>");
      return;
    }
    // The next head write reaches S3 and lands, but its reply is lost; head reads then fail until the case clears them.
    const lostReply = faults.loseHeadWriteReply && request.method === "PUT" && /\/head\.json(?:\?|$)/u.test(url);
    if (lostReply) { faults.loseHeadWriteReply = false; faults.failHeadReads = true; }
    if (faults.failHeadReads && !lostReply && request.method === "GET" && /\/head\.json(?:\?|$)/u.test(url)) {
      request.resume();
      response.writeHead(503, { "content-type": "application/xml" });
      response.end("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>SlowDown</Code><Message>Slow Down</Message></Error>");
      return;
    }
    if (faults.holdHeadReads && request.method === "GET" && /\/head\.json(?:\?|$)/u.test(url)) {
      held.add(response);
      response.on("close", () => held.delete(response));
      request.resume();
      return;
    }
    const forward = http.request({ host: upstream.hostname, port: upstream.port, method: request.method, path: url,
      headers: request.headers }, answer => {
      if (lostReply) { answer.resume(); answer.on("end", () => response.destroy()); return; }
      response.writeHead(answer.statusCode ?? 502, answer.headers);
      answer.pipe(response);
    });
    forward.on("error", () => response.destroy());
    request.pipe(forward);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const release = () => { for (const response of held) response.destroy(); held.clear(); };
  return {
    endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    faults,
    release,
    /** Head reads held unanswered right now. */
    held: () => held.size,
    close: () => new Promise<void>(resolve => { release(); server.closeAllConnections(); server.close(() => resolve()); }),
  };
}

describe.skipIf(!endpoint)("the server's run log store and the proof a re-attached writer of the same run needs", () => {
  const bucket = `pc-prefix-proof-${randomUUID()}`;
  const saved = new Map<string, string | undefined>();
  const setEnv = (key: string, value: string | undefined) => {
    if (!saved.has(key)) saved.set(key, process.env[key]);
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  };
  let client: S3Client, directory: string, store: RunLogStore, database: EmbeddedPostgresTestDatabase, db: Db;
  let hop: Awaited<ReturnType<typeof faultHop>>;
  let bucketCreated = false;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("run-log-source-prefix-proof-");
    db = createDb(database.connectionString);
    directory = await fs.mkdtemp(path.join(tmpdir(), "run-log-prefix-proof-"));
    hop = await faultHop(endpoint!);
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
    setEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", hop.endpoint);
    setEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    setEnv("PAPERCLIP_STORAGE_S3_PREFIX", "main");
    client = new S3Client({ endpoint, region: "us-east-1", forcePathStyle: true });
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    bucketCreated = true;
    const { getRunLogStore } = await import("./run-log-store.js");
    store = getRunLogStore();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await hop?.close();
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

  /** A running native run and its Runner binding, as an executing server holds them. */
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

  /** A server's writer of the run's log, claimed the way the run output claims it. */
  async function begin(ids: { companyId: string; agentId: string; runId: string }, newRun: boolean) {
    const handle = await store.begin({ ...ids, ...(newRun ? { newRun: true } : {}), assertWriterAuthority: async () => undefined });
    let seq = handle.initialSequence ?? 0;
    /** Admit one line; its receipt settles when the line's batch is committed (or lost). */
    const append = async (chunk: string, sourceCursor: number | undefined, preservesSourceCoverage: boolean) => {
      const { committed } = await store.enqueue!(handle, { stream: "stdout", chunk, ts: new Date().toISOString(), seq: ++seq,
        ...(sourceCursor === undefined ? {} : { sourceCursor }), preservesSourceCoverage });
      return { receipt: committed.then(() => "saved", () => "lost") };
    };
    return { handle, append };
  }

  /** The writer's native exporter, built the way the run output builds it: the prefix check, then the exporter. */
  async function exporter(ids: { companyId: string; runId: string }, writer: Awaited<ReturnType<typeof begin>>) {
    const afterCursor = await nativeRunLogPrefixCursor({ db, companyId: ids.companyId, runId: ids.runId, store,
      handle: writer.handle, redactChunks: chunk => [chunk] });
    const records = createNativeRunLogExporter({ db, companyId: ids.companyId, runId: ids.runId, afterCursor,
      enqueue: async (cursor, chunk) => { await writer.append(chunk, cursor, true); }, flush: () => store.flush!(writer.handle) });
    return { afterCursor, records };
  }

  async function proofs(handle: RunLogHandle) {
    const page = await client.send(new ListObjectsV2Command({ Bucket: bucket, Prefix: `main/run-logs/segments-v1/${handle.logRef}/` }));
    return (page.Contents ?? []).map(item => item.Key!).filter(key => key.includes("/source-prefix-proof-v1-"));
  }

  const nativeSeqs = (content: string) => content.trim().split("\n").map(line => JSON.parse(line).chunk as string)
    .filter(chunk => chunk.includes("paperclip.prp.event")).map(chunk => JSON.parse(chunk).event.sourceSeq);

  it("RED: after the first server wrote native records, the next server's writer of the run starts on a proven prefix", async () => {
    const run = await nativeRun();
    const first = await begin(run.ids, true);
    expect(first.handle.store).toBe("s3_segments");
    const firstExport = await exporter(run.ids, first);
    const cursors: number[] = [];
    for (const seq of [1, 2]) cursors.push((await run.port.appendEvent(run.event(seq))).cursor);
    await firstExport.records.recover();
    await first.append("[paperclip] a plain diagnostic line\n", undefined, true);
    await store.flush!(first.handle);

    // The restart: the next server re-attaches the run and claims its log while the first writer is still open. What the
    // claim finds is read before anything of the next writer could record a proof itself.
    const next = await begin(run.ids, false);
    const claimed = {
      proofs: (await proofs(next.handle)).length > 0,
      inheritedPrefixVerified: next.handle.initialSourcePrefixVerified === true,
      inheritedCursor: next.handle.initialSourceCursor,
    };
    process.stdout.write(`PREFIX_PROOF ${JSON.stringify(claimed)}\n`);
    expect(claimed).toEqual({ proofs: true, inheritedPrefixVerified: true, inheritedCursor: cursors[1] });

    // What must still work: the next writer appends the run's later native records after the inherited ones.
    const nextExport = await exporter(run.ids, next);
    expect(nextExport.afterCursor).toBe(cursors[1]);
    await run.port.appendEvent(run.event(3));
    await nextExport.records.recover();
    await store.finalize(next.handle);
    expect(nativeSeqs((await store.read(next.handle)).content)).toEqual([1, 2, 3]);
  }, 120_000);

  it("a log holding a native-looking line that is not the run's own record is never proven: the next writer re-checks it", async () => {
    const run = await nativeRun();
    const first = await begin(run.ids, true);
    const firstExport = await exporter(run.ids, first);
    await run.port.appendEvent(run.event(1));
    await firstExport.records.recover();
    // Output of the run's process that merely looks like a native record (run-output.ts marks it as not preserving coverage).
    await first.append(`${JSON.stringify({ type: "paperclip.prp.event", event: { note: "printed by the agent" } })}\n`, undefined, false);
    await store.flush!(first.handle);
    const next = await begin(run.ids, false);
    const observed = { inheritedPrefixVerified: next.handle.initialSourcePrefixVerified === true };
    process.stdout.write(`PREFIX_UNPROVEN ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ inheritedPrefixVerified: false });
    await store.finalize(next.handle);
  }, 120_000);

  // A proof that cannot be recorded after a committed batch: S3 refuses the proof write, or the log head's read for it hangs
  // until the store's own 15 s deadline. The batch, the line queued behind it and every later line must still be saved.
  it.each([
    ["refused proof write", "refuseProofWrites"],
    ["hung head read", "holdHeadReads"],
  ] as const)("RED: a %s costs the proof, never the log lines queued behind it or written after it", async (_name, fault) => {
    const run = await nativeRun();
    const writer = await begin(run.ids, true);
    await exporter(run.ids, writer);
    hop.faults[fault] = true;
    let observed: Record<string, unknown>;
    try {
      const a = await writer.append("line A of the batch being published\n", undefined, true);
      const flushing = store.flush!(writer.handle).then(() => "published", (error: Error) => `failed: ${error.name}`);
      const b = await writer.append("line B, queued behind that batch\n", undefined, true);
      const flushed = await flushing;
      hop.faults[fault] = false;
      hop.release();
      const c = await writer.append("line C, written after it\n", undefined, true).catch(() => null);
      await store.flush!(writer.handle).catch(() => undefined);
      const summary = await store.finalize(writer.handle).catch(() => null);
      const content = (await store.read(writer.handle)).content;
      observed = {
        flushed, a: await a.receipt, b: await b.receipt, c: c ? await c.receipt : "refused",
        sealedBytes: typeof summary?.bytes === "number",
        lines: ["line A", "line B", "line C"].filter(line => content.includes(line)),
      };
    } finally {
      hop.faults[fault] = false;
      hop.release();
    }
    process.stdout.write(`PROOF_FAILURE ${fault} ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ flushed: "published", a: "saved", b: "saved", c: "saved", sealedBytes: true,
      lines: ["line A", "line B", "line C"] });
  }, 120_000);

  // A full local cancel (Stop) of the run while its writer waits for the proof after a committed batch. The run's own output
  // writer is begun by the run output with the run's signal, as an execution begins it.
  it("RED: a Stop during the proof after a committed batch loses neither that batch nor the line queued behind it", async () => {
    const run = await nativeRun();
    const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.ids.runId));
    const stop = new AbortController();
    const output = createHeartbeatRunOutput(db, {
      run: row!, runId: row!.id, issueId: null, runLogStore: store, identityRedactor: createAgentIdentityRedactor(),
      secretKeys: new Set(), getCurrentUserRedactionOptions: async () => ({ enabled: false }),
      appendRunEvent: async () => undefined, assertWriterAuthority: async () => undefined, signal: stop.signal,
    });
    await output.begin(row!);
    const handle = output.handle!;
    let seq = handle.initialSequence ?? 0;
    const line = async (chunk: string) => {
      const { committed } = await store.enqueue!(handle, { stream: "stdout", chunk, ts: new Date().toISOString(), seq: ++seq,
        preservesSourceCoverage: true });
      return { receipt: committed.then(() => "saved", () => "lost") };
    };
    let observed: Record<string, unknown>;
    hop.faults.holdHeadReads = true;
    try {
      const a = await line("line A of the batch being published\n");
      const flushing = store.flush!(handle).then(() => "published", (error: Error) => `failed: ${error.name}`);
      // The proof's head read is held: batch A is committed and the writer waits for the proof.
      for (let waited = 0; hop.held() === 0; waited += 10) {
        if (waited > 10_000) throw new Error("the proof after the batch never read the head");
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      const b = await line("line B, queued behind that batch\n");
      stop.abort(new Error("Stop"));
      const c = await line("line C, written after the Stop\n").then(() => "admitted", () => "refused");
      hop.faults.holdHeadReads = false;
      hop.release();
      const flushed = await flushing;
      await store.flush!(handle).catch(() => undefined);
      const summary = await store.finalize(handle).catch(() => null);
      const content = (await store.read(handle)).content;
      observed = { flushed, a: await a.receipt, b: await b.receipt, c, sealedBytes: typeof summary?.bytes === "number",
        lines: ["line A", "line B", "line C"].filter(text => content.includes(text)) };
    } finally {
      hop.faults.holdHeadReads = false;
      hop.release();
    }
    process.stdout.write(`PROOF_WAIT_STOP ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ flushed: "published", a: "saved", b: "saved", c: "refused", sealedBytes: true,
      lines: ["line A", "line B"] });
  }, 120_000);

  it("RED: a refused proof write at the exporter's start and at a re-attached writer's re-read: the native export goes on", async () => {
    const run = await nativeRun();
    hop.faults.refuseProofWrites = true;
    let observed: Record<string, unknown>;
    try {
      const first = await begin(run.ids, true);
      const firstExport = await exporter(run.ids, first).then(built => built, (error: Error) => error);
      if (firstExport instanceof Error) {
        observed = { firstExporter: `failed: ${firstExport.message}` };
      } else {
        for (const seq of [1, 2]) await run.port.appendEvent(run.event(seq));
        await firstExport.records.recover();
        await store.flush!(first.handle);
        const next = await begin(run.ids, false);
        const nextExport = await exporter(run.ids, next).then(built => built, (error: Error) => error);
        if (nextExport instanceof Error) {
          observed = { firstExporter: "built", nextExporter: `failed: ${nextExport.message}` };
        } else {
          await run.port.appendEvent(run.event(3));
          await nextExport.records.recover();
          await store.finalize(next.handle);
          observed = { firstExporter: "built", nextExporter: "built", inheritedPrefixVerified: next.handle.initialSourcePrefixVerified === true,
            native: nativeSeqs((await store.read(next.handle)).content) };
        }
      }
    } finally {
      hop.faults.refuseProofWrites = false;
    }
    process.stdout.write(`PROOF_REFUSED_EXPORT ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ firstExporter: "built", nextExporter: "built", inheritedPrefixVerified: false, native: [1, 2, 3] });
  }, 120_000);

  // An older server's writer left native records with no source cursor: the log's watermark is 0, below what it holds. The
  // next writer checks the whole log, moves the head's cursor up to it (a conditional head write), then writes the proof.
  it("RED: a refused proof write after the head's cursor moved costs the proof, never the lines queued or written after it", async () => {
    const run = await nativeRun();
    const older = await begin(run.ids, true);
    const olderRecords = createNativeRunLogExporter({ db, companyId: run.ids.companyId, runId: run.ids.runId, afterCursor: 0,
      enqueue: async (_cursor, chunk) => { await older.append(chunk, undefined, true); }, flush: () => store.flush!(older.handle) });
    const cursors: number[] = [];
    for (const seq of [1, 2]) cursors.push((await run.port.appendEvent(run.event(seq))).cursor);
    await olderRecords.recover();
    await store.flush!(older.handle);
    let observed: Record<string, unknown>;
    hop.faults.refuseProofWrites = true;
    try {
      const next = await begin(run.ids, false);
      const watermark = next.handle.initialSourceCursor ?? 0;
      const building = exporter(run.ids, next);
      const queued = await next.append("[paperclip] a plain line queued while the proof is recorded\n", undefined, true);
      const nextExport = await building;
      const later = await next.append("[paperclip] a plain line written after it\n", undefined, true);
      await run.port.appendEvent(run.event(3));
      const native = await nextExport.records.recover().then(() => "exported", (error: Error) => `failed: ${error.message}`);
      const summary = await store.finalize(next.handle).catch(() => null);
      const content = (await store.read(next.handle)).content;
      observed = { watermark, afterCursor: nextExport.afterCursor, queued: await queued.receipt, later: await later.receipt, native,
        sealedBytes: typeof summary?.bytes === "number",
        lines: ["queued while", "written after"].filter(line => content.includes(line)), seqs: nativeSeqs(content) };
    } finally {
      hop.faults.refuseProofWrites = false;
    }
    process.stdout.write(`PROOF_REFUSED_AFTER_CURSOR ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ watermark: 0, afterCursor: cursors[1], queued: "saved", later: "saved", native: "exported",
      sealedBytes: true, lines: ["queued while", "written after"], seqs: [1, 2, 3] });
  }, 120_000);

  // The same older log; the next writer's cursor head write lands on S3 but its reply is lost, and the head reads after it
  // fail, so the writer cannot know which head it holds. Its next write finds the journal at exactly the head it intended.
  it("RED: a cursor head write whose reply was lost, and whose re-read failed, does not fence the writer that made it", async () => {
    const run = await nativeRun();
    const older = await begin(run.ids, true);
    const olderRecords = createNativeRunLogExporter({ db, companyId: run.ids.companyId, runId: run.ids.runId, afterCursor: 0,
      enqueue: async (_cursor, chunk) => { await older.append(chunk, undefined, true); }, flush: () => store.flush!(older.handle) });
    for (const seq of [1, 2]) await run.port.appendEvent(run.event(seq));
    await olderRecords.recover();
    await store.flush!(older.handle);
    let observed: Record<string, unknown>;
    try {
      const next = await begin(run.ids, false);
      hop.faults.loseHeadWriteReply = true;
      const nextExport = await exporter(run.ids, next);
      const lost = { headWriteLost: !hop.faults.loseHeadWriteReply, headReadsFailed: hop.faults.failHeadReads };
      hop.faults.failHeadReads = false;
      const later = await next.append("[paperclip] a plain line written after it\n", undefined, true);
      await run.port.appendEvent(run.event(3));
      const native = await nextExport.records.recover().then(() => "exported", (error: Error) => `failed: ${error.message}`);
      const summary = await store.finalize(next.handle).catch(() => null);
      const content = (await store.read(next.handle)).content;
      observed = { ...lost, later: await later.receipt, native, sealedBytes: typeof summary?.bytes === "number",
        line: content.includes("written after it"), seqs: nativeSeqs(content) };
    } finally {
      hop.faults.loseHeadWriteReply = false;
      hop.faults.failHeadReads = false;
    }
    process.stdout.write(`HEAD_WRITE_REPLY_LOST ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ headWriteLost: true, headReadsFailed: true, later: "saved", native: "exported", sealedBytes: true,
      line: true, seqs: [1, 2, 3] });
  }, 120_000);

  it("RED: a re-attached run whose inherited log does not match its events is reported and left unsealed for repair", async () => {
    const run = await nativeRun();
    const first = await begin(run.ids, true);
    // The inherited log names event 1 but holds other content: the next writer's check of the whole log fails.
    const { cursor } = await run.port.appendEvent(run.event(1));
    await first.append(formatNativeRunLogEvent({ ...run.event(1), payload: { text: "not what the run said" } }), cursor, true);
    await store.flush!(first.handle);
    await db.update(heartbeatRuns).set({ logStore: "s3_segments", logRef: first.handle.logRef })
      .where(eq(heartbeatRuns.id, run.ids.runId));
    const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.ids.runId));

    // The next server re-attaches the run: its run output claims the log and defers the native export's start.
    const output = createHeartbeatRunOutput(db, {
      run: row!, runId: row!.id, issueId: null, runLogStore: store, identityRedactor: createAgentIdentityRedactor(),
      secretKeys: new Set(), getCurrentUserRedactionOptions: async () => ({ enabled: false }),
      appendRunEvent: async (current, event) => {
        await appendHeartbeatRunEvent(db, { companyId: current.companyId, runId: current.id, agentId: current.agentId,
          eventType: event.eventType, stream: event.stream ?? null, level: event.level ?? null, message: event.message ?? null,
          payload: event.payload ?? null });
      },
      assertWriterAuthority: async () => undefined, deferNativeLogRecovery: true,
    });
    await output.begin(row!);
    await output.settleDeferredLogRecovery();
    const whole = await output.completeNativeLog();
    const warnings = await db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, run.ids.runId), eq(heartbeatRunEvents.eventType, "lifecycle")));
    const observed = {
      reported: warnings.some(event => event.message === "Run log persistence is incomplete"),
      incomplete: whole === false,
    };
    process.stdout.write(`EXPORT_FAILED ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ reported: true, incomplete: true });
    await store.finalize(output.handle!, { leaveOpen: true });
  }, 120_000);
});

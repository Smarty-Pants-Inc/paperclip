// test-budget:allow-standalone-db: real embedded Postgres holds the native run events and the admission gate
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, completionContracts, createDb,
  heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { HarnessDriverBackend, type HarnessDriver, type HarnessSession, type PersistedHarnessSession, type PrpEvent } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createMaintenanceS3Boundary } from "../../__tests__/helpers/maintenance/s3-boundary.js";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createObjectRunLogStore } from "../object-run-log-store.js";
import { getRunLogStore } from "../run-log-store.js";
import { createNativeRunLogExporter } from "./native-run-log-export.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { cancelNativeSession, executePaperclipNativeSession, interruptNativeTurn } from "./native-session-executor.js";
import { savedPiHistory } from "./native-harness-session-export.js";

const CHUNK_BYTES = 40;
const CHUNKS = Array.from({ length: 10 }, (_, index) =>
  `made-up-${String(index).padStart(2, "0")}-` + "abcde".repeat(6)).map(value => value.slice(0, CHUNK_BYTES));
const FULL_TEXT = CHUNKS.join("");
const ADMITTED = CHUNKS[0]!;
const UNADMITTED = CHUNKS.slice(1);
const UNADMITTED_TEXT = UNADMITTED.join("");

function sessionFile(root: string, normalizedSessionId: string) {
  return join(root, "runner", "pi-sessions", createHash("sha256").update(normalizedSessionId).digest("hex"), "session.jsonl");
}

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

// A made-up Pi provider: each assistant text chunk is emitted as a PRP item.delta and
// appended to Pi's own session.jsonl as the provider produces it. No network or model call.
function fakePiDriver(input: {
  runId: string; normalizedSessionId: string; runnerInstanceId: string; providerSessionId: string;
  workspace: string; betweenChunks?: (index: number) => Promise<void>;
}) {
  let sequence = 0;
  let completed = false;
  let interrupted = 0;
  let finish!: () => void;
  const finished = new Promise<void>(resolve => { finish = resolve; });
  const event = (eventType: PrpEvent["eventType"], payload: Record<string, unknown>, extra: Partial<PrpEvent> = {}): PrpEvent => {
    sequence += 1;
    return {
      schema: "paperclip.prp.event.v1", schemaVersion: 1,
      sourceInstanceId: input.runnerInstanceId, sourceEventId: `${input.runnerInstanceId}:${sequence}`,
      sourceSeq: sequence, sourceKind: "runner", runId: input.runId, normalizedSessionId: input.normalizedSessionId,
      turnId: "turn-made-up-1", eventType, priority: 0, emittedAt: new Date().toISOString(), payload, ...extra,
    };
  };
  const persistPiEntry = async (chunk: string) => {
    const file = sessionFile(input.workspace, input.normalizedSessionId);
    await mkdir(join(file, ".."), { recursive: true });
    await writeFile(file, `${JSON.stringify({ type: "message", message: { role: "assistant", content: chunk } })}\n`, { flag: "a" });
  };
  class Session implements HarnessSession {
    ids() { return { driverSessionId: `driver-${input.runId}`, providerSessionId: input.providerSessionId }; }
    async *events(): AsyncIterable<PrpEvent> {
      yield event("turn.started", { status: "in_progress" }, { turnId: "turn-made-up-1" });
      yield event("item.started", { kind: "agentMessage", id: "message-made-up-1" }, { turnId: "turn-made-up-1", itemId: "message-made-up-1" });
      for (const [index, chunk] of CHUNKS.entries()) {
        if (input.betweenChunks && index > 0) await input.betweenChunks(index);
        await persistPiEntry(chunk);
        yield event("item.delta", { kind: "agentMessage", text: chunk }, { turnId: "turn-made-up-1", itemId: "message-made-up-1", priority: 2 as PrpEvent["priority"] });
      }
      finish();
      yield event("turn.completed", { status: "completed", providerTerminalState: "completed" }, { turnId: "turn-made-up-1" });
      completed = true;
    }
    async startTurn() { return { turnId: "turn-made-up-1" }; }
    async interrupt(reason: { reason?: string }) { interrupted += 1; return; }
    async snapshot(): Promise<PersistedHarnessSession> {
      return {
        driverKind: "pi_rpc", driverSessionId: `driver-${input.runId}`, providerSessionId: input.providerSessionId,
        activeTurnId: completed ? null : "turn-made-up-1", lastSourceSequence: sequence,
        semanticResult: null, terminalTurns: [], pendingRuntimeRequests: [], lineage: [],
      };
    }
    async close() {}
  }
  const session = new Session();
  const driver: HarnessDriver = {
    async descriptor() {
      return { kind: "pi_rpc", displayName: "Made-up Pi provider", version: "1", capabilities: {
        resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true,
      } };
    },
    async openSession() {
      const file = sessionFile(input.workspace, input.normalizedSessionId);
      await mkdir(join(file, ".."), { recursive: true });
      await writeFile(file, `${JSON.stringify({ type: "session", version: 3, id: input.providerSessionId })}\n`);
      return session;
    },
  };
  return { driver, session, finished, state: () => ({ interrupted, completed }) };
}

describe("a system cancel mid-output keeps unadmitted assistant bytes in every durable store", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let s3Server: ReturnType<typeof createMaintenanceS3Boundary>["server"];
  let s3Snapshot: ReturnType<typeof createMaintenanceS3Boundary>["snapshot"];
  let s3Endpoint = "";
  const workspaceRoots: string[] = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-system-cancel-");
    db = createDb(temporary.connectionString);
    const boundary = createMaintenanceS3Boundary();
    s3Server = boundary.server; s3Snapshot = boundary.snapshot;
    await new Promise<void>((resolve, reject) => {
      s3Server.once("error", reject);
      s3Server.listen(0, "127.0.0.1", () => { s3Server.off("error", reject); resolve(); });
    });
    const address = s3Server.address();
    if (!address || typeof address === "string") throw new Error("Expected loopback object storage");
    s3Endpoint = `http://127.0.0.1:${address.port}`;
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", s3Endpoint);
    vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
    vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
    vi.stubEnv("AWS_SESSION_TOKEN", undefined);
  }, 120_000);

  afterAll(async () => {
    vi.unstubAllEnvs();
    await temporary?.cleanup();
    for (const root of workspaceRoots) await rm(root, { recursive: true, force: true });
    if (s3Server) await new Promise<void>((resolve, reject) => {
      s3Server.close(error => error ? reject(error) : resolve());
      s3Server.closeAllConnections();
    });
    expect(s3Snapshot?.().errors ?? []).toEqual([]);
  });

  async function runFixture() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const boardUserId = `board-${companyId}`;
    const workspace = await mkdtemp(join(tmpdir(), "native-system-cancel-"));
    workspaceRoots.push(workspace);
    await db.insert(companies).values({ id: companyId, name: "Cancel output fixture", issuePrefix: `C${companyId.slice(0, 6).toUpperCase().replace(/-/g, "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner",
      permissions: {}, adapterConfig: { provider: "pi_rpc", model: "made-up/model" } });
    await db.insert(authUsers).values({ id: boardUserId, name: "Board", email: `${boardUserId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: boardUserId, status: "active", membershipRole: "owner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write a made-up answer", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: boardUserId, responsibleUserId: boardUserId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, responsibleUserId: boardUserId, contextSnapshot: { issueId } });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [run] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId)).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution = {
      schema: "paperclip.native-execution-input.v1" as const,
      binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc" as const, model: "made-up/model" },
      task: { identifier: issueId, title: issue!.title, description: null, prompt: "Write a made-up answer.", workMode: "standard" as const },
      workspace: { cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn" as const, idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution },
      driverKind: "pi_rpc", nativeSessionId: native.normalizedSessionId }).where(eq(heartbeatRuns.id, runId));
    const store = getRunLogStore();
    const handle = await store.begin({ companyId, agentId, runId, assertWriterAuthority: async () => {} });
    await db.update(heartbeatRuns).set({ logStore: "s3_segments", logRef: handle.logRef }).where(eq(heartbeatRuns.id, runId));
    let logSequence = handle.initialSequence ?? 0;
    const exporter = createNativeRunLogExporter({
      db, companyId, runId, afterCursor: handle.initialSourceCursor ?? 0,
      enqueue: async (sourceCursor, chunk) => {
        const queued = await store.enqueue!(handle, { stream: "stdout", chunk, ts: new Date().toISOString(),
          seq: ++logSequence, sourceCursor });
        await queued.committed;
      },
      flush: async () => { await store.flush!(handle); },
    });
    return { companyId, agentId, issueId, runId, boardUserId, native, execution, store, handle, exporter, workspace,
      providerSessionId: randomUUID() };
  }

  async function durableStores(f: Awaited<ReturnType<typeof runFixture>>) {
    const rows = await db.select().from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, f.runId)).orderBy(asc(heartbeatRunEvents.seq));
    const database = rows.map(row => JSON.stringify(row.payload)).join("\n");
    await f.store.flush?.(f.handle);
    const cold = createObjectRunLogStore({
      provider: createS3StorageProvider({ endpoint: s3Endpoint, bucket: "maintenance-test", region: "us-east-1", forcePathStyle: true }),
      keyPrefix: "run-logs", flushMs: 30_000, assertWriterAuthority: async () => {},
    });
    const runLog = (await cold.read({ store: "s3_segments", logRef: f.handle.logRef })).content;
    const piFile = sessionFile(f.workspace, f.native.normalizedSessionId);
    const pi = await readFile(piFile, "utf8");
    const dbText = rows.flatMap(row => {
      const prp = (row.payload as { prpEvent?: { eventType?: string; payload?: { text?: string } } } | null)?.prpEvent;
      return prp?.eventType === "item.delta" && typeof prp.payload?.text === "string" ? [prp.payload.text] : [];
    }).join("");
    const runLogText = runLog.trim().split("\n").filter(Boolean).flatMap(line => {
      try {
        const record = JSON.parse(line) as { chunk?: string };
        if (typeof record.chunk !== "string") return [];
        const inner = JSON.parse(record.chunk) as { type?: string; event?: { eventType?: string; payload?: { text?: string } } };
        const event = inner.event;
        return inner.type === "paperclip.prp.event" && event?.eventType === "item.delta" && typeof event.payload?.text === "string"
          ? [event.payload.text] : [];
      } catch { return []; }
    }).join("");
    const piText = pi.trim().split("\n").filter(Boolean).flatMap(line => {
      try {
        const entry = JSON.parse(line) as { type?: string; message?: { role?: string; content?: unknown } };
        return entry.message?.role === "assistant" && typeof entry.message.content === "string" ? [entry.message.content] : [];
      } catch { return []; }
    }).join("");
    return { database, runLog, pi, piText, dbText, runLogText };
  }

  async function expectPiHistory(f: Awaited<ReturnType<typeof runFixture>>) {
    await expect(savedPiHistory({ root: f.workspace, normalizedSessionId: f.native.normalizedSessionId,
      providerSessionId: f.providerSessionId, signal: new AbortController().signal })).resolves.toMatchObject({ bytes: expect.any(Number) });
  }

  // Hold the database admission of every delta after the first 40 bytes. The batch transaction
  // blocks in a trigger until the gate is released, so the first chunk is admitted and the
  // remaining 360 bytes are genuinely not yet admitted when the system cancel arrives.
  async function holdAdmissionAfterFirstChunk(runId: string) {
    const key = `native-admission-gate-${runId}`;
    await db.execute(sql.raw(`
      create or replace function gate_unadmitted_native_delta() returns trigger language plpgsql as $$
      begin
        if new.run_id = '${runId}'::uuid and new.event_type = 'item.delta' and new.source_seq > 3 then
          perform pg_advisory_xact_lock(hashtext('${key}'));
        end if;
        return new;
      end $$;
      create trigger gate_unadmitted_native_delta before insert on heartbeat_run_events
      for each row execute function gate_unadmitted_native_delta();
    `));
    const release = deferred();
    let lockPid = 0;
    const holder = db.transaction(async tx => {
      const [row] = await tx.execute(sql`select pg_backend_pid() as pid, pg_advisory_xact_lock(hashtext(${key}))`);
      lockPid = Number(row!.pid);
      await release.promise;
    });
    await expect.poll(() => lockPid, { timeout: 10_000 }).toBeGreaterThan(0);
    return {
      release: () => release.resolve(),
      holder,
      lockPid: () => lockPid,
      cleanup: async () => {
        release.resolve();
        await holder.catch(() => undefined);
        await db.execute(sql.raw(`drop trigger if exists gate_unadmitted_native_delta on heartbeat_run_events`));
        await db.execute(sql.raw(`drop function if exists gate_unadmitted_native_delta()`));
      },
    };
  }

  async function waitForFirstChunkAdmitted(runId: string) {
    await expect.poll(async () => {
      const rows = await db.select().from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "item.delta")));
      return rows.length;
    }, { timeout: 15_000 }).toBeGreaterThan(0);
    const [first] = await db.select().from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "item.delta")))
      .orderBy(asc(heartbeatRunEvents.seq)).limit(1);
    expect(JSON.stringify(first!.payload)).toContain(ADMITTED);
  }

  async function waitForBlockedAdmission(lockPid: number) {
    await expect.poll(async () => {
      const result = await db.execute(sql`select exists (select from pg_stat_activity where ${lockPid} = any(pg_blocking_pids(pid))) as waiting`);
      return Number((result as unknown as Array<{ waiting: boolean }>)[0]?.waiting ?? false);
    }, { timeout: 15_000 }).toBeGreaterThan(0);
  }

  it("a system cancel mid-output keeps the unadmitted assistant bytes in every durable store", async () => {
    const f = await runFixture();
    const gate = await holdAdmissionAfterFirstChunk(f.runId);
    const provider = fakePiDriver({ runId: f.runId, normalizedSessionId: f.native.normalizedSessionId,
      runnerInstanceId: f.native.runnerInstanceId, providerSessionId: f.providerSessionId, workspace: f.workspace });
    const backend = new HarnessDriverBackend(provider.driver);
    let outcome: unknown;
    const execution = executePaperclipNativeSession({ db, execution: f.execution, runnerInstanceId: f.native.runnerInstanceId,
      backend, onEvent: async () => {}, onPersistedNativeLog: (cursor, chunk) => f.exporter.record(cursor, chunk) })
      .then(value => ({ ok: true as const, value }), error => ({ ok: false as const, error }));
    try {
      await waitForFirstChunkAdmitted(f.runId);
      await waitForBlockedAdmission(gate.lockPid());
      const cancelled = await cancelNativeSession(f.runId, "test system cancel");
      expect(cancelled).toBe(true);
      gate.release();
      await gate.holder;
      outcome = await execution;
      expect(outcome).toBeDefined();
      const stored = await durableStores(f);
      const expectUnadmittedChunksOnceInOrder = (storeName: string, text: string) => {
        const offsets = UNADMITTED.map(chunk => {
          const first = text.indexOf(chunk);
          expect(first, `${storeName}: ${chunk} is present`).toBeGreaterThanOrEqual(0);
          expect(text.indexOf(chunk, first + 1), `${storeName}: ${chunk} appears once`).toBe(-1);
          return first;
        });
        expect(offsets, `${storeName}: all 9 chunks are in order`).toEqual(
          [...offsets].sort((left, right) => left - right));
        expect(UNADMITTED.reduce((total, chunk) => total + Buffer.byteLength(chunk), 0),
          `${storeName}: unadmitted total bytes`).toBe(360);
      };
      expectUnadmittedChunksOnceInOrder("database events", stored.dbText);
      expectUnadmittedChunksOnceInOrder("cold run-log read", stored.runLogText);
      expectUnadmittedChunksOnceInOrder("Pi session file", stored.piText);
      await expectPiHistory(f);
    } finally {
      await gate.cleanup();
    }
  }, 120_000);

  it("control: a person's Stop on the same stream keeps all 400 admitted bytes", async () => {
    const f = await runFixture();
    const gate = await holdAdmissionAfterFirstChunk(f.runId);
    const provider = fakePiDriver({ runId: f.runId, normalizedSessionId: f.native.normalizedSessionId,
      runnerInstanceId: f.native.runnerInstanceId, providerSessionId: f.providerSessionId, workspace: f.workspace });
    const backend = new HarnessDriverBackend(provider.driver);
    const execution = executePaperclipNativeSession({ db, execution: f.execution, runnerInstanceId: f.native.runnerInstanceId,
      backend, onEvent: async () => {}, onPersistedNativeLog: (cursor, chunk) => f.exporter.record(cursor, chunk) })
      .then(value => ({ ok: true as const, value }), error => ({ ok: false as const, error }));
    try {
      await waitForFirstChunkAdmitted(f.runId);
      await waitForBlockedAdmission(gate.lockPid());
      const stopped = await interruptNativeTurn({ runId: f.runId, reason: "person_stop" });
      expect(stopped).toEqual({ turnId: "turn-made-up-1" });
      gate.release();
      await gate.holder;
      await execution;
      const stored = await durableStores(f);
      for (const chunk of CHUNKS) {
        expect(stored.database).toContain(chunk);
        expect(stored.runLog).toContain(chunk);
        expect(stored.pi).toContain(chunk);
      }
      expect(stored.dbText).toBe(FULL_TEXT);
      expect(stored.runLogText).toBe(FULL_TEXT);
      expect(stored.piText).toBe(FULL_TEXT);
      await expectPiHistory(f);
    } finally {
      await gate.cleanup();
    }
  }, 120_000);

  it("control: with no admission gate, the cancel keeps the bytes that were admitted", async () => {
    const f = await runFixture();
    const providerPause = deferred();
    const providerResumed = deferred();
    const provider = fakePiDriver({ runId: f.runId, normalizedSessionId: f.native.normalizedSessionId,
      runnerInstanceId: f.native.runnerInstanceId, providerSessionId: f.providerSessionId, workspace: f.workspace,
      betweenChunks: async index => {
        if (index === 1) { providerPause.resolve(); await providerResumed.promise; }
      } });
    const backend = new HarnessDriverBackend(provider.driver);
    const execution = executePaperclipNativeSession({ db, execution: f.execution, runnerInstanceId: f.native.runnerInstanceId,
      backend, onEvent: async () => {}, onPersistedNativeLog: (cursor, chunk) => f.exporter.record(cursor, chunk) })
      .then(value => ({ ok: true as const, value }), error => ({ ok: false as const, error }));
    await providerPause.promise;
    await waitForFirstChunkAdmitted(f.runId);
    const cancelled = await cancelNativeSession(f.runId, "test system cancel with no gate");
    expect(cancelled).toBe(true);
    providerResumed.resolve();
    await execution;
    const stored = await durableStores(f);
    expect(stored.database).toContain(ADMITTED);
    expect(stored.runLog).toContain(ADMITTED);
    for (const chunk of UNADMITTED) {
      expect(stored.database).not.toContain(chunk);
      expect(stored.runLog).not.toContain(chunk);
    }
    expect(stored.dbText).toBe(ADMITTED);
    expect(stored.runLogText).toBe(ADMITTED);
    expect(stored.database).not.toContain(UNADMITTED_TEXT);
    expect(stored.runLog).not.toContain(UNADMITTED_TEXT);
  }, 120_000);
});

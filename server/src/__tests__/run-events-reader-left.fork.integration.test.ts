// Fork-only: a page gives up a read of a run's stored events after 15 s and asks again. The server must not work on for the
// reader that has left: once it is that late, it would work for nobody. Real PostgreSQL, the real route on a real socket.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Every stored row goes through this mask once. The real one works; the test counts.
const masked = vi.hoisted(() => ({ runs: [] as string[], onRow: null as null | (() => void) }));
vi.mock("../redaction.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../redaction.js")>();
  return { ...actual, redactEventPayload: (payload: Record<string, unknown> | null) => {
    const runId = (payload?.prpEvent as { runId?: string } | undefined)?.runId;
    if (runId) { masked.runs.push(runId); masked.onRow?.(); }
    return actual.redactEventPayload(payload);
  } };
});
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";

const ROWS = 1_000;
const RUNS = 6;
const TEXT = "The plan names three steps and one open question. ".repeat(80);

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("stored events of a run whose reader leaves", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, other: ReturnType<typeof createDb>, server: Server, origin: string;
  const runIds = Array.from({ length: RUNS }, () => randomUUID());
  const failures: unknown[] = [];
  let eventReads = 0;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("run-events-reader-left-");
    db = createDb(database.connectionString);
    other = createDb(database.connectionString, { maxConnections: 1 });
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), at = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Reader", issuePrefix: "RDR", requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "idle", adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Long answers", status: "todo", priority: "medium", identifier: "RDR-1", issueNumber: 1 });
    for (const id of runIds) {
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded", invocationSource: "assignment", createdAt: at, startedAt: at, finishedAt: at, contextSnapshot: { issueId } });
      for (let from = 0; from < ROWS; from += 250) await db.insert(heartbeatRunEvents).values(Array.from({ length: 250 }, (_, index) => ({
        companyId, agentId, runId: id, seq: from + index + 1, eventType: "item.completed", createdAt: at, payload: { prpEvent: {
          schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.completed", runId: id, emittedAt: at.toISOString(), itemId: `item-${from + index}`,
          payload: { kind: "agentMessage", text: TEXT } } },
      })));
    }
    (db.$client.options as { debug?: unknown }).debug = (_connection: number, query: string) => { if (/select[\s\S]*heartbeat_run_events/i.test(query)) eventReads += 1; };
    const app = express();
    app.get("/ping", (_req, res) => { res.end("here"); });
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: "local-board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as Express.Request["actor"];
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use((error: unknown, _req: express.Request, _res: express.Response, next: express.NextFunction) => { failures.push(error); next(error); });
    app.use(errorHandler);
    server = createServer(app).listen(0, "127.0.0.1");
    await once(server, "listening");
    origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  }, 120_000);
  afterAll(async () => {
    server?.closeAllConnections();
    server?.close();
    await other?.$client.end({ timeout: 0 });
    await db?.$client.end({ timeout: 0 });
    await database?.cleanup();
  });
  beforeEach(() => { masked.runs = []; eventReads = 0; failures.length = 0; });
  afterEach(() => { masked.onRow = null; });

  const events = (run: number, signal?: AbortSignal) => fetch(`${origin}/api/heartbeat-runs/${runIds[run]}/events?limit=${ROWS}`, { signal });
  const quiet = () => new Promise(resolve => setTimeout(resolve, 1_000));
  /** Holds a table, so that whoever reads it waits. */
  async function hold(table: "heartbeat_runs" | "heartbeat_run_events") {
    const release = Promise.withResolvers<void>(), held = Promise.withResolvers<void>();
    const done = other.transaction(async tx => {
      await tx.execute(sql.raw(`lock table ${table} in access exclusive mode`));
      held.resolve();
      await release.promise;
    });
    await held.promise;
    return async () => { release.resolve(); await done; };
  }

  it("answers a reader who stays with every row, in order, and lets others in between", async () => {
    const pings: number[] = [];
    masked.onRow = () => { if (masked.runs.length === 1) void fetch(`${origin}/ping`).then(async answer => { await answer.text(); pings.push(masked.runs.length); }); };
    const rows = await (await events(0)).json() as { seq: number; payload: { prpEvent: { payload: { text: string } } } }[];
    expect(rows.map(({ seq }) => seq)).toEqual(Array.from({ length: ROWS }, (_, index) => index + 1));
    expect(rows.every(({ payload }) => payload.prpEvent.payload.text === TEXT)).toBe(true);
    await vi.waitFor(() => expect(pings).toHaveLength(1));
    console.log("others in between", JSON.stringify({ rowsMaskedWhenAnswered: pings[0], of: ROWS }));
    expect(pings[0], "rows masked when another request was answered").toBeLessThan(ROWS);
  });

  it("stops masking when the reader leaves", async () => {
    const reader = new AbortController();
    masked.onRow = () => { reader.abort(); };
    await expect(events(0, reader.signal)).rejects.toThrow();
    await quiet();
    console.log("left while masking", JSON.stringify({ masked: masked.runs.length, of: ROWS }));
    expect(masked.runs.length).toBeLessThan(ROWS / 2);
    expect(failures).toEqual([]);
  });

  it("masks nothing for a reader who left while the rows were read", async () => {
    const release = await hold("heartbeat_run_events"), reader = new AbortController(), read = events(0, reader.signal);
    try {
      await vi.waitFor(() => expect(eventReads).toBeGreaterThan(0));
      reader.abort();
      await expect(read).rejects.toThrow();
      await new Promise(resolve => setTimeout(resolve, 100));
    } finally { await release(); }
    await quiet();
    expect(masked.runs).toEqual([]);
    expect(failures).toEqual([]);
  });

  it("does not read the rows for a reader who left before", async () => {
    const release = await hold("heartbeat_runs"), reader = new AbortController(), read = events(0, reader.signal);
    try {
      setTimeout(() => reader.abort(), 200);
      await expect(read).rejects.toThrow();
      await new Promise(resolve => setTimeout(resolve, 100));
    } finally { await release(); }
    await quiet();
    expect(eventReads).toBe(0);
    expect(failures).toEqual([]);
  });

  it("answers the next reader without the work of the 60 who left", async () => {
    const reader = new AbortController();
    const left = Array.from({ length: 60 }, (_, index) => events(index % RUNS, reader.signal));
    setTimeout(() => reader.abort(), 100);
    for (const read of left) await expect(read).rejects.toThrow();
    const before = masked.runs.length, asked = performance.now();
    expect((await (await events(0)).json() as unknown[]).length).toBe(ROWS);
    console.log("after 60 left", JSON.stringify({ maskedBefore: before, maskedUntilAnswered: masked.runs.length - before, ms: Math.round(performance.now() - asked) }));
    await quiet();
    expect(masked.runs.length - before, "rows masked for the next reader and those who left").toBeLessThan(ROWS * 3);
  }, 60_000);

  it("works on answers one after the other, so the first are not kept until the last", async () => {
    const asked = performance.now(), ready: number[] = [];
    await Promise.all(runIds.map(async (_, run) => { await (await events(run)).text(); ready.push(Math.round(performance.now() - asked)); }));
    const changes = masked.runs.filter((id, index) => index > 0 && id !== masked.runs[index - 1]).length;
    console.log("side by side", JSON.stringify({ ready, changes }));
    expect(masked.runs).toHaveLength(RUNS * ROWS);
    expect(changes, "changes from one answer to another").toBe(RUNS - 1);
  }, 60_000);

  it("does not keep a small answer waiting behind six large ones", async () => {
    const ready: string[] = [];
    let small: Promise<void> | undefined, asked = 0, ms = 0;
    masked.onRow = () => {
      if (small) return;
      asked = performance.now();
      small = fetch(`${origin}/api/heartbeat-runs/${runIds[0]}/events?afterSeq=${ROWS - 10}&limit=${ROWS}`).then(async answer => {
        expect((await answer.json() as unknown[]).length).toBe(10);
        ms = Math.round(performance.now() - asked);
        ready.push("small");
      });
    };
    // The six reads go on at the same moment, so all of them stand in line when the small one comes.
    const release = await hold("heartbeat_run_events");
    const large = Promise.all(runIds.map(async (_, run) => { await (await events(run)).text(); ready.push("large"); }));
    await vi.waitFor(() => expect(eventReads).toBe(RUNS), { timeout: 10_000 }).finally(release);
    await large;
    await small;
    console.log("small behind six large", JSON.stringify({ ready, ms }));
    expect(ready.indexOf("small"), "large answers that were ready before the small one").toBeLessThan(2);
  }, 60_000);

  it("gives a large answer about as much time as everything else on a busy server", async () => {
    // Everything else: 40 ms of work in each turn of the server, as long as the answer is masked.
    let others = 0, began = 0, ended = 0;
    const work = () => {
      if (ended) return;
      const until = performance.now() + 40;
      while (performance.now() < until);
      others += 40;
      setImmediate(work);
    };
    masked.onRow = () => {
      if (masked.runs.length === 1) { began = performance.now(); setImmediate(work); }
      if (masked.runs.length === ROWS) ended = performance.now();
    };
    expect((await (await events(0)).json() as unknown[]).length).toBe(ROWS);
    const own = ended - began - others;
    console.log("busy server", JSON.stringify({ own: Math.round(own), others }));
    expect(others, "ms for others while the answer was masked").toBeLessThan(own * 2 + 80);
  });
});

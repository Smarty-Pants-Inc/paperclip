import { randomUUID } from "node:crypto";
import type { AddressInfo } from "node:net";
import express from "express";
import type { Request, Response } from "express";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { activityLog, agents, applyPendingMigrations, companies, createDb, heartbeatRuns } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";

// The real writer, observed: every call is kept so a test can wait on the exact write it caused.
const persistActivity = vi.hoisted(() => vi.fn());
vi.mock("../services/activity-log.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/activity-log.js")>();
  persistActivity.mockImplementation(actual.persistActivity);
  return { ...actual, persistActivity };
});

import { runnerCallOutcomeMiddleware } from "./runner-call-outcome.js";
import { RUNNER_API_CALL_HEADER } from "../services/native-runtime/runner-api-client.js";

const callKey = "d".repeat(64);

describe("runner call outcome", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    const externalUrl = process.env.PAPERCLIP_TASK_RETRY_TEST_DATABASE_URL;
    if (externalUrl) {
      await applyPendingMigrations(externalUrl);
      db = createDb(externalUrl);
    } else {
      postgres = await startEmbeddedPostgresTestDatabase("runner-call-outcome-");
      db = createDb(postgres.connectionString);
    }
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });
  beforeEach(() => { persistActivity.mockClear(); });

  async function seedRun(options: { finished?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Outcome company", issuePrefix: `O${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: options.finished ? "failed" : "running",
      ...(options.finished ? { finishedAt: new Date() } : {}) });
    return { companyId, agentId, runId, actor: { type: "agent", source: "agent_jwt", agentId, companyId, runId } as const };
  }
  // Waits for the activity writes the middleware started, not for a time.
  const writesDone = () => Promise.all(persistActivity.mock.results.map(result => result.value));
  const details = async (runId: string, action: string) => (await db.select({ details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.runId, runId), eq(activityLog.action, action)))).map(row => row.details);

  async function invoke(actor: unknown, options: { method?: string; key?: string | null } = {}) {
    const key = options.key === undefined ? callKey : options.key;
    const end = vi.fn();
    const req = { method: options.method ?? "PATCH", actor,
      header: (name: string) => (name.toLowerCase() === RUNNER_API_CALL_HEADER.toLowerCase() ? key ?? undefined : undefined) } as unknown as Request;
    const res = { statusCode: 200, end } as unknown as Response;
    const next = vi.fn();
    await runnerCallOutcomeMiddleware(db)(req, res, next);
    return { res, end, next };
  }

  it.each([201, 422, 500])("marks the arrival of an agent run's keyed mutation before its route, then records the final status %s once", async (status) => {
    const { runId, actor } = await seedRun();
    const { res, end, next } = await invoke(actor);
    expect(next).toHaveBeenCalledOnce();
    // The marker has committed by the time the route can run.
    expect(await details(runId, "runner.api_received")).toEqual([{ callKey }]);
    res.statusCode = status;
    res.end();
    res.end();
    expect(end).toHaveBeenCalledTimes(2);
    await writesDone();
    expect(await details(runId, "runner.api_received")).toEqual([{ callKey }]);
    expect(await details(runId, "runner.api_completed")).toEqual([{ callKey, status }]);
  });

  it.each([
    ["a read", { method: "GET" }],
    ["a missing call key", { key: null }],
    ["a malformed call key", { key: "not-a-key" }],
    ["an agent API key", { source: "agent_key" }],
    ["a board actor", { actor: { type: "board", source: "session" } }],
    ["a non-UUID run", { actor: { runId: "run-a" } }],
  ] as const)("ignores %s", async (_case, change) => {
    const { runId, actor } = await seedRun();
    const options = change as { method?: string; key?: string | null; source?: string; actor?: Record<string, unknown> };
    const asActor = options.actor ? { ...actor, ...options.actor } : options.source ? { ...actor, source: options.source } : actor;
    const { res, end, next } = await invoke(asActor, options);
    expect(next).toHaveBeenCalledOnce();
    res.end();
    expect(end).toHaveBeenCalledOnce();
    expect(persistActivity).not.toHaveBeenCalled();
    expect(await details(runId, "runner.api_received")).toEqual([]);
  });

  it("does not reach the route when the arrival marker cannot be committed", async () => {
    const { actor } = await seedRun();
    persistActivity.mockRejectedValueOnce(new Error("marker not committed"));
    const { next, end } = await invoke(actor);
    expect(next).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ message: "marker not committed" }));
    expect(end).not.toHaveBeenCalled();
  });

  async function serve(actor: unknown, onWrite: () => void) {
    const app = express();
    app.use((req, _res, next) => { req.actor = actor as Request["actor"]; next(); });
    app.use(runnerCallOutcomeMiddleware(db));
    app.post("/comments", (_req, res) => { onWrite(); res.status(201).json({ ok: true }); });
    const server = app.listen(0, "127.0.0.1");
    await new Promise<void>(resolve => server.once("listening", () => resolve()));
    const { port } = server.address() as AddressInfo;
    const post = () => fetch(`http://127.0.0.1:${port}/comments`, { method: "POST",
      headers: { [RUNNER_API_CALL_HEADER]: callKey, "content-type": "application/json" }, body: "{}" });
    return { post, close: () => new Promise<void>(resolve => server.close(() => resolve())) };
  }

  it("refuses a late request from a finished run before its route, and leaves the marker", async () => {
    const { runId, actor } = await seedRun({ finished: true });
    let writes = 0;
    const app = await serve(actor, () => { writes += 1; });
    try {
      const response = await app.post();
      expect(response.status).toBe(409);
      expect(await response.json()).toMatchObject({ code: "runner_call_run_finished" });
      expect(writes).toBe(0);
      expect(await details(runId, "runner.api_received")).toEqual([{ callKey }]);
      // The refusal is a definite 4xx, so the call settles as rejected rather than unknown.
      await writesDone();
      expect(await details(runId, "runner.api_completed")).toEqual([{ callKey, status: 409 }]);
    } finally {
      await app.close();
    }
  });

  it("lets the same request through while its run is unfinished", async () => {
    const { runId, actor } = await seedRun();
    let writes = 0;
    const app = await serve(actor, () => { writes += 1; });
    try {
      expect((await app.post()).status).toBe(201);
      expect(writes).toBe(1);
      expect(await details(runId, "runner.api_received")).toEqual([{ callKey }]);
      await writesDone();
      expect(await details(runId, "runner.api_completed")).toEqual([{ callKey, status: 201 }]);
    } finally {
      await app.close();
    }
  });
});

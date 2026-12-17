import { request as httpRequest } from "node:http";
import { randomUUID } from "node:crypto";
import express from "express";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPaperclipHttpServer } from "../http/server.js";
import { resolveLocalRuntimeApiUrl, runtimeApiInternals } from "../runtime-api.js";
import { closeHttpListenerForShutdown } from "../shutdown.js";
import { executeRunnerApi, type RunnerApiIo } from "../services/native-runtime/runner-api-client.js";
import { markNativeExecutionLeaseReleased, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";

const context = { companyId: "company-a", issueId: "issue-a", issueIdentifier: "API-1", runId: "run-a", workMode: "standard" };
// The run's bearer: the run-bound agent token its tool authority mints (paperclip-runner-tool-authority.ts #apiToken).
const runToken = (runId: string) => createLocalAgentJwt("agent-a", "company-a", "paperclip_runner", runId)!;
const io = (apiUrl: string, runId = context.runId): RunnerApiIo => ({
  apiUrl, token: runToken(runId),
  readFile: async () => { throw new Error("no files in this test"); },
  saveResponse: async () => { throw new Error("no saved responses in this test"); },
});
const log = { info: vi.fn(), warn: vi.fn(), error: vi.fn() };

// A draining controller still owns its live runs until each one finishes or is handed off, and every server call of
// those runs goes to this process's own runtime API: the URL the run's tool authority and its Runner's tunnel took
// when the run started (resolveLocalRuntimeApiUrl). At the shutdown signal only NEW work stops. A live run's calls
// keep being served until the run drain ends; only then does the listener close.
describe("the local runtime API through a controller's drain", () => {
  beforeEach(() => { vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", "drain-test-secret"); });
  afterEach(() => { runtimeApiInternals.resetForTests(); setNativeExecutionActive("run-a", false); vi.unstubAllEnvs(); });

  async function drainingServer(app: express.Express) {
    const server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const apiUrl = resolveLocalRuntimeApiUrl();
    setNativeExecutionActive("run-a", true);
    await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log, closeRunAdmission: vi.fn(),
      servesLiveRunsUntilRunDrain: true });
    return { server, apiUrl, close: async () => { if (server.listening) await new Promise<void>(resolve => server.close(() => resolve())); } };
  }
  const call = (apiUrl: string, headers: Record<string, string>) =>
    fetch(`${apiUrl}/api/companies/company-a/projects`, { headers }).then(response => response.status);
  // An upgrade request's answer: the status line the listener writes before any WebSocket handshake.
  const upgradeStatus = (apiUrl: string, path: string) => new Promise<number>((resolve, reject) => {
    const request = httpRequest(`${apiUrl}${path}`, { headers: { connection: "Upgrade", upgrade: "websocket",
      "sec-websocket-version": "13", "sec-websocket-key": Buffer.from(randomUUID()).toString("base64").slice(0, 24) } });
    request.on("response", response => { resolve(response.statusCode ?? 0); response.resume(); });
    request.on("upgrade", (_response, socket) => { socket.destroy(); resolve(101); });
    request.on("error", reject);
    request.end();
  });

  it("serves a live run's server reads after the shutdown signal, refuses new requests, and closes after the run drain", async () => {
    const app = express();
    app.get("/api/companies/:companyId/projects", (_req, res) => { res.json([{ id: "project-a" }]); });
    const server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    try {
      // What a run's tool authority and its Runner's tunnel take when the run starts.
      const apiUrl = resolveLocalRuntimeApiUrl();
      // run-a executes in this process; run-b is another controller's run.
      setNativeExecutionActive("run-a", true);
      const readAs = (runId: string) => executeRunnerApi({ operationId: "GET /api/companies/{companyId}/projects" },
        { ...context, runId }, io(apiUrl));
      const read = () => readAs("run-a");
      expect(await read()).toMatchObject({ ok: true, status: 200 });

      // The signal (index.ts performShutdown, first step): run admission closes, and so do new requests.
      const closeRunAdmission = vi.fn();
      await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log, closeRunAdmission,
        servesLiveRunsUntilRunDrain: true });
      expect(closeRunAdmission).toHaveBeenCalledOnce();

      // The live run still reads, at the same address its Runner's tunnel uses.
      const during = await read() as { error?: string; data?: unknown };
      expect(during.error).toBeUndefined();
      expect(during).toMatchObject({ ok: true, status: 200 });
      expect(JSON.stringify(during.data)).toContain("project-a");
      expect(resolveLocalRuntimeApiUrl()).toBe(apiUrl);
      // Anything that is not a call of a run live in this process is new work, and is refused: a request with no run,
      // and a call of a run this process does not execute.
      const fresh = await fetch(`${apiUrl}/api/companies/company-a/projects`);
      expect(fresh.status).toBe(503);
      expect(fresh.headers.get("connection")).toBe("close");
      expect(await readAs("run-b")).toMatchObject({ ok: false, status: 503 });

      // The run ended, and with it the run drain: its calls are refused now, and no call of it is left in flight, so
      // the final close (index.ts finalizeServerShutdown) cuts nothing.
      setNativeExecutionActive("run-a", false);
      expect(await read()).toMatchObject({ ok: false, status: 503 });
      expect(await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log })).toBe("closed");
      expect(await read()).toMatchObject({ ok: false, error: "api_transport_failure" });
      expect(() => resolveLocalRuntimeApiUrl()).toThrow("local_runtime_api_listener_unavailable");
    } finally {
      if (server.listening) await new Promise<void>(resolve => server.close(() => resolve()));
    }
  }, 30_000);

  // Admission during the drain is ownership: only a call that carries a verified run token of a run this process still
  // owns, with any run-id header agreeing with that token, reaches the routes. A run that released its lease here is
  // not owned any more.
  it("admits only a verified token of a run this process still owns, with an agreeing run-id header", async () => {
    const app = express();
    app.get("/api/companies/:companyId/projects", (_req, res) => { res.json([]); });
    const { apiUrl, close } = await drainingServer(app);
    try {
      const unsigned = `${Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url")}.${
        Buffer.from(JSON.stringify({ sub: "agent-a", company_id: "company-a", run_id: "run-a" })).toString("base64url")}.forged`;
      expect(await call(apiUrl, { authorization: `Bearer ${unsigned}` })).toBe(503);
      expect(await call(apiUrl, { authorization: "Bearer agent-api-key", "x-paperclip-run-id": "run-a" })).toBe(503);
      expect(await call(apiUrl, { authorization: `Bearer ${runToken("run-b")}`, "x-paperclip-run-id": "run-a" })).toBe(503);
      expect(await call(apiUrl, { authorization: `Bearer ${runToken("run-a")}`, "x-paperclip-run-id": "run-a" })).toBe(200);
      expect(await call(apiUrl, { authorization: `Bearer ${runToken("run-a")}` })).toBe(200);
      markNativeExecutionLeaseReleased("run-a");
      expect(await call(apiUrl, { authorization: `Bearer ${runToken("run-a")}`, "x-paperclip-run-id": "run-a" })).toBe(503);
    } finally {
      await close();
    }
  }, 30_000);

  // A WebSocket upgrade is new work too: after the signal it is refused, except a Runner's own tunnel reconnect, which
  // its handler admits only for a run registered in this process.
  it("refuses new WebSocket upgrades during the drain and still hands a Runner's reconnect to its handler", async () => {
    const app = express();
    const { apiUrl, close } = await drainingServer(app);
    try {
      expect(await upgradeStatus(apiUrl, "/api/plugins/plugin-a/api/stream")).toBe(503);
      // No run is registered here: the Runner tunnel's own handler answers, not the drain.
      expect(await upgradeStatus(apiUrl, `/api/runner/v1/connect/${randomUUID()}`)).toBe(404);
    } finally {
      await close();
    }
  }, 30_000);

  // A live run's call admitted during the drain gets its answer: the final close does not cut it.
  it("lets an admitted live-run call finish before the final close forces the connections shut", async () => {
    const app = express();
    let finish!: () => void;
    const finished = new Promise<void>(resolve => { finish = resolve; });
    let entered!: () => void;
    const writing = new Promise<void>(resolve => { entered = resolve; });
    app.post("/api/issues/:issueId/comments", async (_req, res) => { entered(); await finished; res.status(201).json({ id: "comment-a" }); });
    const { server, apiUrl, close } = await drainingServer(app);
    try {
      const posted = fetch(`${apiUrl}/api/issues/issue-a/comments`, { method: "POST",
        headers: { authorization: `Bearer ${runToken("run-a")}`, "x-paperclip-run-id": "run-a", "content-type": "application/json" },
        body: JSON.stringify({ body: "done" }) }).then(response => response.status, (error: unknown) => String(error));
      // The run drain ends while the comment is being written, and the final close begins.
      await writing;
      setNativeExecutionActive("run-a", false);
      log.info.mockClear();
      const closing = closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 100, log });
      await vi.waitFor(() => expect(log.info).toHaveBeenCalled(), { timeout: 5_000, interval: 20 });
      finish();
      expect(await posted).toBe(201);
      await closing;
    } finally {
      finish();
      await close();
    }
  }, 30_000);
});

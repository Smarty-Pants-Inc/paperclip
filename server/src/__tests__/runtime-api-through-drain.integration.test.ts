import { request as httpRequest } from "node:http";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPaperclipHttpServer } from "../http/server.js";
import { resolveLocalRuntimeApiUrl, runtimeApiInternals } from "../runtime-api.js";
import { closeHttpListenerForShutdown } from "../shutdown.js";
import { executeRunnerApi, type RunnerApiIo } from "../services/native-runtime/runner-api-client.js";
import { markNativeExecutionLeaseReleased, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { liveRunCallLastBoundary, setLiveRunDurableOwnership } from "../http/live-run-call-admission.js";
import { adapterExecutionControls, createAdapterExecutionControl } from "../services/adapter-execution-control.js";
import { legacyControllerLeaseHeldByThisController } from "../services/legacy-controller-lease.js";
import { admittedRunCallsSettled, markRunHandedOffForShutdown } from "../services/heartbeat/shutdown-handoff.js";
import { registerRunnerPrpAuthority, runnerPrpWebSocketInternals } from "../realtime/runner-prp-ws.js";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { agents, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { nativeExecutionLeaseHeldByThisController } from "../services/native-runtime/native-execution-lease.js";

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
      "sec-websocket-version": "13", "sec-websocket-key": randomBytes(16).toString("base64") } });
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

  it("refuses another company's signed call and tunnel registration without disturbing the owner", async () => {
    const database = await startEmbeddedPostgresTestDatabase("drain-company-");
    const db = createDb(database.connectionString);
    const stateDirectory = await mkdtemp(join(tmpdir(), "drain-prp-"));
    const companyId = randomUUID(), other = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const authority = new DurablePrpControlPlane({ stateDirectory, expectedRunnerVersion: "0.3.0",
      expectedRunnerDigest: `sha256:${"a".repeat(64)}`, identity: { runId, runnerInstanceId: randomUUID(),
        environmentLeaseId: randomUUID(), normalizedSessionId: randomUUID(), turnId: randomUUID(), itemId: randomUUID() } });
    const app = express();
    app.get("/api/companies/:companyId/projects", (_req, res) => { res.json([]); });
    const { apiUrl, close } = await drainingServer(app);
    const asCompany = (id: string) => call(apiUrl, { authorization: `Bearer ${createLocalAgentJwt(agentId, id, "paperclip_runner", runId)}` });
    const connect = () => upgradeStatus(apiUrl, `/api/runner/v1/connect/${runId}`);
    try {
      await db.insert(companies).values([{ id: companyId, name: "Holder", issuePrefix: "HLD" },
        { id: other, name: "Other", issuePrefix: "OTH" }]);
      await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
      await db.insert(issues).values({ id: issueId, companyId, title: "Task" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId });
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", leaseOwner: "here",
        leaseExpiresAt: new Date(Date.now() + 60_000), controllerBootId: currentControllerBootId() });
      setLiveRunDurableOwnership(id => nativeExecutionLeaseHeldByThisController(db, id));
      const mismatched = await registerRunnerPrpAuthority({ companyId: other, runId, authority });
      expect(await connect()).toBe(503);
      setNativeExecutionActive(runId, true);
      const wrong = await Promise.all([asCompany(other), connect()]);
      await mismatched.release();
      const own = await registerRunnerPrpAuthority({ companyId, runId, authority });
      expect(await asCompany(companyId)).toBe(200);
      expect(await connect()).toBe(101);
      expect(wrong).toEqual([503, 503]);
      await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      expect(await asCompany(companyId)).toBe(503);
      expect(await connect()).toBe(503);
      await own.release();
    } finally {
      setNativeExecutionActive(runId, false);
      setLiveRunDurableOwnership(null);
      runnerPrpWebSocketInternals.resetForTests();
      await authority.stop();
      await close();
      await database.cleanup();
      await rm(stateDirectory, { recursive: true, force: true });
    }
  }, 60_000);

  // The lease read the server registers: this controller's boot, a lease owner, and a lease that has not expired.
  it("reads this controller's live execution lease from the database", async () => {
    const database = await startEmbeddedPostgresTestDatabase("drain-lease-ownership-");
    const db = createDb(database.connectionString);
    try {
      const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "Drain", issuePrefix: "DRN" });
      await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
      await db.insert(issues).values({ id: issueId, companyId, title: "Task" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId });
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", leaseOwner: "here",
        leaseExpiresAt: new Date(Date.now() + 60_000), controllerBootId: currentControllerBootId() });
      expect(await nativeExecutionLeaseHeldByThisController(db, runId)).toBe(true);
      await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, runId));
      expect(await nativeExecutionLeaseHeldByThisController(db, runId)).toBe(false);
      await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() + 60_000), controllerBootId: randomUUID() })
        .where(eq(nativeRunFinalizations.runId, runId));
      expect(await nativeExecutionLeaseHeldByThisController(db, runId)).toBe(false);
    } finally {
      await database.cleanup();
    }
  }, 60_000);

  // A Runner's tunnel reconnect during the drain is answered only for a run this controller still owns: a registered
  // run that is not owned here gets no handshake.
  it("answers a Runner's reconnect during the drain only for a run this controller owns", async () => {
    const app = express();
    const handleUpgrade = vi.fn((_request: unknown, socket: { end: (data: string) => void }) => {
      socket.end("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n");
    });
    const { apiUrl, close } = await drainingServer(app);
    const runId = "00000000-0000-4000-8000-000000000778";
    try {
      await registerRunnerPrpAuthority({ companyId: "company-a", runId,
        authority: { handleUpgrade, queueCommand: vi.fn() } as unknown as DurablePrpControlPlane });
      expect(await upgradeStatus(apiUrl, `/api/runner/v1/connect/${runId}`)).toBe(503);
      expect(handleUpgrade).not.toHaveBeenCalled();
      setNativeExecutionActive(runId, true);
      expect(await upgradeStatus(apiUrl, `/api/runner/v1/connect/${runId}`)).toBe(101);
      expect(handleUpgrade).toHaveBeenCalledOnce();
    } finally {
      setNativeExecutionActive(runId, false);
      runnerPrpWebSocketInternals.resetForTests();
      await close();
    }
  }, 30_000);

  // The hand-over fence is read again after the lease proof: a run handed to the next server while its proof was being
  // read is refused, for a call and for a Runner reconnect.
  it("refuses a call or reconnect whose run was handed off while its lease proof was being read", async () => {
    const app = express();
    app.get("/api/companies/:companyId/projects", (_req, res) => { res.json([]); });
    const handleUpgrade = vi.fn();
    // Distinct runs, so each is still unfenced when its own proof starts.
    const runId = "00000000-0000-4000-8000-000000000779", tunnelRunId = "00000000-0000-4000-8000-000000000780";
    const proofs: string[] = [];
    setLiveRunDurableOwnership(async id => { proofs.push(id); markRunHandedOffForShutdown(id); return true; });
    const { apiUrl, close } = await drainingServer(app);
    try {
      setNativeExecutionActive(runId, true);
      setNativeExecutionActive(tunnelRunId, true);
      expect(await call(apiUrl, { authorization: `Bearer ${runToken(runId)}` })).toBe(503);
      await registerRunnerPrpAuthority({ companyId: "company-a", runId: tunnelRunId,
        authority: { handleUpgrade, queueCommand: vi.fn() } as unknown as DurablePrpControlPlane });
      expect(await upgradeStatus(apiUrl, `/api/runner/v1/connect/${tunnelRunId}`)).toBe(503);
      expect(handleUpgrade).not.toHaveBeenCalled();
      // Both reached their lease proof: the refusal came from the fence read after it.
      expect(proofs).toEqual([runId, tunnelRunId]);
    } finally {
      setLiveRunDurableOwnership(null);
      setNativeExecutionActive(runId, false);
      setNativeExecutionActive(tunnelRunId, false);
      runnerPrpWebSocketInternals.resetForTests();
      await close();
    }
  }, 30_000);

  // A legacy run's call is admitted only while its adapter execution is live and unaborted, still the same execution
  // after the lease proof, and this controller holds the run's legacy controller lease.
  it("admits a legacy run's call only while its execution is live and this controller holds its lease", async () => {
    const app = express();
    app.get("/api/companies/:companyId/projects", (_req, res) => { res.json([]); });
    let leaseHeld = true;
    let during: (() => void) | undefined;
    const kinds: string[] = [];
    setLiveRunDurableOwnership(async (id, kind) => { kinds.push(kind); during?.(); return leaseHeld; });
    const { apiUrl, close } = await drainingServer(app);
    const runId = "run-legacy";
    const asRun = { authorization: `Bearer ${runToken(runId)}` };
    try {
      const control = createAdapterExecutionControl();
      adapterExecutionControls.set(runId, control);
      expect(await call(apiUrl, asRun)).toBe(200);
      expect(kinds).toEqual(["legacy"]);
      leaseHeld = false;
      expect(await call(apiUrl, asRun)).toBe(503);
      leaseHeld = true;
      during = () => adapterExecutionControls.set(runId, createAdapterExecutionControl());
      expect(await call(apiUrl, asRun)).toBe(503);
      during = undefined;
      adapterExecutionControls.get(runId)!.controller.abort();
      expect(await call(apiUrl, asRun)).toBe(503);
    } finally {
      adapterExecutionControls.delete(runId);
      setLiveRunDurableOwnership(null);
      await close();
    }
  }, 30_000);

  // The legacy lease read the server registers: a running legacy run under this controller's boot with a live lease.
  it("reads this controller's live legacy controller lease from the database", async () => {
    const database = await startEmbeddedPostgresTestDatabase("drain-legacy-lease-");
    const db = createDb(database.connectionString);
    try {
      const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "Drain", issuePrefix: "DRL" });
      await db.insert(agents).values({ id: agentId, companyId, name: "Agent" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "legacy",
        controllerBootId: currentControllerBootId(), controllerLeaseExpiresAt: new Date(Date.now() + 60_000) });
      expect(await legacyControllerLeaseHeldByThisController(db, runId)).toBe(true);
      await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, runId));
      expect(await legacyControllerLeaseHeldByThisController(db, runId)).toBe(false);
      await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + 60_000), controllerBootId: randomUUID() })
        .where(eq(heartbeatRuns.id, runId));
      expect(await legacyControllerLeaseHeldByThisController(db, runId)).toBe(false);
      await db.update(heartbeatRuns).set({ controllerBootId: currentControllerBootId(), status: "succeeded" }).where(eq(heartbeatRuns.id, runId));
      expect(await legacyControllerLeaseHeldByThisController(db, runId)).toBe(false);
    } finally {
      await database.cleanup();
    }
  }, 60_000);

  // Middleware can await between admission and the route handler. A run handed to the next server meanwhile is not
  // served by this controller: the last boundary before the handler refuses its call.
  it("refuses an admitted call whose run is handed over while middleware awaits before its handler", async () => {
    const app = express();
    let release!: () => void;
    let entered!: () => void;
    const awaitingMiddleware = new Promise<void>(resolve => { entered = resolve; });
    const gate = new Promise<void>(resolve => { release = resolve; });
    app.use(async (_req, _res, next) => { entered(); await gate; next(); });
    app.use(liveRunCallLastBoundary);
    const served = vi.fn();
    app.get("/api/companies/:companyId/projects", (_req, res) => { served(); res.json([]); });
    const runId = "run-handed-over-in-middleware";
    const { apiUrl, close } = await drainingServer(app);
    try {
      setNativeExecutionActive(runId, true);
      const status = call(apiUrl, { authorization: `Bearer ${runToken(runId)}` });
      await awaitingMiddleware;
      markRunHandedOffForShutdown(runId);
      release();
      expect(await status).toBe(503);
      expect(served).not.toHaveBeenCalled();
      // A run still owned is served through the same boundary.
      setNativeExecutionActive("run-still-owned", true);
      expect(await call(apiUrl, { authorization: `Bearer ${runToken("run-still-owned")}` })).toBe(200);
    } finally {
      setNativeExecutionActive(runId, false);
      setNativeExecutionActive("run-still-owned", false);
      release();
      await close();
    }
  }, 30_000);

  // Handing a run over releases its lease only after the run's admitted calls have finished (bounded), so the next
  // controller never takes the run while this one still serves one of its calls.
  it("lets a hand-over wait for the run's admitted calls before it releases the run", async () => {
    const app = express();
    let release!: () => void;
    let entered!: () => void;
    const inHandler = new Promise<void>(resolve => { entered = resolve; });
    const gate = new Promise<void>(resolve => { release = resolve; });
    app.post("/api/issues/:issueId/comments", async (_req, res) => { entered(); await gate; res.status(201).json({ id: "comment-a" }); });
    const { apiUrl, close } = await drainingServer(app);
    const runId = "run-handed-over-while-writing";
    try {
      setNativeExecutionActive(runId, true);
      const posted = fetch(`${apiUrl}/api/issues/issue-a/comments`, { method: "POST",
        headers: { authorization: `Bearer ${runToken(runId)}`, "content-type": "application/json" }, body: "{}" })
        .then(response => response.status);
      await inHandler;
      expect(await admittedRunCallsSettled([runId], 100)).toBe(false);
      const settled = admittedRunCallsSettled([runId], 10_000);
      release();
      expect(await posted).toBe(201);
      expect(await settled).toBe(true);
    } finally {
      setNativeExecutionActive(runId, false);
      release();
      await close();
    }
  }, 30_000);
});

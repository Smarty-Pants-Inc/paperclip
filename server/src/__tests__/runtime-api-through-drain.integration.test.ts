import { request as httpRequest } from "node:http";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations, projects, type Db } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPaperclipHttpServer } from "../http/server.js";
import { liveRunCallLastBoundary, setLiveRunDurableOwnership } from "../http/live-run-call-admission.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { idleAdmissionMiddleware, trackIdleRequestHandlers } from "../middleware/idle-admission.js";
import { registerRunnerPrpAuthority, runnerPrpWebSocketInternals } from "../realtime/runner-prp-ws.js";
import { projectRoutes } from "../routes/projects.js";
import { resolveLocalRuntimeApiUrl, runtimeApiInternals } from "../runtime-api.js";
import { adapterExecutionControls, createAdapterExecutionControl } from "../services/adapter-execution-control.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { admittedRunCallsSettled, markRunHandedOffForShutdown } from "../services/heartbeat/shutdown-handoff.js";
import { legacyControllerLeaseHeldByThisController } from "../services/legacy-controller-lease.js";
import { bindNativeExecutionLease, markNativeExecutionLeaseReleased, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { nativeExecutionLeaseHeldByThisController } from "../services/native-runtime/native-execution-lease.js";
import { executeRunnerApi } from "../services/native-runtime/runner-api-client.js";
import { closeHttpListenerForShutdown } from "../shutdown.js";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Real HTTP admission, execution leases, signed Runner calls and PRP handshakes. Every test gets a new
// execution identity so a previous hand-over, control or closed connection cannot supply its evidence.
describe("the local runtime API through a controller's drain", () => {
  const companyId = randomUUID(), other = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  let db: Db, database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let runId: string, leaseOwner: string, apiUrl: string, server: ReturnType<typeof createPaperclipHttpServer>;
  const binding = () => ({ companyId, runId, leaseOwner, controllerGeneration: 1 });
  const token = (company = companyId, id = runId) => createLocalAgentJwt(agentId, company, "paperclip_runner", id)!;
  const url = () => `${apiUrl}/api/companies/${companyId}/projects`;
  const call = (bearer = token(), header?: string) => fetch(url(), { headers: { authorization: `Bearer ${bearer}`,
    ...(header ? { "x-paperclip-run-id": header } : {}) } }).then(response => response.status);
  const upgrade = (path = `/api/runner/v1/connect/${runId}`) => new Promise<number>((resolve, reject) => {
    const request = httpRequest(`${apiUrl}${path}`, { headers: { connection: "Upgrade", upgrade: "websocket",
      "sec-websocket-version": "13", "sec-websocket-key": randomBytes(16).toString("base64") } });
    request.on("response", response => { resolve(response.statusCode ?? 0); response.resume(); });
    request.on("upgrade", (_response, socket) => { socket.destroy(); resolve(101); });
    request.on("error", reject);
    request.end();
  });
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("drain-ownership-");
    db = createDb(database.connectionString);
    await db.insert(companies).values([{ id: companyId, name: "Holder", issuePrefix: "HLD" },
      { id: other, name: "Other", issuePrefix: "OTH" }]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", status: "active", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", assigneeAgentId: agentId });
    await db.insert(projects).values({ companyId, name: "project-a" });
    setLiveRunDurableOwnership((run, lease) => lease ? nativeExecutionLeaseHeldByThisController(db, lease)
      : legacyControllerLeaseHeldByThisController(db, run));
  }, 60_000);
  afterAll(async () => { setLiveRunDurableOwnership(null); await database?.cleanup(); });
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    runId = randomUUID();
    leaseOwner = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId });
    await db.insert(nativeRunFinalizations).values({ ...binding(), issueId, phase: "observed",
      leaseExpiresAt: new Date(Date.now() + 60_000), controllerBootId: currentControllerBootId() });
    setNativeExecutionActive(runId, true);
    bindNativeExecutionLease(binding());
  });
  afterEach(async () => {
    setNativeExecutionActive(runId, false, companyId);
    adapterExecutionControls.delete(runId);
    runnerPrpWebSocketInternals.resetForTests();
    if (server?.listening) {
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
    runtimeApiInternals.resetForTests();
    vi.unstubAllEnvs();
  });

  async function listen(options: { beforeBoundary?: express.RequestHandler; afterBoundary?: express.RequestHandler; drain?: boolean } = {}) {
    const app = express();
    app.use(idleAdmissionMiddleware);
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    if (options.beforeBoundary) app.use(options.beforeBoundary);
    app.use(liveRunCallLastBoundary);
    if (options.afterBoundary) app.use(options.afterBoundary);
    app.use("/api", projectRoutes(db));
    app.use(errorHandler);
    trackIdleRequestHandlers(app);
    server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    apiUrl = resolveLocalRuntimeApiUrl();
    if (options.drain !== false) await drain();
  }
  async function drain() {
    let closed = 0;
    await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log: console,
      closeRunAdmission: () => { closed++; }, servesLiveRunsUntilRunDrain: true });
    expect(closed).toBe(1);
  }
  async function tunnel(action: (authority: DurablePrpControlPlane) => Promise<void>) {
    const stateDirectory = await mkdtemp(join(tmpdir(), "drain-prp-"));
    const authority = new DurablePrpControlPlane({ stateDirectory, expectedRunnerVersion: "0.3.0",
      expectedRunnerDigest: `sha256:${"a".repeat(64)}`, identity: { runId, runnerInstanceId: randomUUID(),
        environmentLeaseId: randomUUID(), normalizedSessionId: randomUUID(), turnId: randomUUID(), itemId: randomUUID() } });
    try { await action(authority); }
    finally { await authority.stop(); await rm(stateDirectory, { recursive: true, force: true }); }
  }
  // Hold the actual proof reads, not the callback that returns their answers. Observe the wait before changing ownership.
  async function duringLeaseRead(legacy: boolean, pending: () => Promise<number>[], change: () => void) {
    const locked = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const lock = db.transaction(async tx => {
      await tx.execute(legacy ? sql`lock table heartbeat_runs in access exclusive mode`
        : sql`lock table native_run_finalizations in access exclusive mode`);
      locked.resolve();
      await release.promise;
    });
    await locked.promise;
    const requests = pending();
    try {
      await expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity
        where datname=current_database() and wait_event_type='Lock' and wait_event='relation'`)).length,
        { timeout: 5_000 }).toBe(requests.length);
      change();
    } finally { release.resolve(); await lock; }
    return Promise.all(requests);
  }

  it("serves a live run's server reads after the shutdown signal, refuses new requests, and closes after the run drain", async () => {
    await listen({ drain: false });
    const read = (id = runId) => executeRunnerApi({ operationId: "GET /api/companies/{companyId}/projects" },
      { companyId, issueId, runId: id, workMode: "standard" }, { apiUrl, token: token(companyId, id),
        readFile: async () => { throw new Error("no files"); }, saveResponse: async () => { throw new Error("no binary response"); } });
    expect(await read()).toMatchObject({ ok: true, status: 200 });
    await drain();
    const during = await read();
    expect(during).toMatchObject({ ok: true, status: 200 });
    expect(JSON.stringify(during)).toContain("project-a");
    expect(resolveLocalRuntimeApiUrl()).toBe(apiUrl);
    const fresh = await fetch(url());
    expect(fresh.status).toBe(503);
    expect(fresh.headers.get("connection")).toBe("close");
    expect(await read(randomUUID())).toMatchObject({ ok: false, status: 503 });
    setNativeExecutionActive(runId, false, companyId);
    expect(await read()).toMatchObject({ ok: false, status: 503 });
    expect(await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log: console })).toBe("closed");
    expect(await read()).toMatchObject({ ok: false, error: "api_transport_failure" });
    expect(() => resolveLocalRuntimeApiUrl()).toThrow("local_runtime_api_listener_unavailable");
  });

  it("requires the signed run identity and an agreeing header, and refuses a released execution", async () => {
    await listen();
    const unsigned = `${Buffer.from(JSON.stringify({ alg: "HS256", typ: "JWT" })).toString("base64url")}.${
      Buffer.from(JSON.stringify({ sub: agentId, company_id: companyId, run_id: runId })).toString("base64url")}.forged`;
    expect(await call(unsigned)).toBe(503);
    expect(await call("agent-api-key", runId)).toBe(503);
    expect(await call(token(), randomUUID())).toBe(503);
    expect(await call(token(), runId)).toBe(200);
    expect(await call()).toBe(200);
    markNativeExecutionLeaseReleased(binding());
    expect(await call()).toBe(503);
  });

  it("refuses new upgrades and leaves unknown Runner routes to tunnel registration", async () => {
    await listen();
    expect(await upgrade("/api/plugins/plugin-a/api/stream")).toBe(503);
    expect(await upgrade()).toBe(404);
  });

  it("refuses another company's signed call and tunnel registration without disturbing the owner", async () => {
    await listen();
    await tunnel(async authority => {
      const mismatched = await registerRunnerPrpAuthority({ companyId: other, runId, authority });
      expect(await Promise.all([call(token(other)), upgrade()])).toEqual([503, 503]);
      expect(await nativeExecutionLeaseHeldByThisController(db, { ...binding(), companyId: other })).toBe(false);
      await mismatched.release();
      const own = await registerRunnerPrpAuthority({ companyId, runId, authority });
      expect(await call()).toBe(200);
      expect(await upgrade()).toBe(101);
      await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      expect(await call()).toBe(503);
      expect(await upgrade()).toBe(503);
      await own.release();
    });
  });

  it("checks boot, generation and exact token, not just an unexpired lease", async () => {
    await listen();
    expect(await nativeExecutionLeaseHeldByThisController(db, binding())).toBe(true);
    for (const patch of [{ controllerBootId: randomUUID() }, { controllerGeneration: 2 }, { leaseOwner: `native-finalizer:${randomUUID()}` }]) {
      await db.update(nativeRunFinalizations).set({ controllerBootId: currentControllerBootId(), controllerGeneration: 1, leaseOwner, ...patch })
        .where(eq(nativeRunFinalizations.runId, runId));
      expect(await call()).toBe(503);
    }
  });

  it("refuses a call and registered reconnect handed over during their lease reads", async () => {
    await listen();
    await tunnel(async authority => {
      const registered = await registerRunnerPrpAuthority({ companyId, runId, authority });
      expect(await duringLeaseRead(false, () => [call(), upgrade()], () => markRunHandedOffForShutdown(runId))).toEqual([503, 503]);
      expect(await call()).toBe(503);
      await registered.release();
    });
  });

  it("requires the same live adapter control and the company's live running legacy lease", async () => {
    setNativeExecutionActive(runId, false, companyId);
    const live = { controllerBootId: currentControllerBootId(), controllerLeaseExpiresAt: new Date(Date.now() + 60_000) };
    await db.update(heartbeatRuns).set({ ...live, runtimeMode: "legacy" }).where(eq(heartbeatRuns.id, runId));
    adapterExecutionControls.set(runId, createAdapterExecutionControl());
    await listen();
    expect(await call()).toBe(200);
    expect(await call(token(other))).toBe(503);
    expect(await duringLeaseRead(true, () => [call()], () => adapterExecutionControls.set(runId, createAdapterExecutionControl()))).toEqual([503]);
    adapterExecutionControls.get(runId)!.controller.abort();
    expect(await call()).toBe(503);
    adapterExecutionControls.set(runId, createAdapterExecutionControl());
    for (const patch of [{ controllerLeaseExpiresAt: new Date(0) }, { controllerBootId: randomUUID() }, { status: "succeeded" }]) {
      await db.update(heartbeatRuns).set({ ...live, ...patch }).where(eq(heartbeatRuns.id, runId));
      expect(await call()).toBe(503);
    }
  });

  it("refuses a call handed off while middleware awaits before the route", async () => {
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    await listen({ beforeBoundary: async (_req, _res, next) => { entered.resolve(); await release.promise; next(); } });
    const response = call();
    await entered.promise;
    markRunHandedOffForShutdown(runId);
    release.resolve();
    expect(await response).toBe(503);
  });

  it("waits for a call of the right company and lets it finish during final listener close", async () => {
    const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    await listen({ afterBoundary: async (_req, _res, next) => { entered.resolve(); await release.promise; next(); } });
    const response = call();
    await entered.promise;
    expect(await admittedRunCallsSettled([{ companyId: other, runId }], 100)).toBe(true);
    expect(await admittedRunCallsSettled([binding()], 100)).toBe(false);
    const settled = admittedRunCallsSettled([binding()], 10_000);
    const closing = closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 100, log: console });
    await expect.poll(() => server.listening).toBe(false);
    release.resolve();
    expect(await response).toBe(200);
    expect(await settled).toBe(true);
    await closing;
  });
});

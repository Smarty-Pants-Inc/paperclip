// test-budget:allow-standalone-db: stand-alone fork integration case for a plugin's startup-stage report during environmentAcquireLease; it needs a real worker process and its own embedded PostgreSQL.
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  heartbeatRuns,
  issues,
  plugins,
  sandboxCreationOperations,
} from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createHostClientHandlers } from "@paperclipai/plugin-sdk";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { createRunPreparationTiming } from "../services/execution-preparation-timing.js";
import {
  beginRunStartupStages,
  clearAllRunStartupStages,
  getRunStartupStage,
  noteRunStartupStep,
  openPluginStartupWindow,
  reportPluginStartupStage,
} from "../services/run-startup-stage.js";
import { NativeExecutionContext } from "../services/native-runtime/native-execution-context.js";

const support = await getEmbeddedPostgresTestSupport();
const databaseSuite = support.supported ? describe : describe.skip;

type AcquireReply = { ok: boolean; providerLeaseId?: string; error?: string };
type Deferred<T> = { promise: Promise<T>; resolve: (value: T) => void };

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((done) => { resolve = done; });
  return { promise, resolve };
}

interface Scenario {
  entered: Deferred<void>;
  reply: Deferred<AcquireReply>;
  seen: Deferred<void>;
  lateAllowed: Deferred<boolean>;
  lateDone: Deferred<void>;
  request?: unknown;
}

function createScenario(): Scenario {
  return {
    entered: deferred<void>(),
    reply: deferred<AcquireReply>(),
    seen: deferred<void>(),
    lateAllowed: deferred<boolean>(),
    lateDone: deferred<void>(),
  };
}

async function readJson(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  if (chunks.length === 0) return undefined;
  try { return JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { return undefined; }
}

async function sendJson(response: ServerResponse, status: number, body: unknown) {
  if (response.writableEnded) return;
  response.writeHead(status, { "content-type": "application/json" });
  response.end(JSON.stringify(body));
}

databaseSuite("a plugin reports Waiting for a clean sandbox during environment acquisition", () => {
  let db!: ReturnType<typeof createDb>;
  let stopDb: (() => Promise<void>) | undefined;
  let controlServer!: Server;
  let controlUrl = "";
  const scenarios = new Map<string, Scenario>();
  const manager = createPluginWorkerManager();
  const eventBus = createPluginEventBus();
  let hostServices: ReturnType<typeof buildHostServices> | undefined;
  const pluginId = randomUUID();
  const pluginKey = `test.${pluginId}`;
  const sandboxDriverKey = "acquire-stage-sandbox";
  const taskDriverKey = "acquire-stage-tasks";
  const configSchema = {
    type: "object",
    properties: {
      controlUrl: { type: "string" },
      token: { type: "string" },
      reportAs: { type: "string" },
      stage: { type: "string" },
      reportTaskId: { type: "string" },
      lateReport: { type: "boolean" },
      lateReportAs: { type: "string" },
      lateReportTaskId: { type: "string" },
      lateStage: { type: "string" },
    },
    additionalProperties: true,
  };
  const manifest: PaperclipPluginManifestV1 = {
    id: pluginKey,
    apiVersion: 1,
    version: "1.0.0",
    displayName: "Acquire startup stage fixture",
    description: "Real plugin worker for acquire startup-stage reporting",
    author: "Paperclip",
    categories: ["automation"],
    capabilities: ["environment.drivers.register"],
    entrypoints: { worker: "acquire-startup-stage.fork.mjs" },
    environmentDrivers: [
      {
        driverKey: sandboxDriverKey,
        kind: "sandbox_provider",
        displayName: "Acquire stage sandbox",
        supportsReusableLeases: false,
        configSchema,
      },
      {
        driverKey: taskDriverKey,
        kind: "environment_driver",
        displayName: "Acquire stage tasks",
        supportsTasks: true,
        configSchema,
      },
    ],
  };

  const scenarioFor = (token: string) => {
    let scenario = scenarios.get(token);
    if (!scenario) {
      scenario = createScenario();
      scenarios.set(token, scenario);
    }
    return scenario;
  };

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("environment-acquire-startup-stage");
    stopDb = started.cleanup;
    db = createDb(started.connectionString);
    controlServer = createServer(async (request, response) => {
      const url = new URL(request.url ?? "/", "http://127.0.0.1");
      const token = url.searchParams.get("token") ?? "";
      const scenario = scenarioFor(token);
      if (request.method === "POST" && url.pathname === "/acquire") {
        scenario.request = await readJson(request);
        scenario.entered.resolve();
        const reply = await scenario.reply.promise;
        await sendJson(response, 200, reply);
        return;
      }
      if (request.method === "POST" && url.pathname === "/seen") {
        scenario.seen.resolve();
        await sendJson(response, 200, { ok: true });
        return;
      }
      if (request.method === "GET" && url.pathname === "/late") {
        const allowed = await scenario.lateAllowed.promise;
        await sendJson(response, allowed ? 200 : 409, { ok: allowed });
        return;
      }
      if (request.method === "POST" && url.pathname === "/late-done") {
        scenario.lateDone.resolve();
        await sendJson(response, 200, { ok: true });
        return;
      }
      await sendJson(response, 404, { error: "unknown fixture control path" });
    });
    await new Promise<void>((resolveListen) => controlServer.listen(0, "127.0.0.1", resolveListen));
    const address = controlServer.address();
    if (!address || typeof address === "string") throw new Error("Fixture control server did not listen");
    controlUrl = `http://127.0.0.1:${address.port}`;
    await db.insert(plugins).values({
      id: pluginId,
      pluginKey,
      packageName: "acquire-startup-stage-fixture",
      version: manifest.version,
      apiVersion: 1,
      categories: manifest.categories,
      status: "ready",
      manifestJson: manifest,
    });
    hostServices = buildHostServices(db, pluginId, pluginKey, eventBus, undefined, {
      pluginWorkerManager: manager,
      manifest,
    });
    const hostHandlers = createHostClientHandlers({
      pluginId,
      capabilities: manifest.capabilities,
      services: hostServices,
    });
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", "acquire-startup-stage.fork.mjs"),
      manifest,
      config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1,
      hostHandlers,
    });
  }, 120_000);

  beforeEach(() => {
    scenarios.clear();
  });

  // Every case has its own company; the database goes with the suite.
  afterEach(() => clearAllRunStartupStages());

  afterAll(async () => {
    clearAllRunStartupStages();
    await manager.stopAll();
    hostServices?.dispose();
    if (controlServer.listening) {
      controlServer.closeAllConnections();
      await new Promise<void>((resolveClose) => controlServer.close(() => resolveClose()));
    }
    await stopDb?.();
  });

  async function seedRun(kind: "sandbox" | "plugin", token: string, extra: Record<string, unknown> = {}, existingCompanyId?: string) {
    const companyId = existingCompanyId ?? randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const environmentId = randomUUID();
    if (!existingCompanyId) await db.insert(companies).values({
      id: companyId,
      name: `Acquire stage tenant ${companyId.slice(0, 8)}`,
      issuePrefix: `AS${companyId.slice(0, 8).replace(/-/g, "").toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Acquire stage runner ${agentId.slice(0, 8)}`,
      role: "engineer",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      identifier: `AS-${issueId.slice(0, 8)}`,
      title: "Wait for a clean sandbox",
      status: "in_progress",
      priority: "medium",
      workMode: "standard",
      assigneeAgentId: agentId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      issueId,
      nativeIssueId: issueId,
      invocationSource: "assignment",
      runtimeMode: "native",
      status: "running",
    });
    const config = kind === "sandbox"
      ? { provider: sandboxDriverKey, controlUrl, token, ...extra }
      : { pluginKey, driverKey: taskDriverKey, driverConfig: { controlUrl, token, ...extra } };
    const [row] = await db.insert(environments).values({
      id: environmentId,
      name: `Acquire stage env ${environmentId.slice(0, 8)}`,
      driver: kind === "sandbox" ? "sandbox" : "plugin",
      status: "active",
      config,
    }).returning();
    return {
      companyId,
      agentId,
      issueId,
      runId,
      environment: row as unknown as Environment,
    };
  }

  function acquireInput(seeded: Awaited<ReturnType<typeof seedRun>>) {
    return {
      companyId: seeded.companyId,
      agentId: seeded.agentId,
      issueId: seeded.issueId,
      environment: seeded.environment,
      heartbeatRunId: seeded.runId,
      adapterType: "paperclip_runner",
      persistedExecutionWorkspace: null,
    };
  }

  function trackStages(companyId: string) {
    const stages: Array<{ runId: string; stage: string | null }> = [];
    const unsubscribe = subscribeCompanyLiveEvents(companyId, (event) => {
      if (event.type !== "heartbeat.run.startup_stage") return;
      const payload = event.payload as { runId?: unknown; stage?: unknown };
      if (typeof payload.runId !== "string") return;
      stages.push({ runId: payload.runId, stage: typeof payload.stage === "string" ? payload.stage : null });
    });
    return {
      all: stages,
      forRun: (runId: string) => stages.filter(entry => entry.runId === runId).map(entry => entry.stage),
      stop: unsubscribe,
    };
  }

  it.each(["sandbox", "plugin"] as const)(
    "shows Waiting for a clean sandbox during acquire and the next real stage replaces it (%s)",
    async (kind) => {
      const token = randomUUID();
      const scenario = scenarioFor(token);
      const seeded = await seedRun(kind, token, { reportAs: "operation" });
      const live = trackStages(seeded.companyId);
      beginRunStartupStages({ id: seeded.runId, companyId: seeded.companyId, agentId: seeded.agentId, issueId: seeded.issueId });
      const prepare = createRunPreparationTiming(seeded.runId);
      const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
      const acquire = prepare("workspace_environment_acquire", () => runtime.acquireRunLease(acquireInput(seeded)));
      try {
        await scenario.entered.promise;
        expect(getRunStartupStage(seeded.runId)?.stage).toBe("waiting_for_sandbox");
        expect(live.forRun(seeded.runId), `live stages=${live.forRun(seeded.runId).join(",")}`).toContain("waiting_for_sandbox");
        expect(live.forRun(seeded.runId).at(-1)).toBe("waiting_for_sandbox");
        scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
        const acquired = await acquire;
        expect(acquired.lease.providerLeaseId).toBe(`lease-${token}`);
        // The acquire settled: the plugin's stage is gone, Core's acquire stage shows again.
        expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
        expect(live.forRun(seeded.runId).at(-1)).toBe("starting_environment");
        noteRunStartupStep(seeded.runId, "heartbeat.prepare.workspace_environment_realize");
        expect(getRunStartupStage(seeded.runId)?.stage).toBe("preparing_workspace");
        expect(live.forRun(seeded.runId).at(-1)).toBe("preparing_workspace");
      } finally {
        scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
        await acquire.catch(() => undefined);
        live.stop();
      }
    },
    60_000,
  );

  it.each(["operation", "run"] as const)(
    "ignores a report made after the acquire settled (%s identifier)",
    async (identifier) => {
      const token = randomUUID();
      const scenario = scenarioFor(token);
      const seeded = await seedRun("sandbox", token, {
        lateReport: true,
        lateReportAs: identifier,
      });
      const live = trackStages(seeded.companyId);
      beginRunStartupStages({ id: seeded.runId, companyId: seeded.companyId, agentId: seeded.agentId, issueId: seeded.issueId });
      const prepare = createRunPreparationTiming(seeded.runId);
      const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
      const acquire = prepare("workspace_environment_acquire", () => runtime.acquireRunLease(acquireInput(seeded)));
      try {
        await scenario.entered.promise;
        expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
        scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
        await acquire;
        expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
        // Only now let the worker report the stage, after the acquire call returned.
        scenario.lateAllowed.resolve(true);
        await scenario.lateDone.promise;
        expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
        expect(live.forRun(seeded.runId), `live stages=${live.forRun(seeded.runId).join(",")}`)
          .not.toContain("waiting_for_sandbox");
      } finally {
        scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
        scenario.lateAllowed.resolve(true);
        await acquire.catch(() => undefined);
        live.stop();
      }
    },
    60_000,
  );

  it.each([
    ["run", "the same company"], ["operation", "the same company"], ["run", "another company"], ["operation", "another company"],
  ] as const)("ignores a report that one open acquire makes for another (%s identifier, %s)", async (identifier, where) => {
    const waitingToken = randomUUID(), reportingToken = randomUUID();
    const waitingScenario = scenarioFor(waitingToken), reportingScenario = scenarioFor(reportingToken);
    const waiting = await seedRun("sandbox", waitingToken);
    const live = trackStages(waiting.companyId);
    beginRunStartupStages({ id: waiting.runId, companyId: waiting.companyId, agentId: waiting.agentId, issueId: waiting.issueId });
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const waitingAcquire = createRunPreparationTiming(waiting.runId)("workspace_environment_acquire", () => runtime.acquireRunLease(acquireInput(waiting)));
    let reportingAcquire: Promise<unknown> = Promise.resolve();
    try {
      // Both acquire calls are open in the one plugin process, and the second one names the first one's run.
      await waitingScenario.entered.promise;
      const call = waitingScenario.request as { runId: string; creationOperationId: string };
      expect(call).toEqual(expect.objectContaining({ runId: waiting.runId, creationOperationId: expect.any(String) }));
      const reporting = await seedRun("sandbox", reportingToken, { reportTaskId: identifier === "run" ? call.runId : call.creationOperationId },
        where === "the same company" ? waiting.companyId : undefined);
      beginRunStartupStages({ id: reporting.runId, companyId: reporting.companyId, agentId: reporting.agentId, issueId: reporting.issueId });
      reportingAcquire = createRunPreparationTiming(reporting.runId)("workspace_environment_acquire", () => runtime.acquireRunLease(acquireInput(reporting)));
      await reportingScenario.entered.promise;
      expect(getRunStartupStage(waiting.runId)?.stage).toBe("starting_environment");
      expect(getRunStartupStage(reporting.runId)?.stage).toBe("starting_environment");
      reportingScenario.reply.resolve({ ok: true, providerLeaseId: `lease-${reportingToken}` });
      await reportingAcquire;
      expect(getRunStartupStage(waiting.runId)?.stage).toBe("starting_environment");
      waitingScenario.reply.resolve({ ok: true, providerLeaseId: `lease-${waitingToken}` });
      await waitingAcquire;
      expect(live.all.map(entry => entry.stage)).not.toContain("waiting_for_sandbox");
    } finally {
      reportingScenario.reply.resolve({ ok: true, providerLeaseId: `lease-${reportingToken}` });
      waitingScenario.reply.resolve({ ok: true, providerLeaseId: `lease-${waitingToken}` });
      await Promise.allSettled([waitingAcquire, reportingAcquire]);
      live.stop();
    }
  }, 60_000);

  it.each(["the same company", "another company"] as const)(
    "ignores a report that an acquire makes for an ordinary task of the same plugin (%s)", async (where) => {
      const token = randomUUID(), scenario = scenarioFor(token), taskId = `task-${randomUUID()}`;
      const busy = await seedRun("plugin", randomUUID());
      const live = trackStages(busy.companyId);
      beginRunStartupStages({ id: busy.runId, companyId: busy.companyId, agentId: busy.agentId, issueId: busy.issueId });
      // A task operation of the busy run is under way, as executeEnvironmentTask opens it.
      const close = openPluginStartupWindow(pluginId, taskId, busy.runId);
      const reporting = await seedRun("sandbox", token, { reportTaskId: taskId }, where === "the same company" ? busy.companyId : undefined);
      beginRunStartupStages({ id: reporting.runId, companyId: reporting.companyId, agentId: reporting.agentId, issueId: reporting.issueId });
      const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
      const acquire = createRunPreparationTiming(reporting.runId)("workspace_environment_acquire", () => runtime.acquireRunLease(acquireInput(reporting)));
      try {
        await scenario.entered.promise;
        expect(getRunStartupStage(busy.runId)?.stage).toBe("getting_ready");
        scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
        await acquire;
        expect(live.all.map(entry => entry.stage)).not.toContain("waiting_for_sandbox");
        // The task's own operation still shows its stage; one of another task or company does not.
        const report = (call: { companyId: string; taskId?: string }) => reportPluginStartupStage(pluginId, taskId, "starting_environment", call);
        expect(report({ companyId: busy.companyId, taskId: "another task" })).toBe(false);
        expect(report({ companyId: randomUUID(), taskId })).toBe(false);
        expect(report({ companyId: randomUUID() })).toBe(false);
        expect(getRunStartupStage(busy.runId)?.stage).toBe("getting_ready");
        expect(report({ companyId: busy.companyId, taskId })).toBe(true);
        expect(getRunStartupStage(busy.runId)?.stage).toBe("starting_environment");
      } finally {
        scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
        await acquire.catch(() => undefined);
        close();
        live.stop();
      }
    }, 60_000);

  it("leaves the run stage unchanged when the plugin reports nothing", async () => {
    const token = randomUUID();
    const scenario = scenarioFor(token);
    const seeded = await seedRun("sandbox", token);
    const live = trackStages(seeded.companyId);
    beginRunStartupStages({ id: seeded.runId, companyId: seeded.companyId, agentId: seeded.agentId, issueId: seeded.issueId });
    const prepare = createRunPreparationTiming(seeded.runId);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const acquire = prepare("workspace_environment_acquire", () => runtime.acquireRunLease(acquireInput(seeded)));
    try {
      await scenario.entered.promise;
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
      expect(live.forRun(seeded.runId)).toEqual(["getting_ready", "starting_environment"]);
      scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
      await acquire;
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
      expect(live.forRun(seeded.runId)).toEqual(["getting_ready", "starting_environment"]);
    } finally {
      scenario.reply.resolve({ ok: true, providerLeaseId: `lease-${token}` });
      await acquire.catch(() => undefined);
      live.stop();
    }
  }, 60_000);

  it("leaves no plugin stage behind when the acquire fails", async () => {
    const token = randomUUID();
    const scenario = scenarioFor(token);
    const seeded = await seedRun("sandbox", token, { reportAs: "operation" });
    const live = trackStages(seeded.companyId);
    beginRunStartupStages({ id: seeded.runId, companyId: seeded.companyId, agentId: seeded.agentId, issueId: seeded.issueId });
    const prepare = createRunPreparationTiming(seeded.runId);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const acquire = prepare("workspace_environment_acquire", () => runtime.acquireRunLease(acquireInput(seeded)));
    const failure = acquire.then(() => null, (error: unknown) => error);
    try {
      await scenario.entered.promise;
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("waiting_for_sandbox");
      scenario.reply.resolve({ ok: false, error: "provider could not provide a clean sandbox" });
      const error = await failure;
      expect(error).toBeInstanceOf(Error);
      expect((error as Error).message).toContain("provider could not provide a clean sandbox");
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
      expect(live.forRun(seeded.runId).at(-1)).toBe("starting_environment");
    } finally {
      scenario.reply.resolve({ ok: false, error: "test ended" });
      await failure;
      live.stop();
    }
  }, 60_000);

  async function seedStoppedTaskLease(token: string, extra: Record<string, unknown> = {}) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Task acquire stage tenant ${companyId.slice(0, 8)}`,
      issuePrefix: `AT${companyId.slice(0, 8).replace(/-/g, "").toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Task acquire stage runner ${agentId.slice(0, 8)}`,
      role: "engineer",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      identifier: `AT-${issueId.slice(0, 8)}`,
      title: "Replace a stopped task and wait for a clean sandbox",
      status: "in_progress",
      priority: "medium",
      workMode: "standard",
      assigneeAgentId: agentId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      issueId,
      nativeIssueId: issueId,
      invocationSource: "assignment",
      runtimeMode: "native",
      status: "running",
    });
    await db.insert(environments).values({
      id: environmentId,
      name: `Task acquire stage env ${environmentId.slice(0, 8)}`,
      driver: "plugin",
      status: "active",
      config: { pluginKey, driverKey: taskDriverKey, driverConfig: { controlUrl, token, ...extra } },
    });
    await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      environmentId,
      heartbeatRunId: runId,
      issueId,
      provider: `plugin:${pluginKey}:${taskDriverKey}`,
      providerLeaseId: "stopped-task",
      status: "active",
      leasePolicy: "reuse_by_environment",
      metadata: {
        driver: "plugin",
        pluginId,
        pluginKey,
        driverKey: taskDriverKey,
        runnerTaskLease: true,
        runnerTaskReused: true,
        runnerTaskExecutionStopped: true,
        runnerTaskDispatched: false,
        runnerTaskCompletedTaskId: "stopped-task",
        agentId,
      },
    });
    return { companyId, agentId, issueId, runId, environmentId, leaseId };
  }

  it("shows the acquire stage during an environment-task replacement and clears it when the replacement settles", async () => {
    const token = randomUUID();
    const scenario = scenarioFor(token);
    const seeded = await seedStoppedTaskLease(token, { reportAs: "operation" });
    const live = trackStages(seeded.companyId);
    beginRunStartupStages({ id: seeded.runId, companyId: seeded.companyId, agentId: seeded.agentId, issueId: seeded.issueId });
    noteRunStartupStep(seeded.runId, "heartbeat.prepare.workspace_environment_acquire");
    const context = new NativeExecutionContext({
      binding: { companyId: seeded.companyId, agentId: seeded.agentId, runId: seeded.runId },
    } as never, 10_000);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const task = runtime.task({
      companyId: seeded.companyId,
      leaseId: seeded.leaseId,
      operation: { kind: "describe" },
      executionContext: context,
    });
    try {
      await scenario.entered.promise;
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("waiting_for_sandbox");
      expect(live.forRun(seeded.runId), `live stages=${live.forRun(seeded.runId).join(",")}`)
        .toContain("waiting_for_sandbox");
      scenario.reply.resolve({ ok: true, providerLeaseId: "replacement-task" });
      await expect(task).resolves.toMatchObject({ kind: "description", taskId: "replacement-task" });
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
      expect(live.forRun(seeded.runId).at(-1)).toBe("starting_environment");
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
      expect(lease.providerLeaseId).toBe("replacement-task");
    } finally {
      scenario.reply.resolve({ ok: true, providerLeaseId: "replacement-task" });
      await task.catch(() => undefined);
      context.finish();
      live.stop();
    }
  }, 60_000);

  it("leaves no plugin stage behind when an environment-task replacement acquire times out", async () => {
    const token = randomUUID();
    const scenario = scenarioFor(token);
    const seeded = await seedStoppedTaskLease(token, { reportAs: "operation" });
    const live = trackStages(seeded.companyId);
    beginRunStartupStages({ id: seeded.runId, companyId: seeded.companyId, agentId: seeded.agentId, issueId: seeded.issueId });
    noteRunStartupStep(seeded.runId, "heartbeat.prepare.workspace_environment_acquire");
    // The context deadline is the only timeout; no provider reply resolves this acquire.
    const context = new NativeExecutionContext({
      binding: { companyId: seeded.companyId, agentId: seeded.agentId, runId: seeded.runId },
    } as never, 1_500);
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const task = runtime.task({
      companyId: seeded.companyId,
      leaseId: seeded.leaseId,
      operation: { kind: "describe" },
      executionContext: context,
    });
    const failure = task.then(() => null, (error: unknown) => error);
    try {
      await scenario.entered.promise;
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("waiting_for_sandbox");
      const error = await failure;
      expect(error).toBeInstanceOf(Error);
      expect(context.signal.aborted).toBe(true);
      expect((context.signal.reason as Error).message).toContain("native_execution_startup_expired");
      expect((error as Error).message).toContain("Plugin-provided Runner execution operation unavailable");
      expect(getRunStartupStage(seeded.runId)?.stage).toBe("starting_environment");
      expect(live.forRun(seeded.runId).at(-1)).toBe("starting_environment");
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, seeded.leaseId));
      expect(lease.providerLeaseId).toBe("stopped-task");
    } finally {
      scenario.reply.resolve({ ok: true, providerLeaseId: "replacement-task" });
      scenario.lateAllowed.resolve(false);
      await scenario.seen.promise;
      await failure;
      // Let the worker's late result pass through the host observer before rows are removed.
      const deadline = Date.now() + 3_000;
      while (Date.now() < deadline) {
        const [operation] = await db.select().from(sandboxCreationOperations)
          .where(eq(sandboxCreationOperations.runId, seeded.runId));
        if (operation?.state === "cleanup_pending") break;
        await new Promise<void>((resolveWait) => setTimeout(resolveWait, 20));
      }
      context.finish();
      live.stop();
    }
  }, 60_000);
});

import { PassThrough } from "node:stream";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { createRequest, isJsonRpcErrorResponse, parseMessage, serializeMessage, type JsonRpcResponse } from "../../../packages/plugins/sdk/src/protocol.js";
import { definePlugin } from "../../../packages/plugins/sdk/src/define-plugin.js";
import { startWorkerRpcHost } from "../../../packages/plugins/sdk/src/worker-rpc-host.js";
import { errorHandler } from "../middleware/error-handler.js";
import { environmentRoutes } from "../routes/environments.js";

// A person starts an interactive setup while the sandbox provider holds its
// starts until a named time. The refusal travels as the real worker builds it,
// through the setup route and the server's error handler.

const captureExceptionMock = vi.hoisted(() => vi.fn());
vi.mock("../sentry.js", () => ({ captureException: captureExceptionMock }));
vi.mock("../telemetry.js", () => ({ getTelemetryClient: () => null }));

const mockCustomImages = vi.hoisted(() => ({ startSetupSession: vi.fn() }));
const mockEnvironments = vi.hoisted(() => ({ getById: vi.fn() }));
const mockLogActivity = vi.hoisted(() => vi.fn());

vi.mock("../services/index.js", () => ({
  issueService: () => ({}),
  projectService: () => ({}),
  instanceSettingsService: () => ({ listCompanyIds: vi.fn(async () => ["company-1"]) }),
  environmentService: () => mockEnvironments,
  environmentCustomImageService: () => mockCustomImages,
  logActivity: mockLogActivity,
}));
vi.mock("../services/environments.js", () => ({ environmentService: () => mockEnvironments }));
vi.mock("../services/execution-workspaces.js", () => ({ executionWorkspaceService: () => ({}) }));
vi.mock("../services/secrets.js", () => ({ secretService: () => ({}) }));
vi.mock("../services/environment-probe.js", () => ({ probeEnvironment: vi.fn() }));
vi.mock("../services/plugin-environment-driver.js", () => ({
  REUSABLE_LEASE_WORKER_METHODS: ["environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease"],
  listReadyPluginEnvironmentDrivers: vi.fn(async () => []),
  resolvePluginSandboxProviderDriverByKey: vi.fn(async () => null),
  resolvePluginSandboxProviderConfigSchema: vi.fn(async () => null),
  validatePluginEnvironmentDriverConfig: vi.fn(async ({ config }) => config),
  validatePluginSandboxProviderConfig: vi.fn(async ({ config }) => ({ normalizedConfig: config })),
}));

const manifest = {
  id: "test.setup-provider", apiVersion: 1, version: "1.0.0", displayName: "Setup provider", description: "Test",
  author: "Paperclip", categories: ["automation"], capabilities: ["environment.drivers.register"],
  entrypoints: { worker: "dist/worker.js" },
};

/** The JSON-RPC error the host receives when the plugin's setup throws `refusal`, as the worker manager raises it. */
async function workerRefusal(refusal: Error): Promise<JsonRpcCallError> {
  const plugin = definePlugin({ async setup() {}, async onEnvironmentStartInteractiveSetup() { throw refusal; } });
  const stdin = new PassThrough(), stdout = new PassThrough();
  const host = startWorkerRpcHost({ plugin, stdin, stdout });
  const responses: JsonRpcResponse[] = [];
  stdout.on("data", chunk => {
    for (const line of String(chunk).split("\n").filter(Boolean)) responses.push(parseMessage(line) as JsonRpcResponse);
  });
  const answered = async (count: number) => {
    for (const end = Date.now() + 2_000; responses.length < count && Date.now() < end;) await new Promise(r => setTimeout(r, 5));
    expect(responses.length).toBeGreaterThanOrEqual(count);
  };
  try {
    stdin.write(serializeMessage(createRequest("initialize", { manifest, config: {},
      instanceInfo: { instanceId: "instance-1", hostVersion: "1.0.0" }, apiVersion: 1 }, 1)));
    await answered(1);
    stdin.write(serializeMessage(createRequest("environmentStartInteractiveSetup", { driverKey: "fake-plugin", companyId: "company-1",
      environmentId: "env-1", sessionId: "session-1", config: {} }, 2)));
    await answered(2);
    const response = responses[1];
    if (!isJsonRpcErrorResponse(response)) throw new Error("setup was not refused");
    return new JsonRpcCallError(response.error);
  } finally { host.stop(); }
}

function app() {
  const server = express();
  server.use(express.json());
  server.use((req, _res, next) => {
    req.actor = { type: "board", userId: "user-1", source: "session", companyIds: ["company-1"], isInstanceAdmin: true };
    next();
  });
  server.use("/api", environmentRoutes({} as never));
  server.use(errorHandler);
  return server;
}

const startSetup = () => request(app()).post("/api/environments/env-1/custom-image-setup-sessions?companyId=company-1").send({});

/** A start the provider held back without sending: a time, no status and no errno. */
const heldStart = (until: string, fields: Record<string, unknown> = {}) => Object.assign(
  new Error(`start rate limited, not sent: starts are held until ${until} [start_held]`),
  { code: "start_held", unavailableUntil: until }, fields);

describe("interactive setup while the provider holds its starts", () => {
  const now = Date.parse("2026-12-14T17:00:00.000Z");
  beforeEach(() => {
    vi.useFakeTimers({ toFake: ["Date"], now });
    captureExceptionMock.mockReset();
    mockLogActivity.mockReset();
    mockEnvironments.getById.mockResolvedValue({ id: "env-1", companyId: "company-1", name: "Sandbox", driver: "sandbox",
      status: "active", config: { provider: "fake-plugin" }, envVars: {}, metadata: null });
  });
  afterEach(() => vi.useRealTimers());

  it("answers 503 with Retry-After at the named time, and no crash report", async () => {
    const until = new Date(now + 21_000).toISOString();
    mockCustomImages.startSetupSession.mockRejectedValue(await workerRefusal(heldStart(until)));

    const res = await startSetup();

    expect(mockCustomImages.startSetupSession).toHaveBeenCalledTimes(1);
    expect(res.status).toBe(503);
    expect(res.headers["retry-after"]).toBe("21");
    expect(res.body).toEqual({ code: "environment_provider_unavailable",
      error: `The sandbox provider is not starting sandboxes until ${until}. Try again then.` });
    expect(JSON.stringify(res.body)).not.toContain("start_held");
    expect(captureExceptionMock).not.toHaveBeenCalled();
  });

  it("answers a held start that also carries a retryable status the same way, its time setting Retry-After", async () => {
    const until = new Date(now + 21_000).toISOString();
    mockCustomImages.startSetupSession.mockRejectedValue(await workerRefusal(heldStart(until, { status: 503 })));

    const res = await startSetup();

    expect(res.status).toBe(503);
    expect(res.headers["retry-after"]).toBe("21");
    expect(res.body).toEqual({ code: "environment_provider_unavailable",
      error: "The sandbox provider was temporarily unavailable (HTTP 503). Try again in a few minutes." });
    expect(captureExceptionMock).not.toHaveBeenCalled();
  });

  it.each([
    ["a time that has passed", () => heldStart(new Date(now - 1_000).toISOString())],
    ["a definite refusal with a time", () => heldStart(new Date(now + 21_000).toISOString(), { status: 403 })],
    ["no time, status or errno", () => new Error("setup failed")],
  ])("still reports %s as a server fault", async (_label, refusal) => {
    mockCustomImages.startSetupSession.mockRejectedValue(await workerRefusal(refusal()));

    const res = await startSetup();

    expect(res.status).toBe(500);
    expect(res.headers["retry-after"]).toBeUndefined();
    expect(captureExceptionMock).toHaveBeenCalledTimes(1);
  });
});

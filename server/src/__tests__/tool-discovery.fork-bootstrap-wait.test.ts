import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { connectionGrants, createDb, startEmbeddedPostgresTestDatabase, getEmbeddedPostgresTestSupport } from "@paperclipai/db";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { mcpGatewayProtocolRoutes } from "../routes/tool-gateway.js";
import { createToolDiscoveryScheduler, toolDiscoveryScheduler } from "../services/tool-discovery-scheduler.js";
import { createAssignedMcpTools } from "../services/native-runtime/assigned-mcp-tools.js";
import { createListingFixture } from "./helpers/tool-gateway-listing-fixture.js";

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => { resolve = done; });
  return { promise, resolve };
}

describe("tool discovery wait admission (fork)", () => {
  it("admits 200 waiting listings in FIFO order with at most `concurrency` active", async () => {
    const scheduler = createToolDiscoveryScheduler(2, 32);
    const gate = deferred();
    const started: number[] = [];
    let active = 0;
    let peak = 0;
    const listings = Array.from({ length: 200 }, (_, index) => scheduler.run(async () => {
      started.push(index);
      active += 1;
      peak = Math.max(peak, active);
      await gate.promise;
      await new Promise((resolve) => setImmediate(resolve));
      active -= 1;
      return index;
    }, undefined, { wait: true }));
    // Past the cap a default (HTTP) listing is still refused.
    await expect(scheduler.run(async () => -1)).rejects.toMatchObject({ name: "ToolDiscoveryBusyError" });
    gate.resolve();
    const results = await Promise.allSettled(listings);
    expect(results.every((result) => result.status === "fulfilled")).toBe(true);
    expect(results.map((result) => (result as PromiseFulfilledResult<number>).value)).toEqual([...Array(200).keys()]);
    expect(started).toEqual([...Array(200).keys()]);
    expect(peak).toBe(2);
    await expect(scheduler.run(async () => "free")).resolves.toBe("free");
  });

  it("removes an aborted waiter from the queue without running it", async () => {
    const scheduler = createToolDiscoveryScheduler(1, 0);
    const gate = deferred();
    const started: string[] = [];
    const first = scheduler.run(async () => { started.push("first"); await gate.promise; }, undefined, { wait: true });
    const controller = new AbortController();
    const cancelled = scheduler.run(async () => { started.push("cancelled"); }, controller.signal, { wait: true });
    const last = scheduler.run(async () => { started.push("last"); }, undefined, { wait: true });
    controller.abort(new Error("native_session_cancelled"));
    await expect(cancelled).rejects.toThrow("native_session_cancelled");
    gate.resolve();
    await Promise.all([first, last]);
    expect(started).toEqual(["first", "last"]);
  });

  it("applies configured limits and rejects invalid ones", async () => {
    const scheduler = createToolDiscoveryScheduler();
    expect(() => scheduler.configure({ concurrency: 0, queueLimit: 32 })).toThrow("Invalid tool discovery scheduler limits");
    expect(() => scheduler.configure({ concurrency: 2, queueLimit: -1 })).toThrow("Invalid tool discovery scheduler limits");
    scheduler.configure({ concurrency: 1, queueLimit: 0 });
    const gate = deferred();
    const first = scheduler.run(() => gate.promise);
    await expect(scheduler.run(async () => {})).rejects.toMatchObject({ name: "ToolDiscoveryBusyError" });
    gate.resolve();
    await first;
  });

  it("keeps the current limits when the configuration leaves them unset", async () => {
    const scheduler = createToolDiscoveryScheduler(1, 0);
    // A partial configuration, as startup tests build it, must not fail server startup.
    expect(() => scheduler.configure({})).not.toThrow();
    expect(() => scheduler.configure({ concurrency: undefined, queueLimit: undefined })).not.toThrow();
    // The unset values kept 1 and 0: a second listing past the single slot is refused.
    const gate = deferred();
    const first = scheduler.run(() => gate.promise);
    await expect(scheduler.run(async () => {})).rejects.toMatchObject({ name: "ToolDiscoveryBusyError" });
    gate.resolve();
    await first;
    // The slot is freed after the listing settles; let that finish first.
    await new Promise((resolve) => setImmediate(resolve));
    // One value set, the other kept: the queue limit stays 0 while the concurrency becomes 2.
    scheduler.configure({ concurrency: 2 });
    const gateA = deferred();
    const gateB = deferred();
    const a = scheduler.run(() => gateA.promise);
    const b = scheduler.run(() => gateB.promise);
    await expect(scheduler.run(async () => {})).rejects.toMatchObject({ name: "ToolDiscoveryBusyError" });
    gateA.resolve();
    gateB.resolve();
    await Promise.all([a, b]);
    // A value that is set is still validated.
    expect(() => scheduler.configure({ queueLimit: -1 })).toThrow("Invalid tool discovery scheduler limits");
  });

  it("reads and validates the limit settings in the server config", async () => {
    const { loadConfig } = await import("../config.js");
    try {
      vi.stubEnv("PAPERCLIP_TOOL_DISCOVERY_CONCURRENCY", "");
      vi.stubEnv("PAPERCLIP_TOOL_DISCOVERY_QUEUE_LIMIT", "");
      expect(loadConfig(null)).toMatchObject({ toolDiscoveryConcurrency: 2, toolDiscoveryQueueLimit: 32 });
      vi.stubEnv("PAPERCLIP_TOOL_DISCOVERY_CONCURRENCY", " 4 ");
      vi.stubEnv("PAPERCLIP_TOOL_DISCOVERY_QUEUE_LIMIT", "0");
      expect(loadConfig(null)).toMatchObject({ toolDiscoveryConcurrency: 4, toolDiscoveryQueueLimit: 0 });
      for (const value of ["0", "-1", "1.5", "abc", "1e3", "99999999999999999999"]) {
        vi.stubEnv("PAPERCLIP_TOOL_DISCOVERY_CONCURRENCY", value);
        expect(() => loadConfig(null)).toThrow("PAPERCLIP_TOOL_DISCOVERY_CONCURRENCY");
      }
      vi.stubEnv("PAPERCLIP_TOOL_DISCOVERY_CONCURRENCY", "2");
      vi.stubEnv("PAPERCLIP_TOOL_DISCOVERY_QUEUE_LIMIT", "-1");
      expect(() => loadConfig(null)).toThrow("PAPERCLIP_TOOL_DISCOVERY_QUEUE_LIMIT");
    } finally {
      vi.unstubAllEnvs();
    }
  });
});

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("native bootstrap discovery under a saturated queue (fork)", () => {
  let db!: ReturnType<typeof createDb>;
  let temp!: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-discovery-bootstrap-wait-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await temp?.cleanup(); });

  it("waits for in-process bootstraps while HTTP listings past the cap still get 503", async () => {
    const fixture = await createListingFixture(db, 6);
    await db.insert(connectionGrants).values({ companyId: fixture.company.id, connectionId: fixture.connection.id,
      kind: "organization", status: "active", isDefault: true });
    // In production each run lists with its own token; this fixture shares one,
    // so lift the protocol rate limits that are not under test.
    const gateway = createToolGatewayService(db, { mcpGatewayProtocolLimits: {
      tokenRequests: { max: 10_000 }, gatewayRequests: { max: 10_000 },
    } });
    const app = express().use(express.json()).use(mcpGatewayProtocolRoutes(gateway));
    const list = () => request(app).post(`/mcp/gateways/${fixture.namedGateway.gatewayPublicId}`)
      .set("Authorization", `Bearer ${fixture.token.token}`)
      .send({ jsonrpc: "2.0", id: 1, method: "tools/list" });
    expect((await list().expect(200)).body.result.tools.length).toBeGreaterThan(0);
    const bootstrap = (signal?: AbortSignal) => createAssignedMcpTools({
      gateway, gatewayPublicId: fixture.namedGateway.gatewayPublicId, bearerToken: fixture.token.token,
      companyId: fixture.company.id, discoveryAdmission: { wait: true }, ...(signal ? { signal } : {}),
    });
    const expected = (await bootstrap()).definitions().length;
    expect(expected).toBeGreaterThan(0);

    const barrier = deferred();
    // Fill the default process scheduler: 2 active and 32 queued.
    const blockers = Array.from({ length: 34 }, () => toolDiscoveryScheduler.run(() => barrier.promise));
    let bootstraps: Array<Promise<Awaited<ReturnType<typeof createAssignedMcpTools>>>> = [];
    try {
      const busy = await list();
      expect(busy.status).toBe(503);
      expect(busy.body.error.data.reasonCode).toBe("tool_discovery_busy");
      // Without wait admission an in-process listing is refused as before.
      await expect(createAssignedMcpTools({
        gateway, gatewayPublicId: fixture.namedGateway.gatewayPublicId, bearerToken: fixture.token.token,
      })).rejects.toMatchObject({ status: 503, reasonCode: "tool_discovery_busy" });

      bootstraps = Array.from({ length: 200 }, () => bootstrap());
      const controller = new AbortController();
      const cancelled = bootstrap(controller.signal);
      // Let every bootstrap authenticate and join the queue before cancelling.
      await new Promise((resolve) => setTimeout(resolve, 2_000));
      controller.abort(new Error("native_session_cancelled"));
      await expect(cancelled).rejects.toThrow("native_session_cancelled");
      expect((await list()).status).toBe(503);
    } finally {
      barrier.resolve();
      await Promise.all(blockers);
    }
    const settled = await Promise.allSettled(bootstraps);
    const rejected = settled.filter((result) => result.status === "rejected");
    expect(rejected.map((result) => String((result as PromiseRejectedResult).reason))).toEqual([]);
    for (const result of settled) {
      expect((result as PromiseFulfilledResult<Awaited<ReturnType<typeof createAssignedMcpTools>>>).value.definitions().length)
        .toBe(expected);
    }
    await list().expect(200);
  }, 180_000);
});

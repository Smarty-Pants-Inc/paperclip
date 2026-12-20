// test-budget:allow-standalone-db: fork-only reproduction of a stopped run's lease release waiting on a pending warm session close; the upstream suite is an existing file that fork cases do not extend

import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  activityLog,
  agents,
  companies,
  costEvents,
  createDb,
  environmentLeases,
  environments,
  heartbeatRuns,
  issues,
  plugins,
  workspaceOperations,
} from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { environmentService } from "../services/environments.ts";
import { environmentRuntimeService } from "../services/environment-runtime.ts";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.ts";

type WarmCloseResult = { closed: number; busy: number; failed: number; failures: unknown[] };

const warmSession = vi.hoisted(() => ({
  heldOnSandbox: vi.fn(() => true),
  close: vi.fn(),
}));

vi.mock("../services/native-runtime/native-session-executor.js", async (importOriginal) => {
  const original = await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>();
  return {
    ...original,
    warmNativeSessionHeldOnSandbox: warmSession.heldOnSandbox,
    closeWarmNativeSessionsForEnvironment: warmSession.close,
  };
});

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres sandbox release warm-close tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

describeEmbeddedPostgres("sandbox lease release with a pending warm session close (fork)", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  let connectionString: string;

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("environment-release-stop-warm-close");
    stopDb = started.cleanup;
    connectionString = started.connectionString;
  });

  beforeEach(async () => {
    warmSession.heldOnSandbox.mockReset().mockReturnValue(true);
    warmSession.close.mockReset();
    db = createDb(connectionString);
  });

  afterEach(async () => {
    await db.delete(workspaceOperations);
    await db.delete(activityLog);
    await db.delete(environmentLeases);
    await db.delete(issues);
    await db.delete(costEvents);
    await db.delete(heartbeatRuns);
    await db.delete(agents);
    await db.delete(environments);
    await db.delete(plugins);
    await db.delete(companies);
    await db.$client.end({ timeout: 1 });
  });

  afterAll(async () => {
    await stopDb?.();
  });

  async function seedWarmSandboxLease() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const environmentId = randomUUID();
    const runId = randomUUID();
    const pluginId = randomUUID();
    const providerKey = `fixture-provider-${pluginId.slice(0, 8)}`;
    const pluginKey = `fixture.warm-close.${pluginId.slice(0, 8)}`;
    const providerLeaseId = `fixture-sandbox-${randomUUID()}`;
    const image = `fixture-image-${environmentId.slice(0, 8)}`;
    const providerConfig = { provider: providerKey, image, timeoutMs: 1234, reuseLease: true };
    const now = new Date();

    await db.insert(companies).values({
      id: companyId,
      name: `warm-close-fixture-${companyId.slice(0, 8)}`,
      status: "active",
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `fixture-runner-${agentId.slice(0, 8)}`,
      role: "engineer",
      status: "active",
      adapterType: "paperclip_runner",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(environments).values({
      id: environmentId,
      name: `sandbox-${environmentId.slice(0, 8)}`,
      driver: "sandbox",
      status: "active",
      config: providerConfig,
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      invocationSource: "manual",
      status: "running",
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(plugins).values({
      id: pluginId,
      pluginKey,
      packageName: `@fixture/${pluginKey}`,
      version: "1.0.0",
      apiVersion: 1,
      categories: ["automation"],
      manifestJson: {
        id: pluginKey,
        apiVersion: 1,
        version: "1.0.0",
        displayName: "Warm Close Fixture Provider",
        description: "Fixture provider for warm close lease release",
        author: "Fixture",
        categories: ["automation"],
        capabilities: ["environment.drivers.register"],
        entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [
          {
            driverKey: providerKey,
            kind: "sandbox_provider",
            displayName: "Fixture Provider",
            supportsReusableLeases: true,
            configSchema: {
              type: "object",
              properties: {
                image: { type: "string" },
                timeoutMs: { type: "number" },
                reuseLease: { type: "boolean" },
              },
            },
          },
        ],
      },
      status: "ready",
      installOrder: 1,
      updatedAt: now,
    } as any);

    const lease = await environmentService(db).acquireLease({
      companyId,
      environmentId,
      heartbeatRunId: runId,
      leasePolicy: "ephemeral",
      provider: providerKey,
      providerLeaseId,
      metadata: {
        agentId,
        driver: "sandbox",
        pluginId,
        pluginKey,
        sandboxProviderPlugin: true,
        provider: providerKey,
        image,
        timeoutMs: providerConfig.timeoutMs,
        reuseLease: true,
        adapterType: "paperclip_runner",
        remoteCwd: "/workspace",
      },
    });
    const providerCall = vi.fn(async (_pluginId: string, method: string, input: any) => {
      if (method === "environmentStopLease") {
        return { providerLeaseId: input.providerLeaseId, state: "stopped" };
      }
      throw new Error(`Unexpected provider method: ${method}`);
    });
    const runtime = environmentRuntimeService(db, {
      pluginWorkerManager: {
        isRunning: (id: string) => id === pluginId,
        call: providerCall,
        getWorker: () => ({
          supportedMethods: ["environmentStopLease", "environmentReleaseLease", "environmentDestroyLease"],
        }),
      } as unknown as PluginWorkerManager,
    });

    return { companyId, runId, lease, runtime, providerCall };
  }

  function deferredWarmClose() {
    const close = Promise.withResolvers<WarmCloseResult>();
    const started = Promise.withResolvers<void>();
    warmSession.close.mockImplementationOnce(() => {
      started.resolve();
      return close.promise;
    });
    return { close, started };
  }

  it("releases a stopped run's sandbox lease within 2,000 ms while its warm session close is still pending", async () => {
    const seeded = await seedWarmSandboxLease();
    await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, seeded.runId));
    const pending = deferredWarmClose();
    const releasing = seeded.runtime.releaseRunLeases(
      seeded.runId,
      "expired",
      undefined,
      "stop_and_retain",
    );
    let outcome: "settled" | "still-waiting" = "still-waiting";
    let waitTimer: ReturnType<typeof setTimeout> | undefined;
    try {
      await pending.started.promise;
      const waitDeadline = new Promise<"still-waiting">((resolve) => {
        waitTimer = setTimeout(() => resolve("still-waiting"), 2_000); // test-budget:allow-sleep: the Stop case proves the release settles inside this 2,000 ms bound while the warm close stays pending
      });
      outcome = await Promise.race([
        releasing.then(() => "settled" as const),
        waitDeadline,
      ]);
      expect(
        outcome,
        "releaseRunLeases must settle within 2000 ms for a stopped run while the warm session close is still pending",
      ).toBe("settled");
      expect(warmSession.close).toHaveBeenCalledTimes(1);
    } finally {
      if (waitTimer) clearTimeout(waitTimer);
      pending.close.resolve({ closed: 1, busy: 0, failed: 0, failures: [] });
      await releasing;
    }
  }, 30_000);

  it("waits for the warm session close before releasing a running run's sandbox lease", async () => {
    const seeded = await seedWarmSandboxLease();
    const pending = deferredWarmClose();
    const releasing = seeded.runtime.releaseRunLeases(
      seeded.runId,
      "expired",
      undefined,
      "stop_and_retain",
    );
    let settled = false;
    const tracked = releasing.then((records) => {
      settled = true;
      return records;
    });
    try {
      await pending.started.promise;
      await Promise.resolve();
      expect(settled).toBe(false);
      pending.close.resolve({ closed: 1, busy: 0, failed: 0, failures: [] });
      const records = await tracked;
      expect(settled).toBe(true);
      expect(records).toHaveLength(1);
      expect(records[0]?.lease.status).toBe("released");
      expect(warmSession.close).toHaveBeenCalledTimes(1);
    } finally {
      pending.close.resolve({ closed: 1, busy: 0, failed: 0, failures: [] });
      await tracked;
    }
  }, 30_000);
});

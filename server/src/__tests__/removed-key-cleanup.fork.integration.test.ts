// Fork: a sandbox whose provider key was removed from Paperclip, and the way out. Real database, routes, secrets, lease
// runtime and cleanup sweep. Only the provider is a stand-in: two accounts with their keys and sandboxes.
import { randomUUID } from "node:crypto";
import type { Server } from "node:http";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { activityLog, agents, companies, companyMemberships, companySecretBindings, createDb, environmentLeases, environments, heartbeatRuns, plugins } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { logger } from "../middleware/logger.js";
import { environmentRoutes } from "../routes/environments.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { secretService } from "../services/secrets.js";

const support = await getEmbeddedPostgresTestSupport();
const PROVIDER = "twoaccounts";

(support.supported ? describe : describe.skip)("a sandbox whose provider key was removed", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let server!: Server;
  let heartbeat!: ReturnType<typeof heartbeatService>;
  const admin = { type: "board", userId: "admin-1", source: "local_implicit" };
  let actor: Record<string, unknown> = admin;
  const companyId = randomUUID(), agentId = randomUUID(), pluginId = randomUUID();
  let environmentId = "", removedKey = "", runId = "";

  /** The provider: which account a key belongs to, and the sandboxes of each account. */
  const accounts: Record<string, string> = { "key-old": "ours", "key-new": "ours", "key-stranger": "theirs" };
  let boxes: Map<string, { account: string; state: "active" | "stopped" }>;
  let refusesStop = false, checksAccount = true;
  let asked: Array<{ method: string; key: string; box: string }>;
  const provider = {
    isRunning: (id: string) => id === pluginId,
    getWorker: (id: string) => id === pluginId
      ? { supportedMethods: ["environmentInspectLease", "environmentDestroyLease", "environmentReleaseLease", "environmentStopLease"] } : undefined,
    call: async (_plugin: string, method: string, params: { config: { apiKey: string }; providerLeaseId: string }) => {
      if (method === "environmentValidateConfig") return { ok: true, normalizedConfig: params.config };
      const box = params.providerLeaseId, account = accounts[params.config.apiKey];
      asked.push({ method, key: params.config.apiKey, box });
      if (!account) throw new Error("401: unknown key");
      const found = boxes.get(box)?.account === account ? boxes.get(box)! : null;
      if (method === "environmentInspectLease") {
        return { providerLeaseId: box, state: found?.state ?? "destroyed", ...(!found && checksAccount && account === "ours" ? { accountVerified: true } : {}) };
      }
      if (refusesStop) throw new Error("the stop was refused");
      if (found) found.state = "stopped";
      return { providerLeaseId: box, state: found ? "stopped" : "destroyed" };
    },
  } as unknown as PluginWorkerManager;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-removed-key-cleanup-");
    db = createDb(tempDb.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Made-up", issuePrefix: "RKC", requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "admin-1", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "paused", adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(plugins).values({ id: pluginId, pluginKey: "test.two-accounts", packageName: "@test/two-accounts", version: "1.0.0", apiVersion: 1,
      categories: [], status: "ready", installOrder: 1, manifestJson: { id: "test.two-accounts", apiVersion: 1, version: "1.0.0", displayName: "Two accounts",
        description: "", author: "test", categories: [], capabilities: ["environment.drivers.register"], entrypoints: { worker: "worker.js" },
        environmentDrivers: [{ driverKey: PROVIDER, kind: "sandbox_provider", displayName: "Two accounts", configSchema: { type: "object",
          properties: { image: { type: "string" }, apiKey: { type: "string", format: "secret-ref" } } } }] } as never });
    heartbeat = heartbeatService(db, { pluginWorkerManager: provider, environmentRuntime: environmentRuntimeService(db, { pluginWorkerManager: provider }) } as never);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
    app.use("/api", environmentRoutes(db, { pluginWorkerManager: provider,
      retryReplacedKeyCleanup: input => heartbeat.sweepPendingCleanupLeases({ replacedKeyRetry: input }) }));
    app.use(errorHandler);
    server = app.listen(0);
  }, 120_000);

  afterAll(async () => {
    server?.close();
    await db?.$client?.end?.({ timeout: 0 });
    await tempDb?.cleanup();
  });

  const savedKey = async (value: string) => (await secretService(db).create(companyId, { name: `${value}-${randomUUID()}`, provider: "local_encrypted", value })).id;
  const save = (apiKey: string) => request(server).patch(`/api/environments/${environmentId}?companyId=${companyId}`)
    .send({ config: { provider: PROVIDER, image: "second", apiKey } });
  const leases = () => db.select().from(environmentLeases).where(eq(environmentLeases.environmentId, environmentId));
  const config = async () => (await db.select().from(environments).where(eq(environments.id, environmentId)))[0]!.config as Record<string, unknown>;
  /** The server's own tries, each one due. */
  const sweeps = async (times: number) => {
    for (let n = 0; n < times; n++) {
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'pendingCleanupRetryAfterMs'` }).where(eq(environmentLeases.environmentId, environmentId));
      await heartbeat.sweepPendingCleanupLeases();
    }
  };
  const sandbox = async (leasePolicy: "ephemeral" | "reuse_by_environment", state?: "active" | "stopped") => {
    const box = `box-${randomUUID()}`;
    if (state) boxes.set(box, { account: "ours", state });
    await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, status: "pending_cleanup", cleanupStatus: "failed",
      failureReason: "release_cleanup_failed", leasePolicy, provider: PROVIDER, providerLeaseId: box, acquiredAt: new Date(Date.now() - 3_600_000), releasedAt: new Date(),
      metadata: { driver: "sandbox", provider: PROVIDER, sandboxProviderPlugin: true, pluginId, image: "first", apiKey: removedKey, reuseLease: leasePolicy === "reuse_by_environment" } });
    return box;
  };

  beforeEach(async () => {
    actor = admin; boxes = new Map(); asked = []; refusesStop = false; checksAccount = true;
    environmentId = randomUUID(); runId = randomUUID();
    removedKey = await savedKey("key-old");
    await db.insert(environments).values({ id: environmentId, name: `Sandbox ${environmentId}`, driver: "sandbox", status: "active", config: { provider: PROVIDER, image: "first", apiKey: removedKey } });
    await db.insert(companySecretBindings).values({ companyId, secretId: removedKey, targetType: "environment", targetId: environmentId, configPath: "apiKey" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "manual", status: "succeeded", startedAt: new Date(), finishedAt: new Date() });
  });

  it("is stopped with a new key of the same account, and the settings can be saved again", async () => {
    const one = await sandbox("ephemeral", "active"), two = await sandbox("reuse_by_environment", "active");
    await secretService(db).remove(removedKey);
    const warn = vi.spyOn(logger, "warn");
    await sweeps(6);
    expect((await leases()).map(lease => lease.status)).toEqual(["pending_cleanup", "pending_cleanup"]);
    expect(asked).toEqual([]);
    // Who reads the log sees that this one waits for a person, once for each sandbox.
    const alarms = warn.mock.calls.filter(call => String(call[1]).startsWith("environment lease needs operator attention"));
    expect(alarms.map(call => (call[0] as { providerKeyRemoved?: boolean }).providerKeyRemoved)).toEqual([true, true]);
    warn.mockRestore();
    const [runBefore] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));

    const withoutKey = await save(removedKey);
    expect(withoutKey.status).toBe(409);
    expect(withoutKey.body.details).toMatchObject({ code: "environment_pending_sandbox_cleanup", removedKeySandboxCount: 2 });

    const key = await savedKey("key-new");
    const saved = await save(key);
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);
    expect(await config()).toMatchObject({ image: "second", apiKey: key });
    expect([boxes.get(one)!.state, boxes.get(two)!.state]).toEqual(["stopped", "stopped"]);
    expect(new Set(asked.map(call => call.key))).toEqual(new Set(["key-new"]));
    for (const lease of await leases()) {
      expect(lease).toMatchObject({ status: "expired", cleanupStatus: "success", heartbeatRunId: runId });
      // What the lease recorded stays, next to the provider's own receipt.
      expect(lease.metadata).toMatchObject({ apiKey: removedKey, remoteExecutionTermination: { state: "stopped", providerLeaseId: lease.providerLeaseId } });
      const acts = await db.select().from(activityLog).where(eq(activityLog.entityId, lease.id));
      expect(acts.map(act => act.action)).toContain("environment_lease.cleanup_key_replaced");
    }
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toEqual(runBefore);
  }, 60_000);

  it("stays open with a key of another account, and nothing is stopped", async () => {
    const box = await sandbox("ephemeral", "active");
    await secretService(db).remove(removedKey);
    const answer = await save(await savedKey("key-stranger"));
    expect(answer.status).toBe(409);
    expect(answer.body.error).toContain("same provider account");
    expect(asked.map(call => call.method)).toEqual(["environmentInspectLease"]);
    expect(boxes.get(box)!.state).toBe("active");
    expect((await leases())[0]).toMatchObject({ status: "pending_cleanup" });
    expect((await config()).image).toBe("first");
  }, 60_000);

  it("closes for a sandbox that is gone only if the provider checked the account", async () => {
    await sandbox("ephemeral");
    await secretService(db).remove(removedKey);
    const key = await savedKey("key-new");
    checksAccount = false;
    expect((await save(key)).status).toBe(409);
    expect((await leases())[0]!.status).toBe("pending_cleanup");
    checksAccount = true;
    expect((await save(key)).status).toBe(200);
    expect((await leases())[0]).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
  }, 60_000);

  it("stays open while the provider refuses the stop, and the server's own tries end it later", async () => {
    const box = await sandbox("reuse_by_environment", "active");
    await secretService(db).remove(removedKey);
    const key = await savedKey("key-new");
    refusesStop = true;
    const answer = await save(key);
    expect(answer.status).toBe(409);
    expect(answer.body.error).toContain("The new key works");
    expect((await leases())[0]!.status).toBe("pending_cleanup");
    refusesStop = false;
    await sweeps(1);
    expect(boxes.get(box)!.state).toBe("stopped");
    expect((await leases())[0]!.status).toBe("expired");
    expect((await save(key)).status).toBe(200);
  }, 60_000);

  it("waits as before while the key is still saved", async () => {
    await sandbox("ephemeral", "active");
    const answer = await save(await savedKey("key-new"));
    expect(answer.status).toBe(409);
    expect(answer.body.details).toEqual({ code: "environment_pending_sandbox_cleanup" });
    expect(asked).toEqual([]);
  }, 60_000);

  it("is refused to a member and to an agent, and the provider isn't asked", async () => {
    const box = await sandbox("ephemeral", "active");
    await secretService(db).remove(removedKey);
    const key = await savedKey("key-new");
    for (const other of [
      { type: "board", userId: "member-1", source: "session", companyIds: [companyId], memberships: [{ companyId, status: "active", membershipRole: "member" }], isInstanceAdmin: false },
      { type: "agent", agentId, companyId, source: "agent_key" },
    ]) {
      actor = other;
      expect((await save(key)).status).toBe(403);
    }
    expect(asked).toEqual([]);
    expect(boxes.get(box)!.state).toBe("active");
  }, 60_000);
});

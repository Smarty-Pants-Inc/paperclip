import { randomBytes, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  agents, authUsers, companySecrets, environmentLeases, environments, heartbeatRuns,
  issues, plugins, projects,
} from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { resolveEnvironmentDriverConfigForRuntime } from "../services/environment-config.js";
import { heartbeatService } from "../services/heartbeat.js";
import { secretService } from "../services/secrets.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describe("a saved environment secret is unreadable at run start", () => {
  const ctx = useEmbeddedPostgres("environment-secret-refusal");
  afterEach(() => { vi.unstubAllEnvs(); });

  it.each(["disabled", "missing version", "unbound", "SSH"] as const)("refuses before lease acquisition: %s", async scenario => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const db = ctx.db;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "History refusal");
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    const environmentId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID();
    const environmentName = `History environment ${environmentId.slice(0, 8)}`;
    const secretName = "History store key";
    const secretValue = randomUUID();
    const secret = await secretService(db).create(companyId, {
      name: secretName, provider: "local_encrypted", value: secretValue,
    }, { userId });
    const configPath = scenario === "SSH" ? "privateKeySecretRef" : "piHistoryConfig.secret";
    if (scenario !== "unbound") await secretService(db).createBinding({
      companyId, secretId: secret.id, targetType: "environment", targetId: environmentId, configPath,
    });
    await db.update(companySecrets).set(scenario === "missing version" ? { latestVersion: 2 } : { status: "disabled" })
      .where(eq(companySecrets.id, secret.id));

    // Use a registered schema and the real configuration reader. Resolution
    // must fail before the unavailable provider worker could acquire a lease.
    const pluginId = randomUUID(), provider = `history-${pluginId.slice(0, 8)}`;
    const pluginKey = `example.history-provider.${pluginId}`;
    if (scenario !== "SSH") await db.insert(plugins).values({
      id: pluginId, pluginKey, packageName: "@example/history-provider", version: "1.0.0", apiVersion: 1,
      categories: ["automation"], status: "ready", installOrder: 2,
      manifestJson: {
        id: pluginKey, apiVersion: 1, version: "1.0.0", displayName: "History sandbox provider",
        description: "Sandbox with a history store", author: "Paperclip", categories: ["automation"],
        capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "History sandbox provider",
          configSchema: { type: "object", properties: { image: { type: "string" }, piHistoryConfig: {
            anyOf: [{ type: "null" }, { type: "object", properties: { secret: { type: "string", format: "secret-ref" } } }],
          } } } }],
      },
    });
    const ref = { type: "secret_ref", secretId: secret.id, version: "latest" };
    const environment = scenario === "SSH"
      ? { id: environmentId, driver: "ssh" as const, config: {
          host: "ssh.example.invalid", username: "fixture", remoteWorkspacePath: "/workspace", privateKeySecretRef: ref,
        } }
      : { id: environmentId, driver: "sandbox" as const, config: { provider, image: "history:test", piHistoryConfig: { secret: ref } } };
    await db.insert(environments).values({ ...environment, name: environmentName, status: "active" });
    await db.insert(projects).values({ id: projectId, companyId, name: "History project", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", role: "engineer", status: "idle",
      adapterType: "codex_local", defaultEnvironmentId: environmentId });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Check the history store", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });

    const app = routeApp(db, actor, agentRoutes);
    const wake = await request(app).post(`/api/agents/${agentId}/wakeup`)
      .send({ source: "on_demand", triggerDetail: "manual", payload: { issueId } }).expect(202);
    const runId = wake.body.id as string;
    await vi.waitFor(async () => {
      const [row] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(row?.status).toBe("failed");
    }, { timeout: 20_000 });
    await heartbeatService(db).drainActiveRunExecutions();
    const { body } = await request(app).get(`/api/heartbeat-runs/${runId}`).expect(200);
    const [lease] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
      .where(eq(environmentLeases.heartbeatRunId, runId));
    expect(lease).toBeUndefined();
    const serialized = JSON.stringify(body);
    expect(serialized.includes(secretValue)).toBe(false);
    expect(serialized.includes(secret.id)).toBe(false);
    if (scenario === "unbound") {
      expect(serialized.includes(secretName)).toBe(false);
      return;
    }
    // A settings inspection is not a failed heartbeat and retains its API contract.
    const secretErrorCode = scenario === "missing version" ? "version_missing" : "secret_inactive";
    await expect(resolveEnvironmentDriverConfigForRuntime(db, companyId, environment, { readOnlyInspection: true }))
      .rejects.toMatchObject({ details: { code: secretErrorCode } });
    expect(body.errorCode).toBe("configuration_incomplete");
    expect(body.error).toContain(environmentName);
    expect(body.error).toContain(secretName);
    expect(body.resultJson.configurationIncomplete).toMatchObject({
      reason: "environment_secret_unavailable", environmentId, environmentName, secretName, configPath, secretErrorCode,
      actionUrl: `/company/settings/instance/environments/${environmentId}/edit`,
    });
  }, 40_000);
});

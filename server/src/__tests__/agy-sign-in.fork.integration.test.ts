import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, startEmbeddedPostgresTestDatabase,
  toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { toolAccessService } from "../services/tool-access.js";

// No host assignment or Google login. Exercise persisted grants after operator approval disappears.
describe("operator-owned agy connections on the board", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), userId = randomUUID(), assigned = randomUUID(), other = randomUUID();
  const app = express();
  const base = `/api/companies/${companyId}`;
  const config = { provider: "acpx", acpxAgent: "antigravity", model: "gemini-4-neon-high", lifecycleMode: "per_turn" };
  const selection = { provider: "google", method: "subscription", agyOsUser: "test-seat", agyEnvironmentId: null } as const;
  const agent = (targetId: string) => ({ targetType: "agent", targetId });
  const company = { targetType: "company", targetId: companyId };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("agy-grants-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: "AGY", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values([assigned, other].map((id, i) => ({
      id, companyId, name: `Agent ${i}`, adapterType: "paperclip_runner", adapterConfig: config,
    })));
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] };
      next();
    });
    app.use("/api", aiConnectionRoutes(db), agentRoutes(db), toolAccessRoutes(db));
    app.use(errorHandler);
  }, 90_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  it("requires one existing agent before considering operator authorization", async () => {
    const create = (agentIds: string[], allAgents = false) => request(app).post(`${base}/ai-connections`).send({
      ...selection, name: "Host", ownership: "shared", agyAccountEmail: "seat@example.test", agentIds, allAgents,
    });
    await create([]).expect(400);
    await create([assigned, other]).expect(400);
    await create([assigned], true).expect(400);
    await create([assigned]).expect(403);
  });

  it("does not expand or run a stale assignment, even for a connection manager who can hire", async () => {
    // Start with a real, credential-free grant. Broad installs remain valid on an ordinary connection.
    const { body: { connectionId, grantId } } = await request(app).post(`${base}/ai-connections`).send({
      name: "Local", ownership: "shared", provider: "openai", method: "api_key", allAgents: true,
      routing: { kind: "local", protocol: "responses", baseUrl: "http://localhost:5555", auth: "none" },
    }).expect(201);
    const put = (installs: ReturnType<typeof agent>[]) => request(app).put(`/api/tool-connections/${connectionId}/installs`).send({ installs });
    await put([agent(assigned), agent(other)]).expect(200);
    await put([agent(assigned)]).expect(200);
    await db.update(toolConnections).set({ config: {
      ai: { ...selection, agyAgentId: assigned, usePaidCredits: false }, aiIsolatedSubscription: true,
    } }).where(eq(toolConnections.id, connectionId));
    const binding = { connectionId, grantId, provider: "google", method: "subscription", mode: "shared" } as const;
    for (const endpoint of ["agents", "agent-hires"]) {
      const result = await request(app).post(`${base}/${endpoint}`).send({
        name: `New ${endpoint}`, role: "engineer", adapterType: "paperclip_runner", adapterConfig: config,
        runtimeConfig: { aiConnection: binding },
      }).expect(403);
      expect(result.body.error).toMatch(/agy/);
    }
    await put([agent(other)]).expect(403);
    await put([agent(assigned), agent(other)]).expect(422);
    await put([company]).expect(422);
    await expect(toolAccessService(db).ensureAgentConnectionInstalls(connectionId, [other])).rejects.toThrow(/agy/);
    const installs = await db.select().from(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connectionId));
    expect(installs).toMatchObject([agent(assigned)]);
    for (const agentId of [assigned, other]) {
      await expect(prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId: userId,
        adapterType: "paperclip_runner", binding, config, allowUninstalledShared: true })).rejects.toThrow(/agy/);
    }
    await put([]).expect(200);
  });
});

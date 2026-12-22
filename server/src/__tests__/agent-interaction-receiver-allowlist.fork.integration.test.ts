import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
  principalPermissionGrants,
  type Db,
} from "@paperclipai/db";
import { AGENT_INTERACTION_INCOMING_PERMISSION_KEYS } from "@paperclipai/shared";
import { agentInteractionPermissionRoutes } from "../routes/agent-interaction-permissions.js";
import { recheckQueuedRunInteractions } from "../services/agent-interaction-delivery.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";

describe("agent interaction receiver allowlist", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("agent-receiver-allowlist-");
    db = createDb(database.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID();
    const holderId = randomUUID();
    const allowedSenderId = randomUUID();
    const otherSenderId = randomUUID();
    const issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Allowlist", issuePrefix: `A${companyId.slice(0, 6)}` });
    await db.insert(agents).values([
      { id: holderId, companyId, name: "Holder", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions: {} },
      { id: allowedSenderId, companyId, name: "Allowed sender", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions: {} },
      { id: otherSenderId, companyId, name: "Other sender", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions: {} },
    ]);
    await db.insert(companyMemberships).values([holderId, allowedSenderId, otherSenderId].map(principalId => ({
      companyId, principalId, principalType: "agent", membershipRole: "member", status: "active",
    })));
    const [sourceForListed, sourceForOther] = await db.insert(issues).values([
      { companyId, title: "Allowed sender's own task", status: "in_progress", assigneeAgentId: allowedSenderId },
      { companyId, title: "Other sender's own task", status: "in_progress", assigneeAgentId: otherSenderId },
    ]).returning();
    await db.insert(issues).values({
      id: issueId, companyId, title: "Holder's task", status: "in_progress", assigneeAgentId: holderId,
    });
    const [runForListed, runForOther] = await db.insert(heartbeatRuns).values([
      { companyId, agentId: allowedSenderId, status: "running", invocationSource: "assignment",
        contextSnapshot: { issueId: sourceForListed!.id } },
      { companyId, agentId: otherSenderId, status: "running", invocationSource: "assignment",
        contextSnapshot: { issueId: sourceForOther!.id } },
    ]).returning();
    return { companyId, holderId, allowedSenderId, otherSenderId, issueId,
      runForListed: runForListed!.id, runForOther: runForOther!.id };
  }

  type Fixture = Awaited<ReturnType<typeof seed>>;

  function app(f: Fixture, senderAgentId: string, runId: string) {
    const api = express();
    api.use(express.json());
    api.use((req, _res, next) => {
      req.actor = { type: "agent", source: "agent_jwt", companyId: f.companyId, agentId: senderAgentId, runId };
      next();
    });
    api.use("/api", issueRoutes(db, {} as never));
    api.use(errorHandler);
    return api;
  }

  it("refuses a comment from an agent outside the receiver's allowlist and accepts one from the listed agent", async () => {
    const f = await seed();
    await db.update(agents).set({
      permissions: {
        interactions: {
          canReceiveCommentsFromAgents: { only: [f.allowedSenderId] },
        },
      },
    }).where(eq(agents.id, f.holderId));

    const fromListed = await request(app(f, f.allowedSenderId, f.runForListed))
      .post(`/api/issues/${f.issueId}/comments`)
      .send({ body: "Comment from the listed agent" });
    expect(fromListed.status, JSON.stringify(fromListed.body)).toBe(201);

    const fromOther = await request(app(f, f.otherSenderId, f.runForOther))
      .post(`/api/issues/${f.issueId}/comments`)
      .send({ body: "Comment from an agent outside the allowlist" });
    expect(fromOther.status, JSON.stringify(fromOther.body)).toBe(403);
    expect(fromOther.body).toMatchObject({
      details: expect.objectContaining({
        code: "agent_interaction_denied",
        permission: "canReceiveCommentsFromAgents",
        direction: "incoming",
      }),
    });
  });

  /** The settings page's own route, as a person who may manage permissions. */
  async function settings(f: Fixture) {
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Permission manager", email: `${userId}@example.com`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: userId, membershipRole: "member", status: "active" });
    await db.insert(principalPermissionGrants).values(["users:manage_permissions", "agents:read"].map(permissionKey => ({
      companyId: f.companyId, principalType: "user", principalId: userId, permissionKey })));
    const api = express();
    api.use(express.json());
    api.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [f.companyId],
        memberships: [{ companyId: f.companyId, membershipRole: "member", status: "active" }] };
      next();
    });
    api.use("/api", agentInteractionPermissionRoutes(db));
    api.use(errorHandler);
    const path = `/api/agents/${f.holderId}/interaction-permissions`;
    return { save: (body: object) => request(api).patch(path).send(body), read: () => request(api).get(path) };
  }
  const comment = (f: Fixture, sender: "listed" | "other") => request(sender === "listed" ? app(f, f.allowedSenderId, f.runForListed) : app(f, f.otherSenderId, f.runForOther))
    .post(`/api/issues/${f.issueId}/comments`).send({ body: `Comment from the ${sender} agent` }).then(response => response.status);

  it("takes a list for the five incoming settings through the settings route, and nothing else", async () => {
    const f = await seed(), page = await settings(f), only = { only: [f.allowedSenderId] };
    const saved = await page.save(Object.fromEntries(AGENT_INTERACTION_INCOMING_PERMISSION_KEYS.map(key => [key, only])));
    expect(saved.status, saved.text).toBe(200);
    for (const key of AGENT_INTERACTION_INCOMING_PERMISSION_KEYS) {
      expect(saved.body.overrides[key]).toEqual(only);
      expect(saved.body.effective[key]).toEqual(only);
    }
    expect([await comment(f, "listed"), await comment(f, "other")]).toEqual([201, 403]);

    for (const refused of [{ canAssignTasksToAgents: only }, { canMentionAgents: only }, { canReceiveCommentsFromAgents: { only: [] } },
      { canReceiveCommentsFromAgents: { only: ["not-a-uuid"] } }, { canReceiveCommentsFromAgents: { only: [f.allowedSenderId], extra: true } }])
      expect((await page.save(refused)).status).toBe(400);

    const reset = await page.save(Object.fromEntries(AGENT_INTERACTION_INCOMING_PERMISSION_KEYS.map(key => [key, null])));
    expect(reset.body.overrides).toEqual({});
    expect([await comment(f, "listed"), await comment(f, "other")]).toEqual([201, 201]);
  });

  it("knows a listed agent also when its id was written in capitals, on the settings route or by an earlier build", async () => {
    const f = await seed(), page = await settings(f), capitals = { only: [f.allowedSenderId.toUpperCase(), f.allowedSenderId] };
    const saved = await page.save({ canReceiveCommentsFromAgents: capitals });
    expect([saved.status, saved.body.overrides]).toEqual([200, { canReceiveCommentsFromAgents: { only: [f.allowedSenderId, f.allowedSenderId] } }]);
    expect(saved.body.effective.canReceiveCommentsFromAgents).toEqual({ only: [f.allowedSenderId] });
    expect([await comment(f, "listed"), await comment(f, "other")]).toEqual([201, 403]);
    await db.update(agents).set({ permissions: { interactions: { canReceiveCommentsFromAgents: capitals } } }).where(eq(agents.id, f.holderId));
    expect([await comment(f, "listed"), await comment(f, "other")]).toEqual([201, 403]);
  });

  it("refuses everyone while a stored setting can't be read, and the settings page says that it is invalid", async () => {
    const f = await seed(), page = await settings(f);
    for (const stored of [{ only: [] }, { only: [f.allowedSenderId], extra: true }, { only: [7] }, { only: f.allowedSenderId }, {}, [f.allowedSenderId], "true", 1]) {
      await db.update(agents).set({ permissions: { interactions: { canReceiveCommentsFromAgents: stored } } as never }).where(eq(agents.id, f.holderId));
      expect(await comment(f, "listed"), JSON.stringify(stored)).toBe(403);
      const shown = await page.read();
      expect([shown.status, shown.body.details?.code], JSON.stringify(stored)).toEqual([409, "invalid_agent_interaction_permissions"]);
    }
    for (const [stored, status] of [[true, 201], [false, 403]] as const) {
      await db.update(agents).set({ permissions: { interactions: { canReceiveCommentsFromAgents: stored } } }).where(eq(agents.id, f.holderId));
      expect(await comment(f, "listed")).toBe(status);
    }
  });

  it("finds the sender of queued work through as many retries as a busy workspace may take", async () => {
    const f = await seed(), context = { issueId: f.issueId, wakeReason: "issue_assigned" };
    await db.update(agents).set({ permissions: { interactions: { canReceiveAssignmentsFromAgents: { only: [f.allowedSenderId] } } } }).where(eq(agents.id, f.holderId));
    const [receipt] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.holderId, source: "assignment", reason: "issue_assigned",
      requestedByActorType: "agent", requestedByActorId: f.allowedSenderId, payload: { issueId: f.issueId } }).returning();
    let before: string | null = null, last: typeof heartbeatRuns.$inferSelect | undefined;
    for (let n = 0; n <= 30; n++) {
      [last] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.holderId, status: n === 30 ? "queued" : "failed", invocationSource: "assignment",
        contextSnapshot: context, nativeIssueId: f.issueId, retryOfRunId: before, wakeupRequestId: before ? null : receipt!.id }).returning();
      before = last!.id;
    }
    expect(await recheckQueuedRunInteractions(db, last!)).toMatchObject({ denied: false });
  });

  it("holds back work that was queued before the list when nobody knows who sent it", async () => {
    const f = await seed(), context = { issueId: f.issueId };
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.holderId, status: "queued", invocationSource: "assignment",
      contextSnapshot: context, nativeIssueId: f.issueId }).returning();
    const [receipt] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.holderId, source: "assignment", reason: "issue_assigned",
      runId: run!.id, requestedByActorType: null, requestedByActorId: null, payload: { ...context, _paperclipWakeContext: context } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: receipt!.id }).where(eq(heartbeatRuns.id, run!.id));
    const again = async () => recheckQueuedRunInteractions(db, (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0]!);
    expect((await again()).denied).toBe(false);
    await db.update(agents).set({ permissions: { interactions: { canReceiveAssignmentsFromAgents: { only: [f.allowedSenderId] } } } }).where(eq(agents.id, f.holderId));
    expect((await again()).denials.assignment).toMatchObject({ code: "agent_interaction_provenance_unavailable" });
  });
});

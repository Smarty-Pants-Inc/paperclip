import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
  type Db,
} from "@paperclipai/db";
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
});

// test-budget:allow-standalone-db: real actor middleware (sessions, board keys, agent keys) and the company routes on an isolated database
import { createHash, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agentApiKeys, agents, authUsers, boardApiKeys, companies, companyMemberships, createDb, instanceUserRoles, type Db,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const SESSION_HEADER = "x-test-session-user";
const setting = "primaryAgentsCrossCompanyEnabled";
const settingPath = (companyId: string) => `/api/companies/${companyId}/primary-agents-cross-company`;
const changeAction = "company.primary_agents_cross_company_updated";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the company setting for primary agents talking across companies", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const app = express();

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("company-cross-company-setting-", { localOnly: true });
    db = createDb(database.connectionString);
    app.use(express.json());
    // A signed-in browser session, resolved by the real middleware (memberships and the instance admin role come from the database).
    app.use(actorMiddleware(db, {
      deploymentMode: "authenticated",
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: "Test person", email: `${userId}@example.test` } } : null;
      },
    }));
    app.use("/api/companies", companyRoutes(db));
    app.use(errorHandler);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  }, 60_000);

  async function person(companyId: string | null, role: "owner" | "admin" | "operator" | "viewer" | null) {
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Made-up person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    if (companyId && role) {
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: role, status: "active" });
    }
    return userId;
  }

  async function boardKey(userId: string) {
    const token = `board-${randomUUID()}`;
    await db.insert(boardApiKeys).values({ userId, name: "Board key", keyHash: createHash("sha256").update(token).digest("hex") });
    return token;
  }

  async function agentKey(companyId: string, role: "ceo" | "engineer", responsibleUserId: string) {
    const agentId = randomUUID();
    const token = `agent-${randomUUID()}`;
    await db.insert(agents).values({ id: agentId, companyId, name: `Made-up ${role}`, role, adapterType: "process", status: "idle" });
    await db.insert(agentApiKeys).values({ companyId, agentId, name: "Agent key", responsibleUserId, keyHash: createHash("sha256").update(token).digest("hex") });
    return token;
  }

  async function fixture() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix: `X${companyId.slice(0, 7).toUpperCase()}` });
    const owner = await person(companyId, "owner");
    return { companyId, owner };
  }

  const asSession = (userId: string) => ({ [SESSION_HEADER]: userId });
  const asBearer = (token: string) => ({ authorization: `Bearer ${token}` });
  const read = async (companyId: string, owner: string) => {
    const res = await request(app).get(`/api/companies/${companyId}`).set(asSession(owner));
    expect(res.status).toBe(200);
    return res.body[setting];
  };
  const change = (companyId: string, headers: Record<string, string>, enabled: unknown) =>
    request(app).put(settingPath(companyId)).set(headers).send({ enabled });
  // Oldest first: each change is its own request, so its activity row has a later creation time than the one before.
  const changes = (companyId: string) => db.select().from(activityLog)
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, changeAction)))
    .orderBy(asc(activityLog.createdAt));

  it("is on for a company that never set it", async () => {
    const { companyId, owner } = await fixture();
    expect(await read(companyId, owner)).toBe(true);
    const [row] = await db.select().from(companies).where(eq(companies.id, companyId));
    expect((row as Record<string, unknown>)[setting]).toBe(true);
  });

  it("a signed-in owner turns it off and on, and each change leaves one activity row naming them", async () => {
    const { companyId, owner } = await fixture();
    const off = await change(companyId, asSession(owner), false);
    expect(off.status).toBe(200);
    expect(off.body[setting]).toBe(false);
    expect(await read(companyId, owner)).toBe(false);
    const on = await change(companyId, asSession(owner), true);
    expect(on.status).toBe(200);
    expect(await read(companyId, owner)).toBe(true);
    const rows = await changes(companyId);
    expect(rows.map((row) => [row.actorType, row.actorId, row.details])).toEqual([
      ["user", owner, { from: true, to: false }],
      ["user", owner, { from: false, to: true }],
    ]);
  });

  it("a signed-in instance admin who is not a member can change it", async () => {
    const { companyId, owner } = await fixture();
    const admin = await person(null, null);
    await db.insert(instanceUserRoles).values({ userId: admin, role: "instance_admin" });
    const res = await change(companyId, asSession(admin), false);
    expect(res.status).toBe(200);
    expect(await read(companyId, owner)).toBe(false);
  });

  it("refuses everyone else, and a refusal changes nothing and leaves no activity row", async () => {
    const { companyId, owner } = await fixture();
    const other = await fixture();
    const callers: Array<[string, Record<string, string>]> = [
      ["company admin", asSession(await person(companyId, "admin"))],
      ["operator", asSession(await person(companyId, "operator"))],
      ["viewer", asSession(await person(companyId, "viewer"))],
      ["owner of another company", asSession(other.owner)],
      ["the owner's board API key", asBearer(await boardKey(owner))],
      ["an agent's key", asBearer(await agentKey(companyId, "engineer", owner))],
      ["a CEO agent's key", asBearer(await agentKey(companyId, "ceo", owner))],
    ];
    const statuses: Array<[string, number]> = [];
    for (const [name, headers] of callers) {
      const res = await change(companyId, headers, false);
      statuses.push([name, res.status]);
    }
    expect(statuses).toEqual(callers.map(([name]) => [name, 403]));
    expect(await read(companyId, owner)).toBe(true);
    expect(await changes(companyId)).toEqual([]);
  });

  it("refuses a body that is not one boolean", async () => {
    const { companyId, owner } = await fixture();
    for (const body of [{ enabled: "false" }, { enabled: false, extra: 1 }, {}]) {
      const res = await request(app).put(settingPath(companyId)).set(asSession(owner)).send(body);
      expect(res.status).toBe(400);
    }
    expect(await read(companyId, owner)).toBe(true);
  });

  it("the general settings update cannot change it, for a person or a CEO agent", async () => {
    const { companyId, owner } = await fixture();
    const ceo = await agentKey(companyId, "ceo", owner);
    const byOwner = await request(app).patch(`/api/companies/${companyId}`).set(asSession(owner)).send({ [setting]: false });
    const byCeo = await request(app).patch(`/api/companies/${companyId}`).set(asBearer(ceo)).send({ [setting]: false });
    // The general update drops the field for a person; the CEO agent's narrower update refuses it outright.
    expect({ owner: byOwner.status, ceo: byCeo.status }).toEqual({ owner: 200, ceo: 400 });
    expect(await read(companyId, owner)).toBe(true);
    expect(await changes(companyId)).toEqual([]);
  });
});

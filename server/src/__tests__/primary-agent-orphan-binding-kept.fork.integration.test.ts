import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, createDb, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { requestAttribution } from "../lib/request-attribution.js";
import { errorHandler } from "../middleware/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Primary agent orphan binding tests unavailable: ${support.reason}`);

/**
 * An instance admin sets an active member's main agent through
 * PUT /companies/:companyId/primary-agents/:userId on a real database.
 * A preference row whose person has no membership in the company is not retired
 * by that transfer; an archived member's binding to the same agent is retired
 * with a primary_agent.binding_retired record.
 */
(support.supported ? describe : describe.skip)("admin main-agent reassignment and a person with no membership", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-primary-agent-orphan-binding-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await temp?.cleanup(); });

  const now = new Date();
  const actor = (companyId: string, userId: string, extra: Record<string, unknown> = {}): Express.Request["actor"] => ({
    type: "board", source: "session", userId, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: "admin", status: "active" }], ...extra,
  } as Express.Request["actor"]);
  const admin = (companyId: string, adminId: string) => actor(companyId, adminId, { isInstanceAdmin: true, memberships: [] });
  const app = (identity: Express.Request["actor"]) => {
    const result = express(); result.use(express.json());
    result.use((req, _res, next) => { req.actor = identity; next(); });
    result.use(requestAttribution());
    result.use("/api", primaryAgentRoutes(db));
    result.use(errorHandler);
    return result;
  };
  async function company(members: string[]) {
    const id = randomUUID();
    await db.insert(companies).values({ id, name: "Orphan binding test", issuePrefix: `S${id.slice(0, 7)}` });
    await db.insert(companyMemberships).values(members.map(principalId => ({
      companyId: id, principalType: "user", principalId, status: "active", membershipRole: "admin" })));
    await db.insert(principalPermissionGrants).values(members.map(principalId => ({
      companyId: id, principalType: "user", principalId, permissionKey: "agents:configure" })));
    return id;
  }
  const person = async (label: string) => {
    const id = `${label.toLowerCase()}-${randomUUID()}`;
    const marker = `marker-${randomUUID()}`;
    await db.insert(authUsers).values({
      id, name: `${label} ${marker}`, email: `${id}@example.test`, createdAt: now, updatedAt: now,
    });
    return { id, marker };
  };
  const agentOf = async (companyId: string, name: string) =>
    (await db.insert(agents).values({ companyId, name, adapterType: "process" }).returning())[0]!;
  const primaryOf = async (companyId: string, userId: string) => (await db.select().from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId))))[0]?.primaryAgentId ?? null;
  const put = (identity: Express.Request["actor"], companyId: string, userId: string, primaryAgentId: string) =>
    request(app(identity)).put(`/api/companies/${companyId}/primary-agents/${userId}`).send({ primaryAgentId });
  const expectNoOtherMarker = (body: unknown, ownMarker: string, markers: string[]) => {
    const text = JSON.stringify(body);
    for (const marker of markers) {
      if (marker === ownMarker) continue;
      expect(text, "a response body leaked another person's marker").not.toContain(marker);
    }
  };

  it("keeps the binding of a person with no membership after an admin assigns the agent to an active member", async () => {
    const adminPerson = await person("Operator");
    const orphan = await person("Orphan");
    const assignee = await person("Assignee");
    const c = await company([assignee.id]);
    const agent = await agentOf(c, "Transferred agent");
    // Direct seed for this case only: a preference row whose person has no membership row in the company.
    await db.insert(userCompanyPreferences).values({
      companyId: c, userId: orphan.id, primaryAgentId: agent.id, primaryAgentInitialized: true,
    });
    expect(await db.select().from(companyMemberships)
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, orphan.id)))).toHaveLength(0);

    const assigned = await put(admin(c, adminPerson.id), c, assignee.id, agent.id);
    expect(assigned.status, JSON.stringify(assigned.body)).toBe(200);
    expectNoOtherMarker(assigned.body, assignee.marker, [adminPerson.marker, orphan.marker, assignee.marker]);
    expect(await primaryOf(c, assignee.id)).toBe(agent.id);
    expect(await primaryOf(c, orphan.id), "expected the binding of a person with no membership to be kept, but it was cleared").toBe(agent.id);
  });

  it("retires an archived member's binding to the same agent with a primary_agent.binding_retired record", async () => {
    const adminPerson = await person("Operator");
    const archived = await person("Archived");
    const assignee = await person("Assignee");
    const c = await company([archived.id, assignee.id]);
    const agent = await agentOf(c, "Transferred agent");
    // The archived member held the agent first, assigned through the real admin route while still active.
    const first = await put(admin(c, adminPerson.id), c, archived.id, agent.id);
    expect(first.status, JSON.stringify(first.body)).toBe(200);
    expectNoOtherMarker(first.body, archived.marker, [adminPerson.marker, archived.marker, assignee.marker]);
    await db.update(companyMemberships).set({ status: "archived" })
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, archived.id)));

    const moved = await put(admin(c, adminPerson.id), c, assignee.id, agent.id);
    expect(moved.status, JSON.stringify(moved.body)).toBe(200);
    expectNoOtherMarker(moved.body, assignee.marker, [adminPerson.marker, archived.marker, assignee.marker]);
    expect(await primaryOf(c, assignee.id)).toBe(agent.id);
    expect(await primaryOf(c, archived.id)).toBeNull();
    const entries = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, c), eq(activityLog.action, "primary_agent.binding_retired"),
      eq(activityLog.entityId, archived.id)));
    expect(entries).toHaveLength(1);
    const [entry] = entries;
    expect(entry).toMatchObject({ actorType: "user", actorId: adminPerson.id, entityId: archived.id });
    expect(entry!.details).toMatchObject({ newUserId: assignee.id });
    expect(JSON.stringify(entry)).not.toContain(agent.id);
  });
});

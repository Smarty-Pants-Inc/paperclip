import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, issues, authUsers, companies, companyMemberships, createDb, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { primaryAgentService } from "../services/primary-agent.js";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { issueRoutes } from "../routes/issues.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { requestAttribution } from "../lib/request-attribution.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Primary agent admin-set tests unavailable: ${support.reason}`);

/**
 * An instance admin sets a named person's main agent: PUT /companies/:companyId/primary-agents/:userId.
 * Real routes, real database, signed-in actors.
 */
(support.supported ? describe : describe.skip)("an instance admin sets a person's main agent", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-primary-agent-admin-set-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await temp?.cleanup(); });

  const now = new Date();
  const person = (id: string, name: string) =>
    db.insert(authUsers).values({ id, name, email: `${id}@example.test`, createdAt: now, updatedAt: now }).onConflictDoNothing();
  const actor = (companyId: string, userId: string, extra: Record<string, unknown> = {}): Express.Request["actor"] => ({
    type: "board", source: "session", userId, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: "admin", status: "active" }], ...extra,
  } as Express.Request["actor"]);
  const admin = (companyId: string) => actor(companyId, "root-r", { isInstanceAdmin: true, memberships: [] });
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
    await db.insert(companies).values({ id, name: "Admin set", issuePrefix: `S${id.slice(0, 7)}` });
    await db.insert(companyMemberships).values(members.map(principalId => ({
      companyId: id, principalType: "user", principalId, status: "active", membershipRole: "admin" })));
    await db.insert(principalPermissionGrants).values(members.map(principalId => ({
      companyId: id, principalType: "user", principalId, permissionKey: "agents:configure" })));
    return id;
  }
  const agentOf = async (companyId: string, name: string, extra: Record<string, unknown> = {}) =>
    (await db.insert(agents).values({ companyId, name, adapterType: "process", ...extra }).returning())[0]!;
  const primaryOf = async (companyId: string, userId: string) => (await db.select().from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId))))[0]?.primaryAgentId ?? null;
  const put = (identity: Express.Request["actor"], companyId: string, userId: string, primaryAgentId: string) =>
    request(app(identity)).put(`/api/companies/${companyId}/primary-agents/${userId}`).send({ primaryAgentId });

  it("lets an instance admin set a member's main agent that the member did not create, and records who did it", async () => {
    const c = await company(["person-k"]);
    await person("person-k", "Person K"); await person("root-r", "Person Root");
    const made = await agentOf(c, "Made by an admin", { createdByUserId: "root-r" });
    const set = await put(admin(c), c, "person-k", made.id);
    expect(set.status, JSON.stringify(set.body)).toBe(200);
    expect(set.body).toMatchObject({ userId: "person-k", primaryAgentId: made.id });
    expect(await primaryOf(c, "person-k")).toBe(made.id);
    const [entry] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, c), eq(activityLog.action, "primary_agent.set_by_admin")));
    expect(entry).toMatchObject({ actorType: "user", actorId: "root-r", entityId: "person-k" });
    expect(JSON.stringify(entry)).not.toContain(made.id);
    // Setting a different one later changes it (the person has one already: an admin may).
    const other = await agentOf(c, "Second");
    expect((await put(admin(c), c, "person-k", other.id)).status).toBe(200);
    expect(await primaryOf(c, "person-k")).toBe(other.id);
  });

  it("refuses everyone who is not an instance admin, with a plain reason, and changes nothing", async () => {
    const c = await company(["person-k", "member-m", "owner-o"]);
    await person("person-k", "Person K"); await person("member-m", "Person Member"); await person("owner-o", "Person Owner");
    const made = await agentOf(c, "Candidate");
    for (const who of ["member-m", "owner-o", "person-k"]) {
      const refused = await put(actor(c, who), c, "person-k", made.id);
      expect(refused.status, who).toBe(403);
      expect(JSON.stringify(refused.body)).toContain("instance admin");
    }
    expect(await primaryOf(c, "person-k")).toBeNull();
  });

  it("refuses a person who is not an active member, an agent of another company or a terminated one", async () => {
    const c = await company(["person-k"]);
    await person("person-k", "Person K"); await person("stranger-s", "Person Stranger");
    const made = await agentOf(c, "Candidate");
    expect((await put(admin(c), c, "stranger-s", made.id)).status).toBe(422);
    await db.update(companyMemberships).set({ status: "archived" }).where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "person-k")));
    expect((await put(admin(c), c, "person-k", made.id)).status).toBe(422);
    await db.update(companyMemberships).set({ status: "active" }).where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "person-k")));
    const elsewhere = await company(["x-x"]);
    const foreign = await agentOf(elsewhere, "Foreign");
    expect((await put(admin(c), c, "person-k", foreign.id)).status).toBe(404);
    const gone = await agentOf(c, "Gone", { status: "terminated" });
    expect((await put(admin(c), c, "person-k", gone.id)).status).toBe(422);
    expect(await primaryOf(c, "person-k")).toBeNull();
  });

  it("refuses another person's main agent, and an agent still held in setup", async () => {
    const c = await company(["person-k", "person-l"]);
    await person("person-k", "Person K"); await person("person-l", "Person L");
    const others = await agentOf(c, "L's main");
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: "person-l", primaryAgentId: others.id, primaryAgentInitialized: true });
    const taken = await put(admin(c), c, "person-k", others.id);
    expect(taken.status, JSON.stringify(taken.body)).toBe(409);
    expect(JSON.stringify(taken.body)).toContain("another person");
    expect(await primaryOf(c, "person-l")).toBe(others.id);
    expect(await primaryOf(c, "person-k")).toBeNull();
    const draft = await agentOf(c, "Draft", { lifecycleHolds: ["setup"] });
    expect((await put(admin(c), c, "person-k", draft.id)).status).toBe(422);
    const waiting = await agentOf(c, "Waiting", { status: "pending_approval" });
    expect((await put(admin(c), c, "person-k", waiting.id)).status).toBe(422);
    // Re-setting a person's own current main agent is not "another person's".
    expect((await put(admin(c), c, "person-l", others.id)).status).toBe(200);
  });

  it("is refused, not overwritten, when the person's main agent changes meanwhile", async () => {
    const c = await company(["person-k"]);
    await person("person-k", "Person K");
    const first = await agentOf(c, "First"); const second = await agentOf(c, "Second"); const third = await agentOf(c, "Third");
    // The route decides on the value it read (none); a change committed before the write is refused, not overwritten.
    expect((await put(admin(c), c, "person-k", first.id)).status).toBe(200);
    await expect(primaryAgentService(db).setForPerson(c, "person-k", second.id, "root-r", { whileCurrent: null }))
      .rejects.toMatchObject({ status: 409 });
    expect(await primaryOf(c, "person-k")).toBe(first.id);
    expect((await put(admin(c), c, "person-k", third.id)).status).toBe(200);
  });

  it("keeps the person's own choice rule: /me still refuses an agent the person did not create", async () => {
    const c = await company(["person-k"]);
    await person("person-k", "Person K");
    const made = await agentOf(c, "Candidate");
    const own = await request(app(actor(c, "person-k"))).put(`/api/companies/${c}/primary-agent/me`).send({ primaryAgentId: made.id });
    expect(own.status).toBe(403);
    expect(await primaryOf(c, "person-k")).toBeNull();
  });

  // Another person's main agent must not be woken by a member's own chat with it (a message in a chat wakes the agent).
  describe("chats with another person's main agent", () => {
    const chatApp = (identity: Express.Request["actor"]) => {
      const result = express(); result.use(express.json());
      result.use((req, _res, next) => { req.actor = identity; next(); });
      result.use(requestAttribution());
      result.use("/api", primaryConversationWriteGate(db));
      result.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), `admin-set-chat-${randomUUID()}`)))));
      result.use(errorHandler);
      return result;
    };
    const chatCompany = async () => {
      const c = await company(["owner-o", "member-m"]);
      await person("owner-o", "Person Owner"); await person("member-m", "Person Member"); await person("root-r", "Person Root");
      const theirs = await agentOf(c, "Owner's main");
      await db.insert(userCompanyPreferences).values({ companyId: c, userId: "owner-o", primaryAgentId: theirs.id, primaryAgentInitialized: true });
      return { c, theirs };
    };

    it("refuses to open a new chat with it for a member, and lets its owner and an instance admin", async () => {
      const { c, theirs } = await chatCompany();
      const refused = await request(chatApp(actor(c, "member-m"))).post(`/api/companies/${c}/chats/${theirs.id}`).send({});
      expect(refused.status, JSON.stringify(refused.body)).toBe(403);
      expect(await db.select().from(issues).where(and(eq(issues.companyId, c), eq(issues.conversationUserId, "member-m")))).toHaveLength(0);
      expect((await request(chatApp(actor(c, "owner-o"))).post(`/api/companies/${c}/chats/${theirs.id}`).send({})).status).toBe(200);
      expect((await request(chatApp(admin(c))).post(`/api/companies/${c}/chats/${theirs.id}`).send({})).status).toBe(200);
    });

    it("refuses a message in a chat the member opened before the agent became someone else's main agent", async () => {
      const c = await company(["owner-o", "member-m"]);
      await person("owner-o", "Person Owner"); await person("member-m", "Person Member");
      const theirs = await agentOf(c, "Owner's main");
      const opened = await request(chatApp(actor(c, "member-m"))).post(`/api/companies/${c}/chats/${theirs.id}`).send({});
      expect(opened.status, JSON.stringify(opened.body)).toBe(200);
      await db.insert(userCompanyPreferences).values({ companyId: c, userId: "owner-o", primaryAgentId: theirs.id, primaryAgentInitialized: true });
      const message = await request(chatApp(actor(c, "member-m"))).post(`/api/issues/${opened.body.id}/comments`).send({ body: "wake up" });
      expect(message.status, JSON.stringify(message.body)).toBe(403);
    });
  });
});

import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentMemberships, agents, issues, authUsers, companies, companyMemberships, createDb, instanceUserRoles, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { primaryAgentService } from "../services/primary-agent.js";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { issueRoutes } from "../routes/issues.js";
import { primaryAgentPolicy, primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { accessRoutes } from "../routes/access.js";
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
    result.use("/api", primaryAgentRoutes(db, primaryAgentPolicy(db)));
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

  it("refuses an instance admin who has no access to the company, and changes no preference, follow or audit row", async () => {
    const c = await company(["person-k"]);
    await person("person-k", "Person K"); await person("root-r", "Person Root");
    const elsewhere = await company(["person-x"]);
    const made = await agentOf(c, "Candidate");
    // An admin signed in to a different company only: the company is not theirs to change.
    const outsider = actor(elsewhere, "root-r", { isInstanceAdmin: true, memberships: [] });
    const refused = await put(outsider, c, "person-k", made.id);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(await primaryOf(c, "person-k")).toBeNull();
    expect(await db.select().from(agentMemberships).where(eq(agentMemberships.agentId, made.id))).toHaveLength(0);
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, c), eq(activityLog.action, "primary_agent.set_by_admin")))).toHaveLength(0);
    // The same admin with access to the company still may.
    expect((await put(admin(c), c, "person-k", made.id)).status).toBe(200);
  });

  it("rechecks the person's active membership under the lock: a membership archived while the write waits is refused", async () => {
    const c = await company(["person-k"]);
    await person("person-k", "Person K"); await person("root-r", "Person Root");
    const made = await agentOf(c, "Candidate");
    // Holding the agent's row lock stops the write after its first reads; the membership is archived meanwhile.
    let release!: () => void; const hold = new Promise<void>(resolve => { release = resolve; });
    let locked!: (pid: number) => void; const gotLock = new Promise<number>(resolve => { locked = resolve; });
    const holding = db.transaction(async tx => {
      await tx.select().from(agents).where(eq(agents.id, made.id)).for("update");
      locked(Number((await tx.execute(sql`select pg_backend_pid() as pid`) as unknown as Array<{ pid: number }>)[0]!.pid));
      await hold;
      await tx.update(companyMemberships).set({ status: "archived" })
        .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "person-k")));
    });
    const holderPid = await gotLock;
    const writing = put(admin(c), c, "person-k", made.id).then(response => response);
    await expect.poll(async () => {
      const rows = await db.execute(sql`select count(*)::int as n from pg_stat_activity where ${holderPid} = any(pg_blocking_pids(pid))`);
      return Number((rows as unknown as Array<{ n: number }>)[0]?.n ?? 0);
    }, { timeout: 20_000 }).toBeGreaterThan(0);
    release(); await holding;
    expect((await writing).status).toBe(422);
    expect(await primaryOf(c, "person-k")).toBeNull();
  });

  /** Holds the agent's row lock; `startWriter` runs while it is held and must block on it; `meanwhile` runs inside the holder, then it commits. */
  async function whileAgentLocked<T>(agentId: string, startWriter: () => Promise<T>, meanwhile: (tx: Parameters<Parameters<typeof db.transaction>[0]>[0]) => Promise<void>): Promise<T> {
    let release!: () => void; const hold = new Promise<void>(resolve => { release = resolve; });
    let locked!: (pid: number) => void; const gotLock = new Promise<number>(resolve => { locked = resolve; });
    const holding = db.transaction(async tx => {
      await tx.select().from(agents).where(eq(agents.id, agentId)).for("update");
      locked(Number((await tx.execute(sql`select pg_backend_pid() as pid`) as unknown as Array<{ pid: number }>)[0]!.pid));
      await hold;
      await meanwhile(tx);
    });
    const holderPid = await gotLock;
    const writing = startWriter().then(response => response);
    await expect.poll(async () => {
      const rows = await db.execute(sql`select count(*)::int as n from pg_stat_activity where ${holderPid} = any(pg_blocking_pids(pid))`);
      return Number((rows as unknown as Array<{ n: number }>)[0]?.n ?? 0);
    }, { timeout: 20_000 }).toBeGreaterThan(0);
    release(); await holding;
    return writing;
  }
  const owners = async (companyId: string, agentId: string) => (await db.select().from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId)))).map(row => row.userId);
  const selfPick = (identity: Express.Request["actor"], companyId: string, primaryAgentId: string) =>
    request(app(identity)).put(`/api/companies/${companyId}/primary-agent/me`).send({ primaryAgentId });

  it("keeps one owner when an admin assignment commits while the creator's own pick waits on the agent lock", async () => {
    const c = await company(["person-k", "person-l"]);
    await person("person-k", "Person K"); await person("person-l", "Person L"); await person("root-r", "Person Root");
    const made = await agentOf(c, "Made by K", { createdByUserId: "person-k" });
    const result = await whileAgentLocked(made.id, () => selfPick(actor(c, "person-k"), c, made.id), async tx => {
      await tx.insert(userCompanyPreferences).values({ companyId: c, userId: "person-l", primaryAgentId: made.id, primaryAgentInitialized: true });
    });
    expect(result.status, JSON.stringify(result.body)).toBe(403);
    expect(await owners(c, made.id)).toEqual(["person-l"]);
  });

  it("keeps one owner when the creator's own pick commits while an admin assignment waits on the agent lock", async () => {
    const c = await company(["person-k", "person-l"]);
    await person("person-k", "Person K"); await person("person-l", "Person L"); await person("root-r", "Person Root");
    const made = await agentOf(c, "Made by K", { createdByUserId: "person-k" });
    const result = await whileAgentLocked(made.id, () => put(admin(c), c, "person-l", made.id), async tx => {
      await tx.insert(userCompanyPreferences).values({ companyId: c, userId: "person-k", primaryAgentId: made.id, primaryAgentInitialized: true });
    });
    expect(result.status, JSON.stringify(result.body)).toBe(409);
    expect(await owners(c, made.id)).toEqual(["person-k"]);
  });

  it("counts a suspended member's main agent as owned: it is refused for another person, and one owner remains", async () => {
    const c = await company(["person-k", "person-l"]);
    await person("person-k", "Person K"); await person("person-l", "Person L"); await person("root-r", "Person Root");
    const theirs = await agentOf(c, "K's main", { createdByUserId: "person-k" });
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: "person-k", primaryAgentId: theirs.id, primaryAgentInitialized: true });
    await db.update(companyMemberships).set({ status: "suspended" })
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "person-k")));
    const refused = await put(admin(c), c, "person-l", theirs.id);
    expect(refused.status, JSON.stringify(refused.body)).toBe(409);
    expect(await owners(c, theirs.id)).toEqual(["person-k"]);
    expect(await primaryOf(c, "person-l")).toBeNull();
    // An archived member's agent is free again.
    await db.update(companyMemberships).set({ status: "archived" })
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "person-k")));
    expect((await put(admin(c), c, "person-l", theirs.id)).status).toBe(200);
  });

  it("refuses the creator's own pick of an agent a suspended member holds as their main agent", async () => {
    const c = await company(["person-k", "person-l"]);
    await person("person-k", "Person K"); await person("person-l", "Person L");
    const made = await agentOf(c, "Made by L", { createdByUserId: "person-l" });
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: "person-k", primaryAgentId: made.id, primaryAgentInitialized: true });
    await db.update(companyMemberships).set({ status: "suspended" })
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "person-k")));
    const refused = await selfPick(actor(c, "person-l"), c, made.id);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(await owners(c, made.id)).toEqual(["person-k"]);
  });

  // A person who comes back (restored through the real access routes) must not bring a second owner with them.
  describe("a member who is marked pending or archived and later restored", () => {
    const appWithAccess = (identity: Express.Request["actor"]) => {
      const result = express(); result.use(express.json());
      result.use((req, _res, next) => { req.actor = identity; next(); });
      result.use(requestAttribution());
      result.use("/api", primaryAgentRoutes(db, primaryAgentPolicy(db)));
      result.use("/api", accessRoutes(db, { deploymentMode: "authenticated", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [] }));
      result.use(errorHandler);
      return result;
    };
    // The access routes read the instance role from the database, as in production.
    beforeAll(async () => {
      await db.insert(authUsers).values({ id: "root-r", name: "Person Root", email: "root-r@example.test", createdAt: now, updatedAt: now }).onConflictDoNothing();
      await db.insert(instanceUserRoles).values({ userId: "root-r", role: "instance_admin" }).onConflictDoNothing();
    });
    const memberId = async (companyId: string, userId: string) => (await db.select().from(companyMemberships)
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId))))[0]!.id;
    const activeOwners = async (companyId: string, agentId: string) => (await db.select({ userId: userCompanyPreferences.userId }).from(userCompanyPreferences)
      .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, userCompanyPreferences.companyId),
        eq(companyMemberships.principalId, userCompanyPreferences.userId), eq(companyMemberships.status, "active")))
      .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.primaryAgentId, agentId)))).map(row => row.userId);
    const archive = async (companyId: string, userId: string) => {
      const response = await request(appWithAccess(admin(companyId))).post(`/api/companies/${companyId}/members/${await memberId(companyId, userId)}/archive`).send({});
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    };
    const restore = async (companyId: string, userId: string) => {
      // The route sets the person's whole list: keep their other companies as they are.
      const others = (await db.select({ id: companyMemberships.companyId }).from(companyMemberships)
        .where(and(eq(companyMemberships.principalId, userId), eq(companyMemberships.status, "active")))).map(row => row.id);
      const response = await request(appWithAccess(admin(companyId))).put(`/api/admin/users/${userId}/company-access`).send({ companyIds: [...new Set([...others, companyId])] });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    };
    const holdsX = async (companyId: string, userId: string, creator: string) => {
      // Company admins cannot be archived: the people here are plain members.
      await db.update(companyMemberships).set({ membershipRole: "operator" }).where(eq(companyMemberships.companyId, companyId));
      const x = await agentOf(companyId, "X", { createdByUserId: creator });
      await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: x.id, primaryAgentInitialized: true });
      return x;
    };

    it("still holds the agent while pending: an assignment is refused and one owner remains", async () => {
      const [k, l] = [`k-${randomUUID().slice(0, 8)}`, `l-${randomUUID().slice(0, 8)}`];
      const c = await company([k, l]);
      await person(k, "Person K"); await person(l, "Person L"); await person("root-r", "Person Root");
      const x = await holdsX(c, k, l);
      const marked = await request(appWithAccess(admin(c))).patch(`/api/companies/${c}/members/${await memberId(c, k)}`).send({ status: "pending" });
      expect(marked.status, JSON.stringify(marked.body)).toBe(200);
      const refused = await put(admin(c), c, l, x.id);
      expect(refused.status, JSON.stringify(refused.body)).toBe(409);
      expect((await selfPick(actor(c, l), c, x.id)).status).toBe(403);
      expect(await owners(c, x.id)).toEqual([k]);
    });

    it("retires an archived member's binding with the transfer: restored later, exactly one active owner and an empty preference", async () => {
      const [k, l] = [`k-${randomUUID().slice(0, 8)}`, `l-${randomUUID().slice(0, 8)}`];
      const c = await company([k, l]);
      await person(k, "Person K"); await person(l, "Person L"); await person("root-r", "Person Root");
      const x = await holdsX(c, k, l);
      await archive(c, k);
      const moved = await put(admin(c), c, l, x.id);
      expect(moved.status, JSON.stringify(moved.body)).toBe(200);
      await restore(c, k);
      expect(await activeOwners(c, x.id)).toEqual([l]);
      expect(await primaryOf(c, k)).toBeNull();
      const [entry] = await db.select().from(activityLog).where(and(eq(activityLog.companyId, c), eq(activityLog.action, "primary_agent.binding_retired")));
      expect(entry).toMatchObject({ actorType: "user", actorId: "root-r", entityId: k });
      expect(entry!.details).toMatchObject({ newUserId: l });
      expect(JSON.stringify(entry)).not.toContain(x.id);
    });

    it("retires an archived member's binding when the creator picks the agent for themselves", async () => {
      const [k, l] = [`k-${randomUUID().slice(0, 8)}`, `l-${randomUUID().slice(0, 8)}`];
      const c = await company([k, l]);
      await person(k, "Person K"); await person(l, "Person L");
      const x = await holdsX(c, k, l);
      await archive(c, k);
      expect((await selfPick(actor(c, l), c, x.id)).status).toBe(200);
      await restore(c, k);
      expect(await activeOwners(c, x.id)).toEqual([l]);
      expect(await primaryOf(c, k)).toBeNull();
    });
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

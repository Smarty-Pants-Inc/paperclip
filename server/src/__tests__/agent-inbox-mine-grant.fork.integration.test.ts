// Fork-only suite: GET /api/agents/me/inbox/mine?userId= is upstream's route and predates the inbox:read grant (the fork's
// GET /api/agents/me/inboxes/:userId). It took any userId with no membership check, no grant check and no activity row, and
// listed the issues that person touched or archived. A userId other than the calling agent's responsible user now needs the
// same inbox:read grant check as the grant route, and writes the same inbox.read_by_agent row, or a 403 with the same
// inbox.read_by_agent_denied row. The agent's responsible user (the person the run acts for) keeps reading their own view.
// Upstream's route tests and the grant route's suite stay untouched.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, issues, principalPermissionGrants } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("an agent's Mine inbox read for a person needs the inbox:read grant (fork)", () => {
  const ctx = useEmbeddedPostgres("agent-inbox-mine-grant-");

  async function addUser(companyId: string, name: string) {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({
      id: userId, name, email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member", updatedAt: new Date(),
    });
    return userId;
  }

  /** An agent that is a company member, with an inbox:read grant when `grant` is not false (null is unscoped, an object is its scope). */
  async function addAgent(companyId: string, grant: Record<string, unknown> | null | false) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: `Agent ${randomUUID()}`, adapterType: "process", status: "idle",
    }).returning();
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member", updatedAt: new Date(),
    });
    if (grant !== false) {
      await ctx.db.insert(principalPermissionGrants).values({
        companyId, principalType: "agent", principalId: agent!.id, permissionKey: "inbox:read", scope: grant,
      });
    }
    return agent!;
  }

  /** A company with two people, P (the owner) and K, each with a task they touched, and a task nobody touched. */
  async function seedCompany() {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Agent inbox mine");
    await ctx.db.insert(authUsers).values({
      id: f.userId, name: "Person P", email: `${f.userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    const otherUserId = await addUser(f.companyId, "Person K");
    const task = async (userId: string | null, title: string) => (await ctx.db.insert(issues).values({
      companyId: f.companyId, title, status: "todo", ...(userId ? { createdByUserId: userId } : {}),
    }).returning())[0]!;
    return { ...f, otherUserId, pTask: await task(f.userId, "P task"), kTask: await task(otherUserId, "K task") };
  }
  type Fixture = Awaited<ReturnType<typeof seedCompany>>;

  function appFor(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", issueRoutes(ctx.db, {} as never, {}));
    app.use("/api", agentRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }

  const agentActor = (f: Fixture, agentId: string, extra: Partial<Express.Request["actor"]> = {}) =>
    ({ type: "agent" as const, agentId, companyId: f.companyId, source: "agent_key" as const, ...extra }) as Express.Request["actor"];

  const rows = (companyId: string, action: string) => ctx.db.select().from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.action, action)));
  const allRows = (companyId: string) => ctx.db.select().from(activityLog).where(eq(activityLog.companyId, companyId));

  const mine = (f: Fixture, actor: Express.Request["actor"], userId: string) =>
    request(appFor(actor)).get("/api/agents/me/inbox/mine").query({ userId });
  const titles = (body: Array<{ title: string }>) => body.map(row => row.title);

  it("an agent with no grant is refused for another member, with one denial row and no contents", async () => {
    const f = await seedCompany();
    const agent = await addAgent(f.companyId, false);
    const before = (await allRows(f.companyId)).map(row => row.id);

    const res = await mine(f, agentActor(f, agent.id), f.userId);

    expect(res.status).toBe(403);
    expect(JSON.stringify(res.body)).not.toContain("P task");
    const added = (await allRows(f.companyId)).filter(row => !before.includes(row.id));
    expect(added.map(row => row.action)).toEqual(["inbox.read_by_agent_denied"]);
    expect(added[0]).toMatchObject({ actorType: "agent", actorId: agent.id, agentId: agent.id, entityType: "user", entityId: f.userId });
    expect(added[0]!.details).toMatchObject({ reason: "deny_missing_grant" });
    expect(JSON.stringify(added[0])).not.toContain("P task");
  });

  it("the agent's responsible user is read without a grant, as before, and writes no row", async () => {
    const f = await seedCompany();
    const agent = await addAgent(f.companyId, false);
    const before = (await allRows(f.companyId)).length;

    const res = await mine(f, agentActor(f, agent.id, { onBehalfOfUserId: f.userId }), f.userId);

    expect(res.status, res.text).toBe(200);
    expect(titles(res.body)).toContain("P task");
    expect(titles(res.body)).not.toContain("K task");
    expect((await allRows(f.companyId)).length).toBe(before);
  });

  it("the responsible user's own agent is still refused another member's view without the grant", async () => {
    const f = await seedCompany();
    const agent = await addAgent(f.companyId, false);

    const res = await mine(f, agentActor(f, agent.id, { onBehalfOfUserId: f.userId }), f.otherUserId);

    expect(res.status).toBe(403);
    expect(JSON.stringify(res.body)).not.toContain("K task");
    expect(await rows(f.companyId, "inbox.read_by_agent_denied")).toHaveLength(1);
  });

  it("with the grant it works, and exactly one inbox.read_by_agent row is written (whose inbox, which agent, how many items)", async () => {
    const f = await seedCompany();
    const agent = await addAgent(f.companyId, null);
    expect(await rows(f.companyId, "inbox.read_by_agent")).toEqual([]);

    const res = await mine(f, agentActor(f, agent.id), f.otherUserId);

    expect(res.status, res.text).toBe(200);
    expect(titles(res.body)).toContain("K task");
    expect(titles(res.body)).not.toContain("P task");
    const logged = await rows(f.companyId, "inbox.read_by_agent");
    expect(logged).toHaveLength(1);
    expect(logged[0]).toMatchObject({
      actorType: "agent", actorId: agent.id, agentId: agent.id, entityType: "user", entityId: f.otherUserId,
      details: { itemCount: res.body.length },
    });
    expect(JSON.stringify(logged[0])).not.toContain("K task");
    expect(await rows(f.companyId, "inbox.read_by_agent_denied")).toEqual([]);
  });

  it("a grant scoped to one member covers that member only", async () => {
    const f = await seedCompany();
    const agent = await addAgent(f.companyId, { userId: f.otherUserId });

    const allowed = await mine(f, agentActor(f, agent.id), f.otherUserId);
    expect(allowed.status, allowed.text).toBe(200);
    const refused = await mine(f, agentActor(f, agent.id), f.userId);
    expect(refused.status).toBe(403);
    expect(JSON.stringify(refused.body)).not.toContain("P task");
    expect(await rows(f.companyId, "inbox.read_by_agent")).toHaveLength(1);
    expect(await rows(f.companyId, "inbox.read_by_agent_denied")).toHaveLength(1);
  });

  it("a person who is not an active member of the company is refused even with the grant, with one denial row", async () => {
    const f = await seedCompany();
    const agent = await addAgent(f.companyId, null);

    const res = await mine(f, agentActor(f, agent.id), `user-${randomUUID()}`);

    expect(res.status).toBe(403);
    const denied = await rows(f.companyId, "inbox.read_by_agent_denied");
    expect(denied).toHaveLength(1);
    expect(denied[0]!.details).toMatchObject({ reason: "deny_missing_membership" });
    expect(await rows(f.companyId, "inbox.read_by_agent")).toEqual([]);
  });

  it("a denial records only verified company members, never unverified input in the activity row or live event", async () => {
    const f = await seedCompany();
    const reader = await addAgent(f.companyId, null);
    const actor = agentActor(f, reader.id);
    const foreign = await seedCompany();
    await ctx.db.update(companyMemberships).set({ status: "suspended" }).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.otherUserId),
    ));
    const marker = `fixture_${randomUUID()}`;
    const unverified = `sk-test-${marker}-${"x".repeat(205)}-fixture-end`;
    const events: unknown[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(f.companyId, event => {
      if (event.type === "activity.logged") events.push(event.payload);
    });
    try {
      // The ordinary membership refusal and the restricted-key refusal before authorization share the same audit boundary.
      await mine(f, actor, unverified).expect(403);
      const restricted = agentActor(f, reader.id, { keyScope: { kind: "task_bridge" } } as Partial<Express.Request["actor"]>);
      await request(appFor(restricted)).get(`/api/agents/me/inboxes/${unverified}`).expect(403);
      await mine(f, actor, foreign.userId).expect(403);
      await mine(f, actor, f.otherUserId).expect(403);
      await mine(f, restricted, f.userId).expect(403);
    } finally {
      unsubscribe();
    }
    expect(await rows(foreign.companyId, "inbox.read_by_agent_denied")).toEqual([]);
    const denied = await rows(f.companyId, "inbox.read_by_agent_denied");
    const denial = (entityId: string, reason: string) => expect.objectContaining({
      action: "inbox.read_by_agent_denied", entityId, details: { reason },
    });
    for (const records of [denied, events]) {
      expect(records).toHaveLength(5);
      const serialized = JSON.stringify(records);
      for (const fragment of ["sk-test-", marker, "fixture-end", foreign.userId, f.otherUserId]) {
        expect.soft(serialized.includes(fragment)).toBe(false);
      }
      expect.soft(records.filter(record => (record as { entityId: string }).entityId === "unverified")).toHaveLength(4);
      expect.soft(records).toContainEqual(denial("unverified", "key_scope"));
      expect.soft(records).toContainEqual(denial(f.userId, "key_scope"));
      expect.soft(records).toContainEqual(denial("unverified", "deny_missing_membership"));
    }
  });

  it("a task bridge key and a skill test key are refused for another member whatever the grant, with the key_scope denial", async () => {
    const f = await seedCompany();
    const agent = await addAgent(f.companyId, null);
    const scoped = [
      agentActor(f, agent.id, { keyScope: { kind: "task_bridge" } } as Partial<Express.Request["actor"]>),
      agentActor(f, agent.id, { keyScope: { kind: "skill_test" } } as Partial<Express.Request["actor"]>),
    ];
    for (const actor of scoped) {
      const res = await mine(f, actor, f.userId);
      expect(res.status).toBe(403);
    }
    const denied = await rows(f.companyId, "inbox.read_by_agent_denied");
    expect(denied.map(row => (row.details as { reason?: string }).reason)).toEqual(["key_scope", "key_scope"]);
    expect(await rows(f.companyId, "inbox.read_by_agent")).toEqual([]);
  });

  it("control: the grant route itself still reads, refuses and logs as before", async () => {
    const f = await seedCompany();
    const granted = await addAgent(f.companyId, null);
    const plain = await addAgent(f.companyId, false);

    await request(appFor(agentActor(f, granted.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);
    await request(appFor(agentActor(f, plain.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(403);

    expect(await rows(f.companyId, "inbox.read_by_agent")).toHaveLength(1);
    expect(await rows(f.companyId, "inbox.read_by_agent_denied")).toHaveLength(1);
  });
});

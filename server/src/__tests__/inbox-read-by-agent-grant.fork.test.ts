// Fork-only suite (Smarty-Pants-Inc/paperclip): an agent holding the inbox:read permission reads
// any active member's inbox, read only. Upstream has no such route, so these cases live here and
// upstream's inbox test files stay untouched.
//
// Route: GET /api/agents/me/inboxes/:userId, the body of the person's own Mine snapshot
// (GET /api/companies/:companyId/inbox/mine) built with that person's read condition.
// Authorization action: inbox:read, a grantable agent permission. No default-allow rule in code;
// the default is data (the grant).
import { randomUUID } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  issues,
  principalPermissionGrants,
  userCompanyPreferences,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET, type CompactIssue } from "@paperclipai/shared";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("agents read every person's inbox, read only (fork)", () => {
  const ctx = useEmbeddedPostgres("inbox-read-primary-agent-");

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

  async function addAgent(companyId: string, values: Partial<typeof agents.$inferInsert> = {}) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: `Agent ${randomUUID()}`, adapterType: "process", status: "idle", ...values,
    }).returning();
    return agent!;
  }

  async function addMember(companyId: string, agentId: string) {
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agentId, status: "active", membershipRole: "member", updatedAt: new Date(),
    });
  }

  /** An agent that is a company member, with an unscoped inbox:read grant unless told otherwise. */
  async function addReader(companyId: string, values: Partial<typeof agents.$inferInsert> = {}, grant: Record<string, unknown> | null | false = null) {
    const agent = await addAgent(companyId, values);
    await addMember(companyId, agent.id);
    if (grant !== false) {
      await ctx.db.insert(principalPermissionGrants).values({
        companyId, principalType: "agent", principalId: agent.id, permissionKey: "inbox:read", scope: grant,
      });
    }
    return agent;
  }

  async function addTask(companyId: string, userId: string, title: string, updatedAt: Date) {
    const [task] = await ctx.db.insert(issues).values({
      companyId, title, status: "todo", createdByUserId: userId, updatedAt,
    }).returning();
    return task!;
  }

  /** A company with two people, P (owner) and K, and an agent holding the inbox:read grant. */
  async function seedCompany() {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Inbox read");
    await ctx.db.insert(authUsers).values({
      id: f.userId, name: "Person P", email: `${f.userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    const otherUserId = await addUser(f.companyId, "Person K");
    const reader = await addReader(f.companyId);
    const base = Date.now();
    const tasks = [
      await addTask(f.companyId, f.userId, "P first", new Date(base - 3000)),
      await addTask(f.companyId, f.userId, "P second", new Date(base - 2000)),
      await addTask(f.companyId, f.userId, "P third", new Date(base - 1000)),
    ];
    await addTask(f.companyId, otherUserId, "K only", new Date(base));
    return { ...f, otherUserId, reader, tasks };
  }

  type Fixture = Awaited<ReturnType<typeof seedCompany>>;

  function appFor(actor: Express.Request["actor"] | null, userId: string | null = null) {
    const app = express();
    app.use(express.json());
    if (actor) app.use((req, _res, next) => { req.actor = actor; next(); });
    else app.use(actorMiddleware(ctx.db, {
      deploymentMode: "authenticated",
      resolveSession: async () => userId ? {
        session: { id: `session-${userId}`, userId },
        user: { id: userId, name: "Inbox viewer", email: `${userId}@example.test` },
      } : null,
    }));
    app.use("/api", issueRoutes(ctx.db, {} as never, {}));
    app.use("/api", agentRoutes(ctx.db));
    app.use("/api", agentPermissionGrantRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }

  const agentActor = (f: Fixture, agentId: string) =>
    ({ type: "agent" as const, agentId, companyId: f.companyId, source: "agent_key" as const });

  const ids = (rows: CompactIssue[]) => rows.map((row) => row.id);

  const personsOwnInbox = async (f: Fixture, userId: string) =>
    (await request(appFor(null, userId)).get(`/api/companies/${f.companyId}/inbox/mine`).expect(200)).body;

  it("RED 1: an agent holding the grant reads P's inbox: the same items in the same order as P's own", async () => {
    const f = await seedCompany();
    const own = await personsOwnInbox(f, f.userId);
    expect(ids(own.issues)).toEqual([f.tasks[2]!.id, f.tasks[1]!.id, f.tasks[0]!.id]);

    const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);

    expect(res.headers["cache-control"]).toContain("no-store");
    expect(res.body.userId).toBe(f.userId);
    expect(ids(res.body.issues)).toEqual(ids(own.issues));
    expect(ids(res.body.contextIssues)).toEqual(ids(own.contextIssues));
  });

  it("RED 2: the same agent reads K's inbox, with K's items and none of P's", async () => {
    const f = await seedCompany();
    const own = await personsOwnInbox(f, f.otherUserId);
    expect(ids(own.issues).length).toBe(1);

    const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.otherUserId}`).expect(200);

    expect(res.body.userId).toBe(f.otherUserId);
    expect(ids(res.body.issues)).toEqual(ids(own.issues));
    expect(JSON.stringify(res.body)).not.toContain("P first");
  });

  it("RED 3: an agent without the grant is refused", async () => {
    const f = await seedCompany();
    const other = await addReader(f.companyId, {}, false);

    const res = await request(appFor(agentActor(f, other.id))).get(`/api/agents/me/inboxes/${f.userId}`);

    expect(res.status).toBe(403);
    expect(JSON.stringify(res.body)).not.toContain("P first");
  });

  it("RED 4: a low-trust run of a granted agent is refused", async () => {
    const f = await seedCompany();
    const lowTrust = await addReader(f.companyId, {
      permissions: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        authorizationPolicy: { trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, rootIssueId: f.tasks[0]!.id } },
      },
    });

    const res = await request(appFor(agentActor(f, lowTrust.id))).get(`/api/agents/me/inboxes/${f.userId}`);

    expect(res.status).toBe(403);
    expect(JSON.stringify(res.body)).not.toContain("P first");
  });

  it("RED 5: a person who is not a member of the company is refused, and so is an unknown id", async () => {
    const f = await seedCompany();
    const [foreign] = await ctx.db.insert(companies).values({
      name: `Foreign ${randomUUID()}`, issuePrefix: `F${randomUUID().replaceAll("-", "").slice(0, 6).toUpperCase()}`,
    }).returning();
    const outsider = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({
      id: outsider, name: "Outsider", email: `${outsider}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await ctx.db.insert(companyMemberships).values({
      companyId: foreign!.id, principalType: "user", principalId: outsider, status: "active", membershipRole: "owner", updatedAt: new Date(),
    });
    await addTask(foreign!.id, outsider, "OUTSIDER_TASK", new Date());

    for (const target of [outsider, `user-${randomUUID()}`]) {
      const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${target}`);
      expect([403, 404]).toContain(res.status);
      expect(JSON.stringify(res.body)).not.toContain("OUTSIDER_TASK");
    }
  });

  it("RED 6: nothing writes through the new action: only a GET carries inbox:read, and no write verb answers on the route", async () => {
    const f = await seedCompany();
    for (const verb of ["post", "put", "patch", "delete"] as const) {
      const res = await request(appFor(agentActor(f, f.reader.id)))[verb](`/api/agents/me/inboxes/${f.userId}`).send({});
      expect(res.status, verb).toBeGreaterThanOrEqual(400);
    }
    const routesDir = path.resolve(import.meta.dirname, "../routes");
    const uses: Array<{ file: string; verb: string }> = [];
    for (const file of readdirSync(routesDir).filter((name) => name.endsWith(".ts"))) {
      const source = readFileSync(path.join(routesDir, file), "utf8");
      let at = source.indexOf('"inbox:read"');
      while (at !== -1) {
        const registrations = [...source.slice(0, at).matchAll(/router\.(get|post|put|patch|delete)\(/g)];
        uses.push({ file, verb: registrations.at(-1)?.[1] ?? "none" });
        at = source.indexOf('"inbox:read"', at + 1);
      }
    }
    expect(uses.length).toBeGreaterThan(0);
    expect(uses.filter((use) => use.verb !== "get")).toEqual([]);
  });

  it("a grant scoped to one person opens that person's inbox only", async () => {
    const f = await seedCompany();
    const other = await addReader(f.companyId, {}, { userId: f.userId });

    await request(appFor(agentActor(f, other.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);
    const denied = await request(appFor(agentActor(f, other.id))).get(`/api/agents/me/inboxes/${f.otherUserId}`);

    expect(denied.status).toBe(403);
  });

  it("a person's main agent without the grant is refused: the main-agent marker decides nothing", async () => {
    const f = await seedCompany();
    const main = await addReader(f.companyId, {}, false);
    await ctx.db.insert(userCompanyPreferences).values({
      companyId: f.companyId, userId: f.userId, primaryAgentId: main.id, primaryAgentInitialized: true,
    });

    const res = await request(appFor(agentActor(f, main.id))).get(`/api/agents/me/inboxes/${f.userId}`);

    expect(res.status).toBe(403);
  });

  it("the grant-management route accepts inbox:read; the grant opens the inbox and revoking it closes it", async () => {
    const f = await seedCompany();
    const target = await addReader(f.companyId, {}, false);
    const reader = appFor(agentActor(f, target.id));
    expect((await request(reader).get(`/api/agents/me/inboxes/${f.userId}`)).status).toBe(403);

    const granted = await request(appFor(f.actor)).patch(`/api/agents/${target.id}/permission-grants`)
      .send({ permissionKey: "inbox:read", enabled: true });
    expect(granted.status, granted.text).toBe(200);
    expect(granted.body).toEqual({ agentId: target.id, companyId: f.companyId, permissionKey: "inbox:read", enabled: true });
    expect((await request(reader).get(`/api/agents/me/inboxes/${f.userId}`)).status).toBe(200);

    const revoked = await request(appFor(f.actor)).patch(`/api/agents/${target.id}/permission-grants`)
      .send({ permissionKey: "inbox:read", enabled: false });
    expect(revoked.status, revoked.text).toBe(200);
    expect((await request(reader).get(`/api/agents/me/inboxes/${f.userId}`)).status).toBe(403);
  });

  it("a read writes exactly one audit row: whose inbox, by which agent, how many items, and no contents", async () => {
    const f = await seedCompany();
    const rows = () => ctx.db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId), eq(activityLog.action, "inbox.read_by_agent")));
    expect(await rows()).toEqual([]);

    const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);

    const logged = await rows();
    expect(logged).toHaveLength(1);
    expect(logged[0]).toMatchObject({
      actorType: "agent", actorId: f.reader.id, agentId: f.reader.id, entityType: "user", entityId: f.userId,
      details: { itemCount: res.body.issues.length },
    });
    expect(res.body.issues.length).toBe(3);
    expect(JSON.stringify(logged[0])).not.toContain("P first");

    await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.otherUserId}`).expect(200);
    expect(await rows()).toHaveLength(2);
  });

  it("a refused read writes no audit row", async () => {
    const f = await seedCompany();
    const other = await addReader(f.companyId, {}, false);

    await request(appFor(agentActor(f, other.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(403);

    expect(await ctx.db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId), eq(activityLog.action, "inbox.read_by_agent")))).toEqual([]);
  });

  it("the response carries nothing from another person's private task", async () => {
    const f = await seedCompany();
    const hiddenId = randomUUID();
    await ctx.db.insert(issues).values({
      id: hiddenId, companyId: f.companyId, title: "K_PRIVATE", status: "todo", createdByUserId: f.otherUserId,
      assigneeUserId: f.otherUserId, visibility: "private", privacyRootIssueId: hiddenId, responsibleUserId: f.otherUserId,
    });

    const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);

    expect(JSON.stringify(res.body)).not.toContain("K_PRIVATE");
  });
});

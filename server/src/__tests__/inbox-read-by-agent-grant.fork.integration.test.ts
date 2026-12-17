// Fork-only suite: an agent holding the inbox:read permission reads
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
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRuns,
  instanceUserRoles,
  issueRecoveryActions,
  issueComments,
  issues,
  principalPermissionGrants,
  userCompanyPreferences,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET, type CompactIssue } from "@paperclipai/shared";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { accessService } from "../services/access.js";
import { agentJoinGrantsFromDefaults } from "../services/invite-grants.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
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

  it("a paused agent holding the grant is refused at read time; resumed, it reads again with the same grant", async () => {
    const f = await seedCompany();
    await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);
    for (const status of ["paused", "pending_approval", "terminated"] as const) {
      await ctx.db.update(agents).set({ status }).where(eq(agents.id, f.reader.id));
      const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`);
      expect(res.status, status).toBe(403);
      expect(JSON.stringify(res.body), status).not.toContain("P first");
    }
    expect(await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, f.reader.id), eq(principalPermissionGrants.permissionKey, "inbox:read")))).toHaveLength(1);
    for (const status of ["idle", "active", "running", "error"] as const) {
      await ctx.db.update(agents).set({ status }).where(eq(agents.id, f.reader.id));
      await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);
    }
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

    const granted = await request(appFor(f.actor as Express.Request["actor"])).patch(`/api/agents/${target.id}/permission-grants`)
      .send({ permissionKey: "inbox:read", enabled: true });
    expect(granted.status, granted.text).toBe(200);
    expect(granted.body).toEqual({ agentId: target.id, companyId: f.companyId, permissionKey: "inbox:read", enabled: true });
    expect((await request(reader).get(`/api/agents/me/inboxes/${f.userId}`)).status).toBe(200);

    const revoked = await request(appFor(f.actor as Express.Request["actor"])).patch(`/api/agents/${target.id}/permission-grants`)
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

  // ---- review repair (scope, read-only, denials, membership, cloud parity) ----

  const readRows = (companyId: string, action: string) => ctx.db.select().from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.action, action)));

  it("B2: a stored grant whose scope is not exactly {userId: <member>} covers nobody, not everybody", async () => {
    const f = await seedCompany();
    const malformed: Array<Record<string, unknown>> = [
      { userId: "" }, { userId: "   " }, { userID: f.userId }, { user: f.userId }, { userId: f.userId, extra: true },
      {}, { userId: [f.userId] }, { userId: 7 }, { userIds: [f.userId] }, { projectId: randomUUID() },
    ];
    for (const scope of malformed) {
      const reader = await addReader(f.companyId, {}, scope);
      for (const target of [f.userId, f.otherUserId]) {
        const res = await request(appFor(agentActor(f, reader.id))).get(`/api/agents/me/inboxes/${target}`);
        expect(res.status, JSON.stringify(scope)).toBe(403);
      }
    }
  });

  it("B2: a grant scoped to a person who is no longer an active member covers nobody", async () => {
    const f = await seedCompany();
    const reader = await addReader(f.companyId, {}, { userId: f.otherUserId });
    await request(appFor(agentActor(f, reader.id))).get(`/api/agents/me/inboxes/${f.otherUserId}`).expect(200);
    await ctx.db.update(companyMemberships).set({ status: "suspended" }).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.otherUserId)));

    expect((await request(appFor(agentActor(f, reader.id))).get(`/api/agents/me/inboxes/${f.otherUserId}`)).status).toBe(403);
  });

  it("B2: ingestion refuses a malformed or non-member inbox:read scope and stores nothing", async () => {
    const f = await seedCompany();
    const access = accessService(ctx.db);
    const target = await addReader(f.companyId, {}, false);
    const stored = () => ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, target.id), eq(principalPermissionGrants.permissionKey, "inbox:read")));
    const bad: Array<Record<string, unknown>> = [{ userId: "" }, { userID: f.userId }, { userId: f.userId, extra: 1 }, {}, { userId: `user-${randomUUID()}` }];
    for (const scope of bad) {
      await expect(access.setPrincipalPermission(f.companyId, "agent", target.id, "inbox:read", true, f.userId, scope), JSON.stringify(scope))
        .rejects.toMatchObject({ status: 422 });
      await expect(access.setPrincipalGrants(f.companyId, "agent", target.id, [{ permissionKey: "inbox:read", scope }], f.userId), JSON.stringify(scope))
        .rejects.toMatchObject({ status: 422 });
    }
    expect(await stored()).toEqual([]);

    await access.setPrincipalPermission(f.companyId, "agent", target.id, "inbox:read", true, f.userId, { userId: f.userId });
    expect(await stored()).toEqual([expect.objectContaining({ scope: { userId: f.userId } })]);
    // Widening a {userId} grant is a 409 (see the writers suite); revoke it first.
    await access.setPrincipalGrants(f.companyId, "agent", target.id, [], f.userId);
    await access.setPrincipalGrants(f.companyId, "agent", target.id, [{ permissionKey: "inbox:read", scope: null }], f.userId);
    expect(await stored()).toEqual([expect.objectContaining({ scope: null })]);
  });

  it("B2: invite defaults drop a malformed inbox:read scope instead of widening it", () => {
    const defaults = { agent: { grants: [
      { permissionKey: "inbox:read", scope: { userID: "x" } },
      { permissionKey: "inbox:read", scope: { userId: "" } },
      { permissionKey: "tasks:assign", scope: null },
    ] } };
    const grants = agentJoinGrantsFromDefaults(defaults, randomUUID());
    expect(grants.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([]);
    expect(grants.map((grant) => grant.permissionKey)).toContain("tasks:assign");
  });

  it("B2: enabling the grant again never widens a scoped one: 409 and the scope is unchanged", async () => {
    const f = await seedCompany();
    const target = await addReader(f.companyId, {}, { userId: f.userId });

    const res = await request(appFor(f.actor as Express.Request["actor"])).patch(`/api/agents/${target.id}/permission-grants`)
      .send({ permissionKey: "inbox:read", enabled: true });

    expect(res.status).toBe(409);
    expect(await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, target.id), eq(principalPermissionGrants.permissionKey, "inbox:read"))))
      .toEqual([expect.objectContaining({ scope: { userId: f.userId } })]);
  });

  it("(a) a hiring manager agent cannot grant inbox:read to its report, even holding it unscoped", async () => {
    const f = await seedCompany();
    const manager = f.reader;
    const report = await addReader(f.companyId, { reportsTo: manager.id }, false);
    await ctx.db.insert(activityLog).values({
      companyId: f.companyId, actorType: "agent", actorId: manager.id, agentId: manager.id, action: "agent.hire_created",
      entityType: "agent", entityId: report.id, details: {},
    });

    const res = await request(appFor(agentActor(f, manager.id))).patch(`/api/agents/${report.id}/permission-grants`)
      .send({ permissionKey: "inbox:read", enabled: true });

    expect(res.status, res.text).toBe(403);
    expect(await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, report.id), eq(principalPermissionGrants.permissionKey, "inbox:read")))).toEqual([]);
  });

  /** Row content hash per table, so any write anywhere shows. activity_log is read separately. */
  async function snapshotDatabase() {
    const tables = await ctx.db.execute<{ table_name: string }>(sql`
      select table_name from information_schema.tables
      where table_schema = 'public' and table_type = 'BASE TABLE' and table_name <> 'activity_log' order by table_name`);
    const out: Record<string, string> = {};
    for (const { table_name } of tables) {
      const rows = await ctx.db.execute<{ h: string }>(sql.raw(
        `select coalesce(md5(string_agg(t::text, '|' order by t::text)), '') as h from "${table_name}" t`));
      out[table_name] = rows[0]!.h;
    }
    return out;
  }

  it("B1: a delegated read writes nothing: stale recovery, read state and cursors stay byte-unchanged", async () => {
    const f = await seedCompany();
    const done = await addTask(f.companyId, f.userId, "Finished with recovery", new Date());
    await ctx.db.update(issues).set({ status: "done", assigneeAgentId: f.reader.id }).where(eq(issues.id, done.id));
    const action = await issueRecoveryActionService(ctx.db).upsertSourceScoped({
      companyId: f.companyId, sourceIssueId: done.id, kind: "issue_graph_liveness", ownerType: "agent", ownerAgentId: f.reader.id,
      cause: "issue_graph_liveness", fingerprint: "inbox-read-no-write", evidence: { latestIssueStatus: "in_progress" },
      nextAction: "Restore a live execution path.", wakePolicy: { type: "manual" },
    });
    await ctx.db.update(issues).set({ status: "done" }).where(eq(issues.id, done.id));
    await ctx.db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.reader.id, issueId: done.id, status: "failed", responsibleUserId: f.userId,
      contextSnapshot: { issueId: done.id },
    });
    const before = await snapshotDatabase();
    const activityBefore = (await ctx.db.select({ id: activityLog.id }).from(activityLog)).map((row) => row.id).sort();

    const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);

    expect(JSON.stringify(res.body)).toContain(done.id);
    const [row] = await ctx.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id));
    expect(row).toMatchObject({ status: "active", resolvedAt: null });
    expect(await snapshotDatabase()).toEqual(before);
    const activityAfter = await ctx.db.select().from(activityLog);
    expect(activityAfter.filter((entry) => !activityBefore.includes(entry.id)).map((entry) => entry.action))
      .toEqual(["inbox.read_by_agent"]);
    // The same stale action is omitted from the projection, as the person's own read would omit it.
    const shown = res.body.contextIssues.find((issue: { id: string }) => issue.id === done.id);
    expect(shown?.activeRecoveryAction ?? null).toBeNull();
  });

  it("(b) a refused read writes one inbox.read_by_agent_denied row with the reason and no contents", async () => {
    const f = await seedCompany();
    const other = await addReader(f.companyId, {}, false);
    const before = (await readRows(f.companyId, "inbox.read_by_agent")).length;

    await request(appFor(agentActor(f, other.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(403);

    const denied = await readRows(f.companyId, "inbox.read_by_agent_denied");
    expect(denied).toHaveLength(1);
    expect(denied[0]).toMatchObject({ actorType: "agent", actorId: other.id, entityType: "user", entityId: f.userId });
    expect(denied[0]!.details).toMatchObject({ reason: "deny_missing_grant" });
    expect(JSON.stringify(denied[0])).not.toContain("P first");
    expect((await readRows(f.companyId, "inbox.read_by_agent")).length).toBe(before);
  });

  it("(b2) a granted reader whose responsible person is suspended is refused with one denial row, and nothing else changes", async () => {
    const f = await seedCompany();
    const responsible = await addUser(f.companyId, "Responsible");
    const memberships: Array<[string, NonNullable<Express.Request["actor"]["onBehalfOfMemberships"]>]> = [
      ["suspended", [{ companyId: f.companyId, membershipRole: "operator", status: "suspended" }]],
      ["no membership", []],
    ];
    for (const [label, onBehalfOfMemberships] of memberships) {
      const before = await snapshotDatabase();
      const rowsBefore = (await ctx.db.select().from(activityLog)).map((row) => row.id);
      const actor = { ...agentActor(f, f.reader.id), onBehalfOfUserId: responsible, onBehalfOfMemberships };

      const res = await request(appFor(actor)).get(`/api/agents/me/inboxes/${f.userId}`);

      expect(res.status, label).toBe(403);
      expect(JSON.stringify(res.body), label).not.toContain("P first");
      const added = (await ctx.db.select().from(activityLog)).filter((row) => !rowsBefore.includes(row.id));
      expect(added.map((row) => row.action), label).toEqual(["inbox.read_by_agent_denied"]);
      expect(added[0], label).toMatchObject({ actorType: "agent", actorId: f.reader.id, entityType: "user", entityId: f.userId });
      expect(added[0]!.details, label).toMatchObject({ reason: "responsible_user_unavailable" }); // the code of the refusal, lower-cased
      expect(await snapshotDatabase(), `${label}: no other table changed`).toEqual(before);
    }
  });

  it("(b3) a denial row never carries the requested path text: the person's id if they belong to the company, else a fixed token", async () => {
    const f = await seedCompany();
    const other = await addReader(f.companyId, {}, false);
    const stranger = randomUUID(); // a well-formed id of nobody in this company
    const probes = ["<script>alert(1)</script>", "Person P's inbox\n[click](https://x.test)", "x".repeat(300), stranger];
    for (const probe of probes) {
      const seen = new Set((await readRows(f.companyId, "inbox.read_by_agent_denied")).map((row) => row.id));
      const res = await request(appFor(agentActor(f, other.id))).get(`/api/agents/me/inboxes/${encodeURIComponent(probe)}`);
      expect(res.status, probe.slice(0, 20)).toBe(403);
      const added = (await readRows(f.companyId, "inbox.read_by_agent_denied")).filter((row) => !seen.has(row.id));
      expect(added, probe.slice(0, 20)).toHaveLength(1);
      expect(JSON.stringify(added[0]), probe.slice(0, 20)).not.toContain(probe.slice(0, 12));
      expect(added[0]!.entityId, probe.slice(0, 20)).toBe("unresolved_user");
    }
    // A person of this company keeps their id in the row.
    const seen = new Set((await readRows(f.companyId, "inbox.read_by_agent_denied")).map((row) => row.id));
    await request(appFor(agentActor(f, other.id))).get(`/api/agents/me/inboxes/${f.otherUserId}`).expect(403);
    const added = (await readRows(f.companyId, "inbox.read_by_agent_denied")).filter((row) => !seen.has(row.id));
    expect(added.map((row) => row.entityId)).toEqual([f.otherUserId]);
  });

  it("(c) an agent whose company membership is not active is refused even with the grant", async () => {
    const f = await seedCompany();
    const reader = await addReader(f.companyId);
    await ctx.db.update(companyMemberships).set({ status: "suspended" }).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, reader.id)));
    expect((await request(appFor(agentActor(f, reader.id))).get(`/api/agents/me/inboxes/${f.userId}`)).status).toBe(403);

    const stray = await addAgent(f.companyId);
    await ctx.db.insert(principalPermissionGrants).values({
      companyId: f.companyId, principalType: "agent", principalId: stray.id, permissionKey: "inbox:read", scope: null });
    expect((await request(appFor(agentActor(f, stray.id))).get(`/api/agents/me/inboxes/${f.userId}`)).status).toBe(403);
  });

  async function adminWithHiddenTask() {
    const f = await seedCompany();
    await ctx.db.insert(instanceUserRoles).values({ userId: f.userId, role: "instance_admin" });
    const hiddenId = randomUUID();
    await ctx.db.insert(issues).values({
      id: hiddenId, companyId: f.companyId, title: "ADMIN_ONLY_VISIBLE", status: "todo", createdByUserId: f.otherUserId,
      visibility: "private", privacyRootIssueId: hiddenId, responsibleUserId: f.otherUserId, updatedAt: new Date(),
    });
    // The admin touched it (a comment), so it is a Mine candidate; only admin rights let the admin read it.
    await ctx.db.insert(issueComments).values({ companyId: f.companyId, issueId: hiddenId, authorUserId: f.userId, body: "noted" });
    return { f, hiddenId };
  }

  it("(d) control: without admin rights the same person's own inbox does not show the task", async () => {
    const { f, hiddenId } = await adminWithHiddenTask();
    await ctx.db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, f.userId));

    expect(ids((await personsOwnInbox(f, f.userId)).issues)).not.toContain(hiddenId);
    const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);
    expect(ids(res.body.issues)).not.toContain(hiddenId);
  });

  it("(d) an instance admin's inbox read through an agent matches the admin's own read", async () => {
    const { f, hiddenId } = await adminWithHiddenTask();
    const own = await personsOwnInbox(f, f.userId);

    const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);

    expect(ids(own.issues)).toContain(hiddenId);
    expect(ids(res.body.issues)).toEqual(ids(own.issues));
  });

  it("(d) on a cloud-managed instance the delegated view never carries admin elevation", async () => {
    const { f, hiddenId } = await adminWithHiddenTask();
    const previous = process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN;
    process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN = "test-cloud-token";
    try {
      const res = await request(appFor(agentActor(f, f.reader.id))).get(`/api/agents/me/inboxes/${f.userId}`).expect(200);
      expect(ids(res.body.issues)).not.toContain(hiddenId);
      expect(JSON.stringify(res.body)).not.toContain("ADMIN_ONLY_VISIBLE");
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN; else process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN = previous;
    }
  });
});

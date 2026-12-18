// Fork-only suite: every writer of an inbox:read grant. The grant lets an agent read other people's
// inboxes, so (1) the RAW scope is checked before any normalization and "everyone" must be an explicit
// null, (2) no writer widens an existing narrower grant, and (3) it is conferred ONLY by a person with
// permission management through the permission-grants route: invitation defaults (any creator, plugins
// included) and package imports never carry it, they drop it with a visible warning and a logged reason.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companyMemberships,
  invites,
  joinRequests,
  principalPermissionGrants,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { accessRoutes } from "../routes/access.js";
import { companyRoutes } from "../routes/companies.js";
import { accessService } from "../services/access.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { AGENT_CHAT_DIRECTIVE } from "../services/agent-conversations.js";
import { agentJoinGrantsFromDefaults, humanJoinGrantsFromDefaults } from "../services/invite-grants.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("inbox:read grant writers (fork)", () => {
  const ctx = useEmbeddedPostgres("inbox-read-grant-writers-");

  async function addUser(companyId: string, role: "owner" | "operator" | "viewer" = "operator") {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({
      id: userId, name: "Member", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: role, updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, { companyId, principalId: userId, membershipRole: role, grantedByUserId: null });
    return userId;
  }

  async function addAgent(companyId: string, values: Partial<typeof agents.$inferInsert> = {}) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: `Agent ${randomUUID()}`, adapterType: "process", status: "idle", ...values,
    }).returning();
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member", updatedAt: new Date(),
    });
    return agent!;
  }

  async function seed() {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Grant writers");
    await ctx.db.insert(authUsers).values({
      id: f.userId, name: "Owner", email: `${f.userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    const memberUserId = await addUser(f.companyId);
    const target = await addAgent(f.companyId);
    return { ...f, memberUserId, target };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  const inboxGrants = (agentId: string) => ctx.db.select().from(principalPermissionGrants).where(and(
    eq(principalPermissionGrants.principalId, agentId), eq(principalPermissionGrants.permissionKey, "inbox:read")));

  const putGrantFor = (f: Fixture, agentId: string, scope: unknown) => ctx.db.insert(principalPermissionGrants).values({
    companyId: f.companyId, principalType: "agent", principalId: agentId, permissionKey: "inbox:read", scope: scope as never,
  });
  const putGrant = (f: Fixture, scope: unknown) => ctx.db.insert(principalPermissionGrants).values({
    companyId: f.companyId, principalType: "agent", principalId: f.target.id, permissionKey: "inbox:read", scope: scope as never,
  });

  // ---- (1) raw scope, explicit null ----

  it("an absent scope is not 'everyone': the setters refuse it, an explicit null is accepted", async () => {
    const f = await seed();
    const access = accessService(ctx.db);
    await expect(access.setPrincipalPermission(f.companyId, "agent", f.target.id, "inbox:read", true, f.userId, undefined))
      .rejects.toMatchObject({ status: 422 });
    await expect(access.setPrincipalGrants(f.companyId, "agent", f.target.id, [{ permissionKey: "inbox:read" }], f.userId))
      .rejects.toMatchObject({ status: 422 });
    expect(await inboxGrants(f.target.id)).toEqual([]);

    await access.setPrincipalGrants(f.companyId, "agent", f.target.id, [{ permissionKey: "inbox:read", scope: null }], f.userId);
    expect(await inboxGrants(f.target.id)).toEqual([expect.objectContaining({ scope: null })]);
  });

  // ---- (1) no writer widens a narrower grant ----

  it("no setter widens an existing {userId} grant: 409 and the grant is unchanged", async () => {
    const f = await seed();
    const access = accessService(ctx.db);
    await putGrant(f, { userId: f.memberUserId });
    const [membership] = await ctx.db.select().from(companyMemberships).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.target.id)));
    const unchanged = async () => expect(await inboxGrants(f.target.id)).toEqual([expect.objectContaining({ scope: { userId: f.memberUserId } })]);

    await expect(access.setPrincipalPermission(f.companyId, "agent", f.target.id, "inbox:read", true, f.userId, null)).rejects.toMatchObject({ status: 409 });
    await unchanged();
    await expect(access.setPrincipalGrants(f.companyId, "agent", f.target.id, [{ permissionKey: "inbox:read", scope: null }, { permissionKey: "tasks:assign", scope: null }], f.userId))
      .rejects.toMatchObject({ status: 409 });
    await unchanged();
    await expect(access.setMemberPermissions(f.companyId, membership!.id, [{ permissionKey: "inbox:read", scope: null }], f.userId)).rejects.toMatchObject({ status: 409 });
    await unchanged();
    await expect(access.updateMemberAndPermissions(f.companyId, membership!.id, { grants: [{ permissionKey: "inbox:read", scope: null }] }, f.userId))
      .rejects.toMatchObject({ status: 409 });
    await unchanged();
    // Narrowing, changing the person, or dropping the grant is not widening.
    await access.setPrincipalGrants(f.companyId, "agent", f.target.id, [{ permissionKey: "inbox:read", scope: { userId: f.userId } }], f.userId);
    expect(await inboxGrants(f.target.id)).toEqual([expect.objectContaining({ scope: { userId: f.userId } })]);
    await access.setPrincipalGrants(f.companyId, "agent", f.target.id, [], f.userId);
    expect(await inboxGrants(f.target.id)).toEqual([]);
  });

  // ---- packages never carry inbox:read ----

  const importFiles = (permissionGrants: string) => ({
    "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
    "agents/reader/AGENTS.md": '---\nname: "Imported Reader"\nslug: reader\nkind: agent\nrole: engineer\n---\nInstructions.\n',
    ".paperclip.yaml": `schema: paperclip/v1\nagents:\n  reader:\n    adapter:\n      type: claude_local\n      config: {}\n    permissionGrants:\n${permissionGrants}`,
  });
  const importInput = (f: Fixture, files: Record<string, string>) => ({
    source: { type: "inline" as const, files },
    include: { company: false, agents: true, projects: false, issues: false },
    target: { mode: "existing_company" as const, companyId: f.companyId },
    collisionStrategy: "rename" as const,
  });
  const importedReader = async (f: Fixture) =>
    (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).find((agent) => agent.name.startsWith("Imported Reader"));
  const droppedImportLog = (companyId: string) => ctx.db.select().from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.action, "company.import_inbox_read_dropped")));

  it("a package never carries inbox:read, whoever imports and whatever the scope: dropped, warned, logged, the rest imports", async () => {
    const f = await seed();
    const operator = await addUser(f.companyId, "operator");
    const body = "      - permissionKey: inbox:read\n";
    const entries = [
      `${body}        scope: null\n`,
      `${body}        scope:\n          userId: ${f.memberUserId}\n`,
      `${body}        scope: not-an-object\n`,
      `${body}        scope:\n          - one\n          - two\n`,
      `${body}`,
      `${body}        scope: {}\n`,
      `${body}        scope:\n          userID: someone\n`,
    ];
    const actors: Array<{ label: string; actorUserId: string | null; options: Record<string, unknown> }> = [
      { label: "the owner, who manages permissions", actorUserId: f.userId, options: {} },
      { label: "a person without permission management", actorUserId: operator, options: {} },
      { label: "no person", actorUserId: null, options: {} },
      { label: "an agent actor", actorUserId: f.userId, options: { mode: "agent_safe" as const, sourceCompanyId: f.companyId, actorAgentId: f.target.id, actorAgentCompanyId: f.companyId } },
    ];
    for (const entry of entries) {
      for (const { label, actorUserId, options } of actors) {
        const before = (await droppedImportLog(f.companyId)).length;
        const result = await companyPortabilityService(ctx.db).importBundle(
          importInput(f, importFiles(`${entry}      - permissionKey: tasks:assign\n        scope: null\n`)), actorUserId, options);
        const reader = (await ctx.db.select().from(agents).where(eq(agents.id, result.agents[0]!.id!)))[0]!;
        const tag = `${label} / ${JSON.stringify(entry)}`;
        expect(await inboxGrants(reader.id), tag).toEqual([]);
        expect((await ctx.db.select().from(principalPermissionGrants).where(and(
          eq(principalPermissionGrants.principalId, reader.id), eq(principalPermissionGrants.permissionKey, "tasks:assign")))).length, tag).toBe(1);
        expect(result.warnings.join("\n"), tag).toContain("inbox:read");
        const logged = await droppedImportLog(f.companyId);
        expect(logged.length, tag).toBe(before + 1);
        expect(logged.at(-1)!.details, tag).toMatchObject({ reason: "packages_never_carry_inbox_read" });
      }
    }
  });

  it("export keeps the exact stored scope, null included, but importing that package grants nothing", async () => {
    const f = await seed();
    const unscoped = await addAgent(f.companyId, { name: "Everyone Reader" });
    const scoped = await addAgent(f.companyId, { name: "One Reader" });
    await ctx.db.insert(principalPermissionGrants).values([
      { companyId: f.companyId, principalType: "agent", principalId: unscoped.id, permissionKey: "inbox:read", scope: null },
      { companyId: f.companyId, principalType: "agent", principalId: scoped.id, permissionKey: "inbox:read", scope: { userId: f.memberUserId } },
    ]);
    const service = companyPortabilityService(ctx.db);
    const include = { company: false, agents: true, projects: false, issues: false, skills: false };

    const exported = await service.exportBundle(f.companyId, { include });

    const byName = (name: string) => exported.manifest.agents.find((agent) => agent.name === name)!;
    expect(byName("Everyone Reader").permissionGrants.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([{ permissionKey: "inbox:read", scope: null }]);
    expect(byName("One Reader").permissionGrants.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([{ permissionKey: "inbox:read", scope: { userId: f.memberUserId } }]);

    const files = Object.fromEntries(Object.entries(exported.files).map(([name, entry]) => [name, typeof entry === "string" ? entry : Buffer.from((entry as { data: string }).data, "base64").toString("utf8")]));
    const imported = await service.importBundle({ ...importInput(f, files), include }, f.userId);
    for (const agent of imported.agents) {
      if (agent.action === "created" && agent.id) expect(await inboxGrants(agent.id)).toEqual([]);
    }
    expect(imported.warnings.join("\n")).toContain("inbox:read");
  });

  function companiesApp(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json({ limit: "5mb" }));
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api/companies", companyRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }
  const boardActor = (f: Fixture, userId: string, membershipRole: string): Express.Request["actor"] => ({
    type: "board", source: "session", userId, companyIds: [f.companyId],
    memberships: [{ companyId: f.companyId, membershipRole, status: "active" }], isInstanceAdmin: false,
  });

  it("the board import route drops inbox:read for the owner too, and the answer says so", async () => {
    const f = await seed();
    const grants = "      - permissionKey: inbox:read\n        scope: null\n";
    const body = (name: string) => importInput(f, { ...importFiles(grants), "agents/reader/AGENTS.md": `---\nname: "${name}"\nslug: reader\nkind: agent\nrole: engineer\n---\nInstructions.\n` });

    const res = await request(companiesApp(boardActor(f, f.userId, "owner"))).post("/api/companies/import").send(body("Imported Reader Owner"));

    expect(res.status, res.text).toBeLessThan(300);
    expect(JSON.stringify(res.body.warnings)).toContain("inbox:read");
    const created = (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).find((agent) => agent.name === "Imported Reader Owner");
    expect(created).toBeTruthy();
    expect(await inboxGrants(created!.id)).toEqual([]);
  });

  it("a CEO agent's safe import never confers inbox:read", async () => {
    const f = await seed();
    const ceo = await addAgent(f.companyId, { role: "ceo", name: "The CEO" });
    await ctx.db.insert(principalPermissionGrants).values({ companyId: f.companyId, principalType: "agent", principalId: ceo.id, permissionKey: "agents:create", scope: null });
    const grants = "      - permissionKey: inbox:read\n        scope: null\n";

    const res = await request(companiesApp({ type: "agent", agentId: ceo.id, companyId: f.companyId, source: "agent_key" }))
      .post(`/api/companies/${f.companyId}/imports/apply`).send(importInput(f, importFiles(grants)));

    expect(res.status, res.text).toBeLessThan(300);
    const created = (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).find((agent) => agent.name.startsWith("Imported Reader"));
    expect(created).toBeTruthy();
    expect(await inboxGrants(created!.id)).toEqual([]);
  });

  // ---- invitations never carry inbox:read ----

  const accessApp = (actor: Express.Request["actor"]) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", accessRoutes(ctx.db, { deploymentMode: "authenticated", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [] }));
    app.use(errorHandler);
    return app;
  };
  const inviteBody = (grants: unknown[]) => ({ allowedJoinTypes: "agent", defaultsPayload: { agent: { grants } } });
  const boardActor2 = boardActor;

  it("invite creation drops inbox:read for every creator, with a warning in the answer and a logged reason", async () => {
    const f = await seed();
    const inviter = await addAgent(f.companyId, { role: "ceo", name: "Inviting CEO" });
    await ctx.db.insert(principalPermissionGrants).values({ companyId: f.companyId, principalType: "agent", principalId: inviter.id, permissionKey: "users:invite", scope: null });
    const operator = await addUser(f.companyId, "operator");
    const path = `/api/companies/${f.companyId}/invites`;
    const withRead = inviteBody([{ permissionKey: "inbox:read", scope: null }, { permissionKey: "tasks:assign", scope: null }]);
    const actors = [
      { label: "agent", actor: { type: "agent", agentId: inviter.id, companyId: f.companyId, source: "agent_key" } as Express.Request["actor"] },
      { label: "operator", actor: boardActor2(f, operator, "operator") },
      { label: "owner", actor: boardActor2(f, f.userId, "owner") },
    ];
    for (const { label, actor } of actors) {
      const res = await request(accessApp(actor)).post(path).send(withRead);
      expect(res.status, `${label}: ${res.text}`).toBe(201);
      expect(JSON.stringify(res.body.warnings), label).toContain("inbox:read");
      const [stored] = await ctx.db.select().from(invites).where(eq(invites.id, res.body.id));
      expect(JSON.stringify(stored!.defaultsPayload), label).not.toContain("inbox:read");
      expect(JSON.stringify(stored!.defaultsPayload), label).toContain("tasks:assign");
    }
    expect((await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.action, "invite.inbox_read_grant_dropped")))).length).toBe(3);
  });

  it("invite creation refuses a duplicate permission key before anything is stored", async () => {
    const f = await seed();
    const res = await request(accessApp(boardActor2(f, f.userId, "owner"))).post(`/api/companies/${f.companyId}/invites`)
      .send(inviteBody([{ permissionKey: "tasks:assign", scope: null }, { permissionKey: "tasks:assign", scope: { projectId: randomUUID() } }]));
    expect(res.status, res.text).toBe(422);
    expect(await ctx.db.select().from(invites).where(eq(invites.companyId, f.companyId))).toEqual([]);
  });

  async function pendingAgentJoin(f: Fixture, grants: unknown[], invitedByUserId: string | null = null) {
    const [invite] = await ctx.db.insert(invites).values({
      companyId: f.companyId, inviteType: "company_join", tokenHash: randomUUID(), allowedJoinTypes: "agent",
      expiresAt: new Date(Date.now() + 60_000), defaultsPayload: { agent: { grants } }, invitedByUserId,
    }).returning();
    const [join] = await ctx.db.insert(joinRequests).values({
      companyId: f.companyId, inviteId: invite!.id, requestType: "agent", requestIp: "127.0.0.1", agentName: `Joiner ${randomUUID()}`, adapterType: "process",
    }).returning();
    return { join: join!, invite: invite! };
  }
  const joinedAgents = async (f: Fixture) =>
    (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).filter((agent) => agent.name.startsWith("Joiner"));

  it("invite approval never confers inbox:read: an agent approver, the owner, and an invitation with no recorded inviter alike", async () => {
    const f = await seed();
    await addAgent(f.companyId, { role: "ceo", name: "Company CEO" });
    const approver = await addAgent(f.companyId, { name: "Approving agent" });
    await ctx.db.insert(principalPermissionGrants).values({ companyId: f.companyId, principalType: "agent", principalId: approver.id, permissionKey: "joins:approve", scope: null });
    const read = [{ permissionKey: "inbox:read", scope: null }, { permissionKey: "tasks:assign", scope: null }];
    const approvers = [
      { label: "agent", actor: { type: "agent", agentId: approver.id, companyId: f.companyId, source: "agent_key" } as Express.Request["actor"], invitedBy: null },
      { label: "owner, invitation with no recorded inviter", actor: boardActor2(f, f.userId, "owner"), invitedBy: null },
      { label: "owner, invited by the owner", actor: boardActor2(f, f.userId, "owner"), invitedBy: f.userId },
    ];
    const seen = new Set<string>();
    for (const { label, actor, invitedBy } of approvers) {
      const { join } = await pendingAgentJoin(f, read, invitedBy);
      const res = await request(accessApp(actor)).post(`/api/companies/${f.companyId}/join-requests/${join.id}/approve`).send({});
      expect(res.status, `${label}: ${res.text}`).toBeLessThan(300);
      expect(JSON.stringify(res.body.warnings), label).toContain("inbox:read");
      const hired = (await joinedAgents(f)).find((agent) => !seen.has(agent.id))!;
      seen.add(hired.id);
      expect(await inboxGrants(hired.id), label).toEqual([]);
      expect((await ctx.db.select().from(principalPermissionGrants).where(and(
        eq(principalPermissionGrants.principalId, hired.id), eq(principalPermissionGrants.permissionKey, "tasks:assign")))).length, label).toBe(1);
    }
    expect((await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.action, "invite.inbox_read_grant_dropped")))).length).toBe(3);
  });

  it("invite approval refuses a duplicate permission key before the hire: 422, no agent, still pending, the same on retry", async () => {
    const f = await seed();
    await addAgent(f.companyId, { role: "ceo", name: "Company CEO" });
    const { join } = await pendingAgentJoin(f, [{ permissionKey: "tasks:assign", scope: null }, { permissionKey: "tasks:assign", scope: { projectId: randomUUID() } }]);
    const owner = accessApp(boardActor2(f, f.userId, "owner"));
    const before = await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId));

    for (let attempt = 0; attempt < 3; attempt += 1) {
      const res = await request(owner).post(`/api/companies/${f.companyId}/join-requests/${join.id}/approve`).send({});
      expect(res.status, res.text).toBe(422);
    }

    expect(await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).toHaveLength(before.length);
    expect((await ctx.db.select().from(joinRequests).where(eq(joinRequests.id, join.id)))[0]).toMatchObject({ status: "pending_approval", createdAgentId: null });
  });

  it("invite approval is idempotent: a request that already recorded its hire settles that agent instead of hiring another", async () => {
    const f = await seed();
    await addAgent(f.companyId, { role: "ceo", name: "Company CEO" });
    const { join } = await pendingAgentJoin(f, [{ permissionKey: "tasks:assign", scope: null }]);
    const first = await request(accessApp(boardActor2(f, f.userId, "owner"))).post(`/api/companies/${f.companyId}/join-requests/${join.id}/approve`).send({});
    expect(first.status, first.text).toBeLessThan(300);
    const [hired] = await joinedAgents(f);
    // The first attempt failed after the hire and its record: the request is pending again, the agent kept.
    await ctx.db.update(joinRequests).set({ status: "pending_approval", approvedAt: null, approvedByUserId: null }).where(eq(joinRequests.id, join.id));
    await ctx.db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.principalId, hired!.id));

    const retry = await request(accessApp(boardActor2(f, f.userId, "owner"))).post(`/api/companies/${f.companyId}/join-requests/${join.id}/approve`).send({});

    expect(retry.status, retry.text).toBeLessThan(300);
    expect(await joinedAgents(f)).toHaveLength(1);
    expect((await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, hired!.id), eq(principalPermissionGrants.permissionKey, "tasks:assign")))).length).toBe(1);
  });

  it("a duplicate key in stored invite defaults is refused naming only a known permission, never the stored text", async () => {
    const f = await seed();
    await addAgent(f.companyId, { role: "ceo", name: "Company CEO" });
    const approve = (joinId: string) => request(accessApp(boardActor2(f, f.userId, "owner")))
      .post(`/api/companies/${f.companyId}/join-requests/${joinId}/approve`).send({});

    const odd = await pendingAgentJoin(f, [{ permissionKey: "zz<b>evil</b> [click](https://x.test)", scope: null }, { permissionKey: "zz<b>evil</b> [click](https://x.test)", scope: null }]);
    const unknown = await approve(odd.join.id);
    expect(unknown.status).toBe(422);
    expect(JSON.stringify(unknown.body)).not.toContain("evil");
    expect(JSON.stringify(unknown.body)).not.toContain("x.test");

    const known = await pendingAgentJoin(f, [{ permissionKey: "tasks:assign", scope: null }, { permissionKey: "tasks:assign", scope: null }]);
    const named = await approve(known.join.id);
    expect(named.status).toBe(422);
    expect(JSON.stringify(named.body)).toContain("tasks:assign");
    expect(await joinedAgents(f)).toEqual([]);
  });

  it("two approvers pressing Approve at once hire one agent, and the request keeps that agent's link", async () => {
    const f = await seed();
    await addAgent(f.companyId, { role: "ceo", name: "Company CEO" });
    const { join } = await pendingAgentJoin(f, [{ permissionKey: "tasks:assign", scope: null }]);
    const approve = () => request(accessApp(boardActor2(f, f.userId, "owner")))
      .post(`/api/companies/${f.companyId}/join-requests/${join.id}/approve`).send({});

    const results = await Promise.all([approve(), approve(), approve()]);

    const hired = await joinedAgents(f);
    expect(hired, results.map((res) => res.status).join(",")).toHaveLength(1);
    const [request_] = await ctx.db.select().from(joinRequests).where(eq(joinRequests.id, join.id));
    expect(request_!.status).toBe("approved");
    expect(request_!.createdAgentId).toBe(hired[0]!.id);
    expect(results.filter((res) => res.status < 300)).toHaveLength(1);
    expect(results.filter((res) => res.status === 409)).toHaveLength(2);
    expect((await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, hired[0]!.id), eq(principalPermissionGrants.permissionKey, "tasks:assign")))).length).toBe(1);
  });

  // ---- no re-activation restores a retained inbox:read grant ----

  const canReadInbox = async (f: Fixture, agentId: string, targetUserId: string) => (await accessService(ctx.db).decide({
    actor: { type: "agent", agentId, companyId: f.companyId, source: "agent_key" },
    action: "inbox:read", resource: { type: "company", companyId: f.companyId }, scope: { userId: targetUserId },
  })).allowed;
  const suspend = (f: Fixture, agentId: string) => ctx.db.update(companyMemberships).set({ status: "suspended" }).where(and(
    eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, agentId)));
  const droppedOnReactivation = (companyId: string) => ctx.db.select().from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.action, "agent.inbox_read_grant_dropped_on_reactivation")));

  it("a Replace import over a suspended reader drops the retained inbox:read grant instead of reviving it", async () => {
    const f = await seed();
    // Replace pairs an existing agent with the package's agent by slug: "reader".
    const reader = await addAgent(f.companyId, { name: "reader" });
    await putGrantFor(f, reader.id, null);
    await suspend(f, reader.id);
    expect(await canReadInbox(f, reader.id, f.userId)).toBe(false);
    const grants = "      - permissionKey: tasks:assign\n        scope: null\n";

    const result = await companyPortabilityService(ctx.db).importBundle(
      { ...importInput(f, importFiles(grants)), collisionStrategy: "replace" }, f.userId);

    expect(result.agents.map((agent) => agent.action)).toContain("updated");
    const [membership] = await ctx.db.select().from(companyMemberships).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, reader.id)));
    expect(membership!.status).toBe("active");
    expect(await inboxGrants(reader.id)).toEqual([]);
    expect(await canReadInbox(f, reader.id, f.userId)).toBe(false);
    expect(await droppedOnReactivation(f.companyId)).toEqual([expect.objectContaining({
      entityId: reader.id, details: expect.objectContaining({ reason: "retained_inbox_read_not_restored_on_reactivation" }) })]);
    expect(result.warnings.join("\n")).toContain("inbox:read");
  });

  it("a Replace import carrying inbox:read drops that entry exactly as Create does", async () => {
    const f = await seed();
    // Replace pairs an existing agent with the package's agent by slug: "reader".
    const reader = await addAgent(f.companyId, { name: "reader" });
    const grants = "      - permissionKey: inbox:read\n        scope: null\n      - permissionKey: tasks:assign\n        scope: null\n";

    const result = await companyPortabilityService(ctx.db).importBundle(
      { ...importInput(f, importFiles(grants)), collisionStrategy: "replace" }, f.userId);

    expect(result.agents.map((agent) => agent.action)).toContain("updated");
    expect(await inboxGrants(reader.id)).toEqual([]);
    expect(result.warnings.join("\n")).toContain("inbox:read");
    expect((await ctx.db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId), eq(activityLog.action, "company.import_inbox_read_dropped")))).length).toBe(1);
  });

  it("every membership re-activation path drops a retained inbox:read grant, and an agent that stays active keeps it", async () => {
    const f = await seed();
    const access = accessService(ctx.db);
    const membershipOf = async (agentId: string) => (await ctx.db.select().from(companyMemberships).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, agentId))))[0]!;
    // updateMemberAndPermissions replaces the whole grant set, so while the agent stays active the request
    // names the inbox:read grant it keeps; on re-activation it names nothing.
    const paths: Array<[string, (agentId: string, membershipId: string, stays: boolean) => Promise<unknown>]> = [
      ["ensureMembership", (agentId) => access.ensureMembership(f.companyId, "agent", agentId, "member", "active")],
      ["updateMember", (_agentId, membershipId) => access.updateMember(f.companyId, membershipId, { status: "active" })],
      ["updateMemberAndPermissions", (_agentId, membershipId, stays) => access.updateMemberAndPermissions(f.companyId, membershipId,
        { status: "active", grants: stays ? [{ permissionKey: "inbox:read", scope: null }] : [] }, f.userId)],
    ];
    for (const [label, reactivate] of paths) {
      const reader = await addAgent(f.companyId, { name: `Retained ${label}` });
      await putGrantFor(f, reader.id, null);
      expect(await reactivate(reader.id, (await membershipOf(reader.id)).id, true).then(() => "ok"), `${label}: already active`).toBe("ok");
      expect(await inboxGrants(reader.id), `${label}: stays active, keeps it`).toHaveLength(1);
      await suspend(f, reader.id);
      await reactivate(reader.id, (await membershipOf(reader.id)).id, false);
      expect((await membershipOf(reader.id)).status, label).toBe("active");
      expect(await inboxGrants(reader.id), label).toEqual([]);
      expect(await canReadInbox(f, reader.id, f.userId), label).toBe(false);
    }
    expect((await droppedOnReactivation(f.companyId)).length).toBe(3);
  });

  // ---- plugin grants ----

  it("a plugin cannot set an inbox:read grant, whatever its scope, and its other grants still work", async () => {
    const f = await seed();
    const services = buildHostServices(ctx.db, "plugin-record-id", "grants-extension", {
      forPlugin: () => ({ emit: vi.fn(), subscribe: vi.fn(), clear: vi.fn() }),
    } as never);
    try {
      for (const scope of [undefined, null, {}, { userId: f.memberUserId }, "x"]) {
        await expect(services.authorization.setGrants({
          companyId: f.companyId, principalType: "agent", principalId: f.target.id,
          grants: [{ permissionKey: "inbox:read", scope } as never],
        }), JSON.stringify(scope)).rejects.toThrow(/inbox:read/);
      }
      expect(await inboxGrants(f.target.id)).toEqual([]);
      await services.authorization.setGrants({
        companyId: f.companyId, principalType: "agent", principalId: f.target.id, grants: [{ permissionKey: "tasks:assign" }],
      });
      expect((await ctx.db.select().from(principalPermissionGrants).where(eq(principalPermissionGrants.principalId, f.target.id))).map((row) => row.permissionKey))
        .toEqual(["tasks:assign"]);
    } finally { services.dispose(); }
  });

  it("a plugin-made invitation never carries inbox:read either, and says so", async () => {
    const f = await seed();
    const services = buildHostServices(ctx.db, "plugin-record-id", "invite-extension", {
      forPlugin: () => ({ emit: vi.fn(), subscribe: vi.fn(), clear: vi.fn() }),
    } as never);
    try {
      const created = await services.access.createInvite({
        companyId: f.companyId, allowedJoinTypes: "agent",
        defaultsPayload: { agent: { grants: [{ permissionKey: "inbox:read", scope: null }, { permissionKey: "tasks:assign", scope: null }] } },
      } as never) as { id: string; warnings?: string[] };
      expect(JSON.stringify(created.warnings)).toContain("inbox:read");
      const [stored] = await ctx.db.select().from(invites).where(eq(invites.id, created.id));
      expect(JSON.stringify(stored!.defaultsPayload)).not.toContain("inbox:read");
      expect(JSON.stringify(stored!.defaultsPayload)).toContain("tasks:assign");
    } finally { services.dispose(); }
  });

  // ---- invite defaults, read leniently, and the chat directive ----

  it("invite defaults never yield an inbox:read grant, for an agent or a person, whatever its scope", () => {
    const grants = [{ permissionKey: "inbox:read" }, { permissionKey: "inbox:read", scope: null }, { permissionKey: "inbox:read", scope: { userId: "u" } }];
    const agentGrants = agentJoinGrantsFromDefaults({ agent: { grants } }, randomUUID());
    expect(agentGrants.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([]);
    const human = humanJoinGrantsFromDefaults({ human: { grants: [...grants, { permissionKey: "tasks:assign", scope: null }] } }, "operator");
    expect(human.map((grant) => grant.permissionKey)).not.toContain("inbox:read");
  });

  it("the chat directive sends the agent to the complete snapshot first and keeps the partial list as the fallback", () => {
    expect(AGENT_CHAT_DIRECTIVE).toContain("GET /api/agents/me/inboxes/<their user id>");
    expect(AGENT_CHAT_DIRECTIVE.indexOf("/api/agents/me/inboxes/")).toBeLessThan(AGENT_CHAT_DIRECTIVE.indexOf("/api/agents/me/inbox/mine?userId="));
  });
});

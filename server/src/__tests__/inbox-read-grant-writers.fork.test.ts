// Fork-only suite: every writer of an inbox:read grant. The grant lets an agent read other people's
// inboxes, so (1) the RAW scope is checked before any normalization and "everyone" must be an explicit
// null, (2) no writer widens an existing narrower grant, and (3) only an authorized person confers it,
// on every channel: import, invite creation and invite approval, plugin grants, the hire routes.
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

  // ---- (1) company import and export ----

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
  const agentCount = async (f: Fixture) => (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).length;
  const importedReader = async (f: Fixture) =>
    (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).find((agent) => agent.name.startsWith("Imported Reader"));

  it("a malformed or absent inbox:read scope in a package refuses the whole import before any write", async () => {
    const f = await seed();
    const before = await agentCount(f);
    const bad = [
      "      - permissionKey: inbox:read\n        scope: not-an-object\n",
      "      - permissionKey: inbox:read\n        scope:\n          - one\n          - two\n",
      "      - permissionKey: inbox:read\n        scope: 7\n",
      "      - permissionKey: inbox:read\n",
      "      - permissionKey: inbox:read\n        scope:\n          userID: someone\n",
      "      - permissionKey: inbox:read\n        scope: {}\n",
    ];
    for (const grants of bad) {
      await expect(companyPortabilityService(ctx.db).importBundle(importInput(f, importFiles(grants)), f.userId, { mayConferInboxRead: true }), grants)
        .rejects.toMatchObject({ status: 422 });
    }
    expect(await agentCount(f)).toBe(before);
  });

  it("an authorized import keeps an explicit null and an exact {userId} scope; a non-member's scope is dropped with a warning", async () => {
    const f = await seed();
    const service = () => companyPortabilityService(ctx.db);
    await service().importBundle(importInput(f, importFiles("      - permissionKey: inbox:read\n        scope: null\n")), f.userId);
    expect(await inboxGrants((await importedReader(f))!.id)).toEqual([expect.objectContaining({ scope: null })]);

    const g = await seed();
    await service().importBundle(importInput(g, importFiles(`      - permissionKey: inbox:read\n        scope:\n          userId: ${g.memberUserId}\n`)), g.userId);
    expect(await inboxGrants((await importedReader(g))!.id)).toEqual([expect.objectContaining({ scope: { userId: g.memberUserId } })]);

    const h = await seed();
    const result = await service().importBundle(importInput(h, importFiles("      - permissionKey: inbox:read\n        scope:\n          userId: user-from-another-company\n")), h.userId);
    expect(await inboxGrants((await importedReader(h))!.id)).toEqual([]);
    expect(result.warnings.join("\n")).toContain("inbox:read");
  });

  it("an import that is not an authorized person's grant decision drops inbox:read and says so", async () => {
    const f = await seed();
    const operator = await addUser(f.companyId, "operator");
    const grants = "      - permissionKey: inbox:read\n        scope: null\n      - permissionKey: tasks:assign\n        scope: null\n";
    const cases: Array<{ label: string; actorUserId: string | null; options: Record<string, unknown> }> = [
      { label: "a person without permission management", actorUserId: operator, options: {} },
      { label: "no person at all", actorUserId: null, options: {} },
      // An agent actor never confers it, even when the user id it carries belongs to an owner.
      { label: "an agent actor", actorUserId: f.userId, options: { mode: "agent_safe" as const, sourceCompanyId: f.companyId, actorAgentId: f.target.id, actorAgentCompanyId: f.companyId } },
    ];
    for (const { label, actorUserId, options } of cases) {
      const result = await companyPortabilityService(ctx.db).importBundle(importInput(f, importFiles(grants)), actorUserId, options);
      const reader = (await ctx.db.select().from(agents).where(eq(agents.id, result.agents[0]!.id!)))[0]!;
      expect(await inboxGrants(reader.id), label).toEqual([]);
      expect((await ctx.db.select().from(principalPermissionGrants).where(and(
        eq(principalPermissionGrants.principalId, reader.id), eq(principalPermissionGrants.permissionKey, "tasks:assign")))).length, label).toBe(1);
      expect(result.warnings.join("\n"), label).toContain("inbox:read");
    }
  });

  it("export keeps the exact scope and an unscoped grant stays explicit, so a round trip changes nothing", async () => {
    const f = await seed();
    const unscoped = await addAgent(f.companyId, { name: "Everyone Reader" });
    const scoped = await addAgent(f.companyId, { name: "One Reader" });
    await ctx.db.insert(principalPermissionGrants).values([
      { companyId: f.companyId, principalType: "agent", principalId: unscoped.id, permissionKey: "inbox:read", scope: null },
      { companyId: f.companyId, principalType: "agent", principalId: scoped.id, permissionKey: "inbox:read", scope: { userId: f.memberUserId } },
    ]);
    const service = companyPortabilityService(ctx.db);

    const exported = await service.exportBundle(f.companyId, { include: { company: false, agents: true, projects: false, issues: false, skills: false } });

    const byName = (name: string) => exported.manifest.agents.find((agent) => agent.name === name)!;
    expect(byName("Everyone Reader").permissionGrants.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([{ permissionKey: "inbox:read", scope: null }]);
    expect(byName("One Reader").permissionGrants.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([{ permissionKey: "inbox:read", scope: { userId: f.memberUserId } }]);

    const files = Object.fromEntries(Object.entries(exported.files).map(([name, entry]) => [name, typeof entry === "string" ? entry : Buffer.from((entry as { data: string }).data, "base64").toString("utf8")]));
    const imported = await service.importBundle({ ...importInput(f, files), include: { company: false, agents: true, projects: false, issues: false, skills: false } }, f.userId);
    const grantsOf = async (id: string) => (await inboxGrants(id)).map((row) => row.scope);
    const scopesByImportedName = new Map<string, unknown>();
    for (const agent of imported.agents) {
      if (agent.action !== "created" || !agent.id) continue;
      scopesByImportedName.set(agent.name, await grantsOf(agent.id));
    }
    const everyone = [...scopesByImportedName.entries()].find(([name]) => name.startsWith("Everyone Reader"));
    const one = [...scopesByImportedName.entries()].find(([name]) => name.startsWith("One Reader"));
    expect(everyone?.[1]).toEqual([null]);
    expect(one?.[1]).toEqual([{ userId: f.memberUserId }]);
  });

  // ---- (2) who may confer: the import routes ----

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

  it("the board import route confers inbox:read only for a person who manages permissions", async () => {
    const f = await seed();
    const grants = "      - permissionKey: inbox:read\n        scope: null\n";
    const operator = await addUser(f.companyId, "operator");
    const body = (name: string) => ({ ...importInput(f, { ...importFiles(grants), "agents/reader/AGENTS.md": `---\nname: "${name}"\nslug: reader\nkind: agent\nrole: engineer\n---\nInstructions.\n` }) });

    const denied = await request(companiesApp(boardActor(f, operator, "operator"))).post("/api/companies/import").send(body("Imported Reader Operator"));
    expect(denied.status, denied.text).toBeLessThan(300);
    const operatorsAgent = (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).find((agent) => agent.name === "Imported Reader Operator");
    expect(await inboxGrants(operatorsAgent!.id)).toEqual([]);

    const allowed = await request(companiesApp(boardActor(f, f.userId, "owner"))).post("/api/companies/import").send(body("Imported Reader Owner"));
    expect(allowed.status, allowed.text).toBeLessThan(300);
    const ownersAgent = (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).find((agent) => agent.name === "Imported Reader Owner");
    expect(await inboxGrants(ownersAgent!.id)).toEqual([expect.objectContaining({ scope: null })]);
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

  // ---- (2) who may confer: invites ----

  const accessApp = (actor: Express.Request["actor"]) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", accessRoutes(ctx.db, { deploymentMode: "authenticated", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [] }));
    app.use(errorHandler);
    return app;
  };
  const inviteBody = (grants: unknown[]) => ({ allowedJoinTypes: "agent", defaultsPayload: { agent: { grants } } });

  it("invite creation: an agent principal, or a person without permission management, cannot embed inbox:read", async () => {
    const f = await seed();
    const inviter = await addAgent(f.companyId, { role: "ceo", name: "Inviting CEO" });
    await ctx.db.insert(principalPermissionGrants).values({ companyId: f.companyId, principalType: "agent", principalId: inviter.id, permissionKey: "users:invite", scope: null });
    const operator = await addUser(f.companyId, "operator");
    const path = `/api/companies/${f.companyId}/invites`;
    const withRead = inviteBody([{ permissionKey: "inbox:read", scope: null }]);
    const without = inviteBody([{ permissionKey: "tasks:assign", scope: null }]);

    const asAgent = await request(accessApp({ type: "agent", agentId: inviter.id, companyId: f.companyId, source: "agent_key" })).post(path).send(withRead);
    expect(asAgent.status, asAgent.text).toBe(403);
    expect((await request(accessApp({ type: "agent", agentId: inviter.id, companyId: f.companyId, source: "agent_key" })).post(path).send(without)).status).toBeLessThan(300);
    const asOperator = await request(accessApp(boardActor(f, operator, "operator"))).post(path).send(withRead);
    expect(asOperator.status, asOperator.text).toBe(403);
    const asOwner = await request(accessApp(boardActor(f, f.userId, "owner"))).post(path).send(withRead);
    expect(asOwner.status, asOwner.text).toBeLessThan(300);
  });

  async function pendingAgentJoin(f: Fixture, grants: unknown[]) {
    const [invite] = await ctx.db.insert(invites).values({
      companyId: f.companyId, inviteType: "company_join", tokenHash: randomUUID(), allowedJoinTypes: "agent",
      expiresAt: new Date(Date.now() + 60_000), defaultsPayload: { agent: { grants } },
    }).returning();
    const [join] = await ctx.db.insert(joinRequests).values({
      companyId: f.companyId, inviteId: invite!.id, requestType: "agent", requestIp: "127.0.0.1", agentName: `Joiner ${randomUUID()}`, adapterType: "process",
    }).returning();
    return join!;
  }
  const joinedAgents = async (f: Fixture) =>
    (await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).filter((agent) => agent.name.startsWith("Joiner"));

  it("invite approval: an agent approver drops inbox:read and logs why; a person who manages permissions confers it", async () => {
    const f = await seed();
    await addAgent(f.companyId, { role: "ceo", name: "Company CEO" });
    const approver = await addAgent(f.companyId, { name: "Approving agent" });
    await ctx.db.insert(principalPermissionGrants).values({ companyId: f.companyId, principalType: "agent", principalId: approver.id, permissionKey: "joins:approve", scope: null });
    const read = [{ permissionKey: "inbox:read", scope: null }];

    const byAgent = await pendingAgentJoin(f, read);
    const approvedByAgent = await request(accessApp({ type: "agent", agentId: approver.id, companyId: f.companyId, source: "agent_key" }))
      .post(`/api/companies/${f.companyId}/join-requests/${byAgent.id}/approve`).send({});
    expect(approvedByAgent.status, approvedByAgent.text).toBeLessThan(300);
    const first = (await joinedAgents(f))[0]!;
    expect(await inboxGrants(first.id)).toEqual([]);
    expect(await ctx.db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.action, "invite.inbox_read_grant_dropped"))))
      .toEqual([expect.objectContaining({ details: expect.objectContaining({ reason: expect.any(String) }) })]);

    const byOwner = await pendingAgentJoin(f, read);
    const approvedByOwner = await request(accessApp(boardActor(f, f.userId, "owner"))).post(`/api/companies/${f.companyId}/join-requests/${byOwner.id}/approve`).send({});
    expect(approvedByOwner.status, approvedByOwner.text).toBeLessThan(300);
    const second = (await joinedAgents(f)).find((agent) => agent.id !== first.id)!;
    expect(await inboxGrants(second.id)).toEqual([expect.objectContaining({ scope: null })]);
  });

  it("invite approval with a stale {userId} scope is refused cleanly: no hire, no membership, still pending, the same answer on retry", async () => {
    const f = await seed();
    await addAgent(f.companyId, { role: "ceo", name: "Company CEO" });
    const join = await pendingAgentJoin(f, [{ permissionKey: "inbox:read", scope: { userId: "user-who-left" } }]);
    const owner = accessApp(boardActor(f, f.userId, "owner"));
    const before = await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId));

    for (let attempt = 0; attempt < 3; attempt += 1) {
      const res = await request(owner).post(`/api/companies/${f.companyId}/join-requests/${join.id}/approve`).send({});
      expect(res.status, res.text).toBe(422);
    }

    expect(await ctx.db.select().from(agents).where(eq(agents.companyId, f.companyId))).toHaveLength(before.length);
    expect((await ctx.db.select().from(joinRequests).where(eq(joinRequests.id, join.id)))[0]).toMatchObject({ status: "pending_approval", createdAgentId: null });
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

  // ---- invite defaults, read leniently, and the chat directive ----

  it("invite defaults: an absent scope is dropped, an explicit null kept, and a person never receives inbox:read from defaults", () => {
    const agentGrants = agentJoinGrantsFromDefaults({ agent: { grants: [
      { permissionKey: "inbox:read" },
      { permissionKey: "inbox:read", scope: undefined },
    ] } }, randomUUID());
    expect(agentGrants.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([]);
    const explicit = agentJoinGrantsFromDefaults({ agent: { grants: [{ permissionKey: "inbox:read", scope: null }] } }, randomUUID());
    expect(explicit.filter((grant) => grant.permissionKey === "inbox:read")).toEqual([{ permissionKey: "inbox:read", scope: null }]);
    const human = humanJoinGrantsFromDefaults({ human: { grants: [{ permissionKey: "inbox:read", scope: null }, { permissionKey: "tasks:assign", scope: null }] } }, "operator");
    expect(human.map((grant) => grant.permissionKey)).not.toContain("inbox:read");
  });

  it("the chat directive sends the agent to the complete snapshot first and keeps the partial list as the fallback", () => {
    expect(AGENT_CHAT_DIRECTIVE).toContain("GET /api/agents/me/inboxes/<their user id>");
    expect(AGENT_CHAT_DIRECTIVE.indexOf("/api/agents/me/inboxes/")).toBeLessThan(AGENT_CHAT_DIRECTIVE.indexOf("/api/agents/me/inbox/mine?userId="));
  });
});

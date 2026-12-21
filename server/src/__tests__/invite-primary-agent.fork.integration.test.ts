import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, createDb, instanceUserRoles, invites, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { primaryAgentPolicy } from "../routes/primary-agent-gates.js";
import { accessRoutes } from "../routes/access.js";
import { requestAttribution } from "../lib/request-attribution.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Invite primary agent tests unavailable: ${support.reason}`);

/**
 * An instance admin's invite names the agent hired for the invited person; the person's own acceptance makes it their
 * primary agent, in the same step. Real routes (invites, acceptance, the person's own primary agent read), a real
 * database, signed-in actors. Made-up people only.
 */
(support.supported ? describe : describe.skip)("an invite that names the invited person's primary agent", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  const ADMIN = "root-admin";
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-invite-primary-agent-");
    db = createDb(temp.connectionString);
    await person(ADMIN, "Person Admin");
    await db.insert(instanceUserRoles).values({ userId: ADMIN, role: "instance_admin" }).onConflictDoNothing();
  }, 60_000);
  afterAll(async () => { await temp?.cleanup(); });

  const now = new Date();
  function person(id: string, name: string) {
    return db.insert(authUsers).values({ id, name, email: `${id}@example.test`, createdAt: now, updatedAt: now }).onConflictDoNothing();
  }
  const signedIn = (userId: string, companyIds: string[], extra: Record<string, unknown> = {}): Express.Request["actor"] => ({
    type: "board", source: "session", userId, companyIds,
    memberships: companyIds.map(companyId => ({ companyId, membershipRole: "owner", status: "active" })), ...extra,
  } as Express.Request["actor"]);
  const admin = (companyId: string) => signedIn(ADMIN, [companyId], { isInstanceAdmin: true, memberships: [] });
  // A person who has just signed up: no company yet.
  const newcomer = (userId: string) => signedIn(userId, []);
  const app = (identity: Express.Request["actor"]) => {
    const result = express(); result.use(express.json());
    result.use((req, _res, next) => { req.actor = identity; next(); });
    result.use(requestAttribution());
    result.use("/api", primaryAgentRoutes(db, primaryAgentPolicy(db)));
    result.use("/api", accessRoutes(db, { deploymentMode: "authenticated", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [] }));
    result.use(errorHandler);
    return result;
  };

  async function company(owners: string[] = []) {
    const id = randomUUID();
    await db.insert(companies).values({ id, name: "Invite binds", issuePrefix: `I${id.slice(0, 7)}` });
    for (const owner of owners) {
      await person(owner, `Person ${owner}`);
      await db.insert(companyMemberships).values({ companyId: id, principalType: "user", principalId: owner, status: "active", membershipRole: "owner" });
      await db.insert(principalPermissionGrants).values({ companyId: id, principalType: "user", principalId: owner, permissionKey: "users:invite" });
    }
    return id;
  }
  const hire = async (companyId: string, name: string, extra: Record<string, unknown> = {}) =>
    (await db.insert(agents).values({ companyId, name, adapterType: "process", createdByUserId: ADMIN, ...extra }).returning())[0]!;
  const invite = (identity: Express.Request["actor"], companyId: string, body: Record<string, unknown>) =>
    request(app(identity)).post(`/api/companies/${companyId}/invites`).send({ allowedJoinTypes: "human", humanRole: "operator", ...body });
  const accept = (userId: string, token: string) =>
    request(app(newcomer(userId))).post(`/api/invites/${token}/accept`).send({ requestType: "human" });
  const me = async (userId: string, companyId: string) =>
    (await request(app(signedIn(userId, [companyId]))).get(`/api/companies/${companyId}/primary-agent/me`)).body as
      { primaryAgentId: string | null; initialized: boolean };
  const activity = (companyId: string, action: string) =>
    db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, action)));
  const member = async (companyId: string, userId: string) => (await db.select().from(companyMemberships)
    .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId))))[0]?.status ?? null;
  const newPerson = async (label: string) => { const id = `${label}-${randomUUID().slice(0, 8)}`; await person(id, `Person ${label}`); return id; };

  it("binds the named agent as the person's primary agent when they accept, with an audit row that names the invite", async () => {
    const c = await company();
    const ada = await newPerson("ada");
    const named = await hire(c, "Ada's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(made.status, JSON.stringify(made.body)).toBe(201);

    const accepted = await accept(ada, made.body.token);
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(202);
    expect(await member(c, ada)).toBe("active");
    // The person sees it as their own, as after their own hire: nobody else took a step.
    expect(await me(ada, c)).toMatchObject({ primaryAgentId: named.id, initialized: true });
    expect(accepted.body.primaryAgent).toEqual({ bound: true, agentId: named.id, code: null, message: null });
    expect(made.body.primaryAgentId).toBe(named.id);
    const [entry] = await activity(c, "primary_agent.bound_from_invite");
    expect(entry).toMatchObject({ actorType: "user", actorId: ada, entityType: "user_preference", entityId: ada });
    expect(entry!.details).toEqual({ inviteId: made.body.id, namedByUserId: ADMIN });
    // Like every primary agent record, it names no agent.
    expect(JSON.stringify(entry)).not.toContain(named.id);
    const [created] = await activity(c, "invite.created");
    expect(created!.details).toMatchObject({ namesPrimaryAgent: true });
    expect(JSON.stringify(created)).not.toContain(named.id);
  });

  it("refuses an invite naming an agent of another company, and creates no invite", async () => {
    const c = await company();
    const elsewhere = await company();
    const foreign = await hire(elsewhere, "Someone else's assistant");
    const refused = await invite(admin(c), c, { primaryAgentId: foreign.id });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.details).toMatchObject({ code: "primary_agent_not_in_company" });
    expect(await db.select().from(invites).where(eq(invites.companyId, c))).toHaveLength(0);
  });

  it("refuses an agent that is already someone's primary agent, and leaves that person's binding as it is", async () => {
    const c = await company(["owner-o"]);
    const theirs = await hire(c, "Owner's assistant");
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: "owner-o", primaryAgentId: theirs.id, primaryAgentInitialized: true });
    const refused = await invite(admin(c), c, { primaryAgentId: theirs.id });
    expect(refused.status, JSON.stringify(refused.body)).toBe(409);
    expect(refused.body.details).toMatchObject({ code: "primary_agent_taken" });
    expect(await me("owner-o", c)).toMatchObject({ primaryAgentId: theirs.id });
  });

  it("refuses an agent hired for another person: one named by another open invite, or a person's own hire", async () => {
    const c = await company(["owner-o"]);
    const forBen = await hire(c, "Ben's assistant");
    const first = await invite(admin(c), c, { primaryAgentId: forBen.id });
    expect(first.status, JSON.stringify(first.body)).toBe(201);
    const second = await invite(admin(c), c, { primaryAgentId: forBen.id });
    expect(second.status, JSON.stringify(second.body)).toBe(409);
    expect(second.body.details).toMatchObject({ code: "primary_agent_for_another_person" });
    // Revoked, the first invite no longer holds it.
    expect((await request(app(admin(c))).post(`/api/invites/${first.body.id}/revoke`).send({})).status).toBe(200);
    expect((await invite(admin(c), c, { primaryAgentId: forBen.id })).status).toBe(201);
    // An agent a person who is not an instance admin made is that person's own.
    const ownHire = await hire(c, "Owner's helper", { createdByUserId: "owner-o" });
    const refused = await invite(admin(c), c, { primaryAgentId: ownHire.id });
    expect(refused.status, JSON.stringify(refused.body)).toBe(409);
    expect(refused.body.details).toMatchObject({ code: "primary_agent_not_an_admin_hire" });
  });

  it("refuses everyone but an instance admin, an invite an agent could take, a name inside the defaults, and an unavailable agent", async () => {
    const c = await company(["owner-o"]);
    const named = await hire(c, "Someone's assistant");
    // A company owner may invite, but not choose another person's primary agent.
    const owner = await invite(signedIn("owner-o", [c]), c, { primaryAgentId: named.id });
    expect(owner.status, JSON.stringify(owner.body)).toBe(403);
    expect(owner.body.details).toMatchObject({ reason: "deny_primary_agent_assignment" });
    const both = await invite(admin(c), c, { allowedJoinTypes: "both", primaryAgentId: named.id });
    expect(both.status, JSON.stringify(both.body)).toBe(422);
    expect(both.body.details).toMatchObject({ code: "primary_agent_needs_human_invite" });
    const smuggled = await invite(signedIn("owner-o", [c]), c, { defaultsPayload: { primaryAgentId: named.id } });
    expect(smuggled.status, JSON.stringify(smuggled.body)).toBe(422);
    expect(smuggled.body.details).toMatchObject({ code: "primary_agent_in_defaults" });
    const gone = await hire(c, "Gone", { status: "terminated" });
    const unavailable = await invite(admin(c), c, { primaryAgentId: gone.id });
    expect(unavailable.status, JSON.stringify(unavailable.body)).toBe(422);
    expect(unavailable.body.details).toMatchObject({ code: "primary_agent_unavailable" });
    expect(await db.select().from(invites).where(eq(invites.companyId, c))).toHaveLength(0);
    // An invite without a named agent is as before.
    expect((await invite(signedIn("owner-o", [c]), c, {})).status).toBe(201);
  });

  it("never replaces a primary agent the person already has: the join stands, and the refusal is recorded", async () => {
    const c = await company();
    const cal = await newPerson("cal");
    // Cal was a member before, with an agent of his own; his preference outlived his membership.
    const his = await hire(c, "Cal's own assistant", { createdByUserId: cal });
    await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: cal, status: "archived", membershipRole: "operator" });
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: cal, primaryAgentId: his.id, primaryAgentInitialized: true });
    const forCal = await hire(c, "A new assistant for Cal");
    const made = await invite(admin(c), c, { primaryAgentId: forCal.id });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    const accepted = await accept(cal, made.body.token);
    expect(accepted.status, JSON.stringify(accepted.body)).toBe(202);
    expect(accepted.body.primaryAgent).toMatchObject({ bound: false, agentId: null, code: "person_has_primary_agent" });
    expect(await member(c, cal)).toBe("active");
    expect(await me(cal, c)).toMatchObject({ primaryAgentId: his.id, initialized: true });
    const [refusal] = await activity(c, "primary_agent.invite_binding_refused");
    expect(refusal).toMatchObject({ actorType: "user", actorId: cal, entityId: cal });
    expect(refusal!.details).toEqual({ inviteId: made.body.id, code: "person_has_primary_agent" });
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
  });

  it("binds nothing when the named agent became another person's primary agent or was terminated after the invite", async () => {
    const c = await company(["owner-o"]);
    const [dee, eve] = [await newPerson("dee"), await newPerson("eve")];
    const forDee = await hire(c, "Dee's assistant");
    const forEve = await hire(c, "Eve's assistant");
    const toDee = await invite(admin(c), c, { primaryAgentId: forDee.id });
    const toEve = await invite(admin(c), c, { primaryAgentId: forEve.id });
    // Meanwhile an instance admin makes Dee's assistant the owner's, and Eve's assistant is terminated.
    const set = await request(app(admin(c))).put(`/api/companies/${c}/primary-agents/owner-o`).send({ primaryAgentId: forDee.id });
    expect(set.status, JSON.stringify(set.body)).toBe(200);
    await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, forEve.id));
    const deeAccepted = await accept(dee, toDee.body.token);
    expect(deeAccepted.status, JSON.stringify(deeAccepted.body)).toBe(202);
    expect(deeAccepted.body.primaryAgent).toMatchObject({ bound: false, code: "primary_agent_taken" });
    expect(await me(dee, c)).toMatchObject({ primaryAgentId: null, initialized: false });
    expect(await me("owner-o", c)).toMatchObject({ primaryAgentId: forDee.id });
    const eveAccepted = await accept(eve, toEve.body.token);
    expect(eveAccepted.body.primaryAgent).toMatchObject({ bound: false, code: "primary_agent_unavailable" });
    expect(await me(eve, c)).toMatchObject({ primaryAgentId: null });
    expect(await member(c, dee)).toBe("active");
    expect(await member(c, eve)).toBe("active");
  });
});

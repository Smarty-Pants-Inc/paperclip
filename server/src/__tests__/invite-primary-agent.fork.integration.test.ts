import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentMemberships, agents, authUsers, companies, companyMemberships, createDb, instanceUserRoles, invites, joinRequests, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { primaryAgentPolicy } from "../routes/primary-agent-gates.js";
import { accessRoutes } from "../routes/access.js";
import { requestAttribution } from "../lib/request-attribution.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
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
  /** The person accepts, confirming the agent the invite page showed them (as the page does), when there is one. */
  const accept = (userId: string, token: string, confirmPrimaryAgentId?: string) =>
    request(app(newcomer(userId))).post(`/api/invites/${token}/accept`)
      .send({ requestType: "human", ...(confirmPrimaryAgentId ? { confirmPrimaryAgentId } : {}) });
  /** The invite page's own read, as the token holder sees it before accepting. */
  const summary = (userId: string, token: string) => request(app(newcomer(userId))).get(`/api/invites/${token}`);
  const me = async (userId: string, companyId: string) =>
    (await request(app(signedIn(userId, [companyId]))).get(`/api/companies/${companyId}/primary-agent/me`)).body as
      { primaryAgentId: string | null; initialized: boolean };
  const activity = (companyId: string, action: string) =>
    db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, action)));
  const member = async (companyId: string, userId: string) => (await db.select().from(companyMemberships)
    .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId))))[0]?.status ?? null;
  /** The company's admin archives a member, through the members page's own route. */
  const archive = async (companyId: string, userId: string) => {
    const [row] = await db.select().from(companyMemberships)
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
    const res = await request(app(admin(companyId))).post(`/api/companies/${companyId}/members/${row!.id}/archive`).send({});
    expect(res.status, shown(res)).toBe(200);
  };
  const newPerson = async (label: string) => { const id = `${label}-${randomUUID().slice(0, 8)}`; await person(id, `Person ${label}`); return id; };
  /** A failure names the status and the error only: an invite's answer carries its token, which no output may show. */
  const shown = (res: { status: number; body?: { error?: unknown; details?: unknown } }) =>
    `${res.status} ${JSON.stringify({ error: res.body?.error ?? null, details: res.body?.details ?? null })}`;
  /** The invite's two naming fields only, so a failed comparison never prints the rest of the answer. */
  const naming = (res: { body?: { primaryAgentId?: unknown; primaryAgentNamedByUserId?: unknown } }) =>
    ({ primaryAgentId: res.body?.primaryAgentId, primaryAgentNamedByUserId: res.body?.primaryAgentNamedByUserId });

  it("binds the named agent as the person's primary agent when they accept, with an audit row that names the invite", async () => {
    const c = await company();
    const ada = await newPerson("ada");
    const named = await hire(c, "Ada's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(made.status, shown(made)).toBe(201);

    const accepted = await accept(ada, made.body.token, named.id);
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(await member(c, ada)).toBe("active");
    // The person sees it as their own, as after their own hire: nobody else took a step.
    expect(await me(ada, c)).toMatchObject({ primaryAgentId: named.id, initialized: true });
    expect(accepted.body.primaryAgent).toEqual({ bound: true, agentId: named.id, code: null, message: null });
    expect(naming(made)).toEqual({ primaryAgentId: named.id, primaryAgentNamedByUserId: ADMIN });
    const [entry] = await activity(c, "primary_agent.bound_from_invite");
    expect(entry).toMatchObject({ actorType: "user", actorId: ada, entityType: "user_preference", entityId: ada });
    expect(entry!.details).toEqual({ inviteId: made.body.id, namedByUserId: ADMIN });
    // Like every primary agent record, it names no agent.
    expect(JSON.stringify(entry)).not.toContain(named.id);
    const [created] = await activity(c, "invite.created");
    expect(created!.details).toMatchObject({ namesPrimaryAgent: true });
    expect(JSON.stringify(created)).not.toContain(named.id);
  });

  it("tells the person which agent before they accept, accepts only with that agent confirmed, and tells no one else once used", async () => {
    const c = await company(["owner-o"]);
    const [ivy, jon] = [await newPerson("ivy"), await newPerson("jon")];
    const named = await hire(c, "Ivy's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(made.status, shown(made)).toBe(201);
    // The invite page's read names the agent; a plain invite names none.
    const told = await summary(ivy, made.body.token);
    expect(told.status, shown(told)).toBe(200);
    expect(told.body.primaryAgent).toEqual({ id: named.id, name: "Ivy's assistant" });
    const plain = await invite(signedIn("owner-o", [c]), c, {});
    expect((await summary(jon, plain.body.token)).body.primaryAgent).toBeNull();
    // Without the confirmation, or with another agent, nothing is written: no membership, no binding, the invite stays open.
    for (const confirm of [undefined, randomUUID()]) {
      const refused = await accept(ivy, made.body.token, confirm);
      expect(refused.status, shown(refused)).toBe(409);
      expect(refused.body.details).toMatchObject({ code: "primary_agent_confirmation_required", primaryAgent: { id: named.id, name: "Ivy's assistant" } });
    }
    expect(await member(c, ivy)).toBeNull();
    expect((await db.select().from(invites).where(eq(invites.id, made.body.id)))[0]!.acceptedAt).toBeNull();
    // Confirmed, it binds; a plain invite needs no confirmation.
    const accepted = await accept(ivy, made.body.token, named.id);
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(await me(ivy, c)).toMatchObject({ primaryAgentId: named.id, initialized: true });
    // Once used, the invite tells its agent only to the person who accepted it. Another signed-in account with the
    // old link reads no agent, and its accept is refused (404) before any agent is named, confirmed or not.
    const kim = await newPerson("kim");
    const stranger = await summary(kim, made.body.token);
    expect(stranger.body.primaryAgent ?? null, shown(stranger)).toBeNull();
    for (const confirm of [undefined, named.id]) {
      const replay = await accept(kim, made.body.token, confirm);
      expect(replay.status, shown(replay)).toBe(404);
      expect(JSON.stringify(replay.body).includes(named.id), "a refused replay names no agent").toBe(false);
    }
    expect(await member(c, kim)).toBeNull();
    // A signed-out reader with the old link is in the same position: the read names no agent, and the accept is refused
    // (401) before any agent is named.
    const signedOut = request(app({ type: "none", source: "none" } as Express.Request["actor"]));
    const outside = await signedOut.get(`/api/invites/${made.body.token}`);
    expect(outside.body.primaryAgent ?? null, shown(outside)).toBeNull();
    expect(JSON.stringify(outside.body).includes(named.id), "a signed-out read names no agent").toBe(false);
    for (const confirm of [undefined, named.id]) {
      const refused = await signedOut.post(`/api/invites/${made.body.token}/accept`)
        .send({ requestType: "human", ...(confirm ? { confirmPrimaryAgentId: confirm } : {}) });
      expect(refused.status, shown(refused)).toBe(401);
      expect(JSON.stringify(refused.body).includes(named.id), "a signed-out accept names no agent").toBe(false);
    }
    // The person who accepted still reads it, and can replay the accept: the same agent stays theirs, bound once.
    expect((await summary(ivy, made.body.token)).body.primaryAgent).toEqual({ id: named.id, name: "Ivy's assistant" });
    const replayed = await accept(ivy, made.body.token, named.id);
    expect(replayed.status, shown(replayed)).toBe(202);
    expect(replayed.body.primaryAgent).toEqual({ bound: true, agentId: named.id, code: null, message: null });
    expect(await me(ivy, c)).toMatchObject({ primaryAgentId: named.id, initialized: true });
    expect(await member(c, ivy)).toBe("active");
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
    const joined = await accept(jon, plain.body.token);
    expect(joined.status, shown(joined)).toBe(202);
    expect(joined.body.primaryAgent).toBeUndefined();
  });

  it("refuses an invite naming an agent of another company, and creates no invite", async () => {
    const c = await company();
    const elsewhere = await company();
    const foreign = await hire(elsewhere, "Someone else's assistant");
    const refused = await invite(admin(c), c, { primaryAgentId: foreign.id });
    expect(refused.status, shown(refused)).toBe(422);
    expect(refused.body.details).toMatchObject({ code: "primary_agent_not_in_company" });
    expect(await db.select().from(invites).where(eq(invites.companyId, c))).toHaveLength(0);
  });

  it("refuses an agent that is already someone's primary agent, and leaves that person's binding as it is", async () => {
    const c = await company(["owner-o"]);
    const theirs = await hire(c, "Owner's assistant");
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: "owner-o", primaryAgentId: theirs.id, primaryAgentInitialized: true });
    const refused = await invite(admin(c), c, { primaryAgentId: theirs.id });
    expect(refused.status, shown(refused)).toBe(409);
    expect(refused.body.details).toMatchObject({ code: "primary_agent_taken" });
    expect(await me("owner-o", c)).toMatchObject({ primaryAgentId: theirs.id });
  });

  it("refuses an agent hired for another person: one named by another open invite, or a person's own hire", async () => {
    const c = await company(["owner-o"]);
    const forBen = await hire(c, "Ben's assistant");
    const first = await invite(admin(c), c, { primaryAgentId: forBen.id });
    expect(first.status, shown(first)).toBe(201);
    const second = await invite(admin(c), c, { primaryAgentId: forBen.id });
    expect(second.status, shown(second)).toBe(409);
    expect(second.body.details).toMatchObject({ code: "primary_agent_for_another_person" });
    // Revoked, the first invite no longer holds it.
    expect((await request(app(admin(c))).post(`/api/invites/${first.body.id}/revoke`).send({})).status).toBe(200);
    expect((await invite(admin(c), c, { primaryAgentId: forBen.id })).status).toBe(201);
    // An agent a person who is not an instance admin made is that person's own.
    const ownHire = await hire(c, "Owner's helper", { createdByUserId: "owner-o" });
    const refused = await invite(admin(c), c, { primaryAgentId: ownHire.id });
    expect(refused.status, shown(refused)).toBe(409);
    expect(refused.body.details).toMatchObject({ code: "primary_agent_not_an_admin_hire" });
  });

  it("refuses everyone but an instance admin, an invite an agent could take, and an unavailable agent", async () => {
    const c = await company(["owner-o"]);
    const named = await hire(c, "Someone's assistant");
    // A company owner may invite, but not choose another person's primary agent.
    const owner = await invite(signedIn("owner-o", [c]), c, { primaryAgentId: named.id });
    expect(owner.status, shown(owner)).toBe(403);
    expect(owner.body.details).toMatchObject({ reason: "deny_primary_agent_assignment" });
    const both = await invite(admin(c), c, { allowedJoinTypes: "both", primaryAgentId: named.id });
    expect(both.status, shown(both)).toBe(422);
    expect(both.body.details).toMatchObject({ code: "primary_agent_needs_human_invite" });
    const gone = await hire(c, "Gone", { status: "terminated" });
    const unavailable = await invite(admin(c), c, { primaryAgentId: gone.id });
    expect(unavailable.status, shown(unavailable)).toBe(422);
    expect(unavailable.body.details).toMatchObject({ code: "primary_agent_unavailable" });
    expect(await db.select().from(invites).where(eq(invites.companyId, c))).toHaveLength(0);
    // An invite without a named agent is as before.
    expect((await invite(signedIn("owner-o", [c]), c, {})).status).toBe(201);
  });

  const notBound = async (who: string, companyId: string, token: string) => {
    const accepted = await accept(who, token);
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(accepted.body.primaryAgent).toBeUndefined();
    expect(await me(who, companyId)).toMatchObject({ primaryAgentId: null, initialized: false });
    expect(await member(companyId, who)).toBe("active");
  };

  it("binds nothing from a name a company owner puts in an invite's defaults", async () => {
    const c = await company(["owner-o"]);
    const fay = await newPerson("fay");
    const named = await hire(c, "An admin's hire");
    const viaDefaults = await invite(signedIn("owner-o", [c]), c, { defaultsPayload: { primaryAgentId: named.id } });
    expect(viaDefaults.status, shown(viaDefaults)).toBe(201);
    expect(viaDefaults.body.primaryAgentId).toBeNull();
    await notBound(fay, c, viaDefaults.body.token);
    expect(await db.select().from(userCompanyPreferences).where(eq(userCompanyPreferences.primaryAgentId, named.id))).toHaveLength(0);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
  });

  it("binds nothing from an invite a plugin makes through the host's service, and holds no agent", async () => {
    const c = await company();
    const gus = await newPerson("gus");
    const named = await hire(c, "An admin's hire");
    const host = buildHostServices(db, `plugin-${randomUUID().slice(0, 8)}`, "invite-binds-check", createPluginEventBus());
    let token: string;
    try {
      const created = await host.access.createInvite({
        companyId: c, allowedJoinTypes: "human", humanRole: "operator", defaultsPayload: { primaryAgentId: named.id },
      } as never) as { token: string; primaryAgentId?: string | null };
      expect(created.primaryAgentId ?? null).toBeNull();
      token = created.token;
    } finally { host.dispose(); }
    await notBound(gus, c, token);
    expect(await db.select().from(userCompanyPreferences).where(eq(userCompanyPreferences.primaryAgentId, named.id))).toHaveLength(0);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
    // The plugin's invite holds nothing either: an instance admin may still name that agent.
    const byAdmin = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(byAdmin.status, shown(byAdmin)).toBe(201);
    // A plugin that reads the company's invites is not told which agent an invite names, or who named it.
    const reader = buildHostServices(db, `plugin-${randomUUID().slice(0, 8)}`, "invite-binds-read", createPluginEventBus());
    try {
      const listed = await reader.access.listInvites({ companyId: c } as never) as unknown as { invites: Array<Record<string, unknown>> };
      const record = listed.invites.find(row => row.id === byAdmin.body.id);
      expect(record, "the admin's invite is listed").toBeTruthy();
      expect(Object.keys(record!).filter(key => key.startsWith("primaryAgent"))).toEqual([]);
      // (The plugin's own invite still carries what the plugin itself wrote into its defaults; nothing reads it.)
      expect(JSON.stringify(record).includes(named.id), "the admin's invite names no agent to a plugin").toBe(false);
    } finally { reader.dispose(); }
  });

  it("binds nothing when the person who named the agent is no longer an instance admin when the invite is accepted", async () => {
    const c = await company();
    const [second, hal] = ["second-admin", await newPerson("hal")];
    await person(second, "Person Second Admin");
    await db.insert(instanceUserRoles).values({ userId: second, role: "instance_admin" }).onConflictDoNothing();
    const named = await hire(c, "Hal's assistant");
    const made = await invite(signedIn(second, [c], { isInstanceAdmin: true, memberships: [] }), c, { primaryAgentId: named.id });
    expect(made.status, shown(made)).toBe(201);
    expect(naming(made)).toEqual({ primaryAgentId: named.id, primaryAgentNamedByUserId: second });
    // The other instance admin takes the role away before Hal accepts.
    const demoted = await request(app(admin(c))).post(`/api/admin/users/${second}/demote-instance-admin`).send({});
    expect(demoted.status, shown(demoted)).toBe(200);
    const accepted = await accept(hal, made.body.token, named.id);
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(accepted.body.primaryAgent).toMatchObject({ bound: false, code: "primary_agent_namer_not_admin" });
    expect(await me(hal, c)).toMatchObject({ primaryAgentId: null });
    expect(await member(c, hal)).toBe("active");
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
    expect(made.status, shown(made)).toBe(201);
    const accepted = await accept(cal, made.body.token, forCal.id);
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(accepted.body.primaryAgent).toMatchObject({ bound: false, agentId: null, code: "person_has_primary_agent" });
    expect(await member(c, cal)).toBe("active");
    expect(await me(cal, c)).toMatchObject({ primaryAgentId: his.id, initialized: true });
    const [refusal] = await activity(c, "primary_agent.invite_binding_refused");
    expect(refusal).toMatchObject({ actorType: "user", actorId: cal, entityId: cal });
    expect(refusal!.details).toEqual({ inviteId: made.body.id, code: "person_has_primary_agent" });
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
  });

  it("tells a rejoining member's used invite to no one: the invite holds no join request of its own", async () => {
    const c = await company(["owner-o"]);
    const [ray, sue] = [await newPerson("ray"), await newPerson("sue")];
    // Ray and Sue join by plain invites. Ray leaves, and comes back by an invite that names his agent.
    for (const who of [ray, sue]) {
      const plain = await invite(signedIn("owner-o", [c]), c, {});
      const joined = await accept(who, plain.body.token);
      expect(joined.status, shown(joined)).toBe(202);
    }
    await db.update(companyMemberships).set({ status: "archived" })
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, ray)));
    const forRay = await hire(c, "Ray's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: forRay.id });
    expect(made.status, shown(made)).toBe(201);
    const back = await accept(ray, made.body.token, forRay.id);
    expect(back.status, shown(back)).toBe(202);
    expect(back.body.primaryAgent).toMatchObject({ bound: true, agentId: forRay.id });
    expect(await member(c, ray)).toBe("active");
    expect(await me(ray, c)).toMatchObject({ primaryAgentId: forRay.id, initialized: true });
    // His earlier join request was reused, so the invite holds none of its own and no record of who used it.
    expect(await db.select().from(joinRequests).where(eq(joinRequests.inviteId, made.body.id))).toHaveLength(0);
    // Sue, another member with a join request of her own, holds the old link: no agent, and her accept names none.
    const seen = await summary(sue, made.body.token);
    expect(seen.body.primaryAgent ?? null, shown(seen)).toBeNull();
    expect(JSON.stringify(seen.body).includes(forRay.id), "another member's read names no agent").toBe(false);
    const tried = await accept(sue, made.body.token, forRay.id);
    expect(tried.status, shown(tried)).toBe(404);
    expect(JSON.stringify(tried.body).includes(forRay.id), "another member's accept names no agent").toBe(false);
    // Nor a signed-out reader, nor Ray: nothing ties this used invite to him, and his sidebar already shows his agent.
    const outside = await request(app({ type: "none", source: "none" } as Express.Request["actor"])).get(`/api/invites/${made.body.token}`);
    expect(outside.body.primaryAgent ?? null, shown(outside)).toBeNull();
    expect((await summary(ray, made.body.token)).body.primaryAgent ?? null).toBeNull();
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
    expect(await me(sue, c)).toMatchObject({ primaryAgentId: null });
  });

  it("keeps a returning person's own agent when their new invite names it: followed again, and recorded once for that invite", async () => {
    const c = await company(["owner-o"]);
    const uma = await newPerson("uma");
    const hers = await hire(c, "Uma's assistant");
    const first = await invite(admin(c), c, { primaryAgentId: hers.id });
    const joined = await accept(uma, first.body.token, hers.id);
    expect(joined.status, shown(joined)).toBe(202);
    // Uma stops following her agent and leaves. Her preference stays, so she comes back to the same agent.
    await db.update(agentMemberships).set({ state: "left" }).where(and(eq(agentMemberships.companyId, c), eq(agentMemberships.userId, uma)));
    await archive(c, uma);
    const again = await invite(admin(c), c, { primaryAgentId: hers.id });
    expect(again.status, shown(again)).toBe(201);
    const back = await accept(uma, again.body.token, hers.id);
    expect(back.status, shown(back)).toBe(202);
    expect(back.body.primaryAgent).toEqual({ bound: true, agentId: hers.id, code: null, message: null });
    expect(await me(uma, c)).toMatchObject({ primaryAgentId: hers.id, initialized: true });
    const invitesOnRecord = async () => (await activity(c, "primary_agent.bound_from_invite"))
      .map(entry => (entry.details as { inviteId: string }).inviteId).sort();
    expect(await invitesOnRecord()).toEqual([first.body.id, again.body.id].sort());
    const [followed] = await db.select().from(agentMemberships).where(and(eq(agentMemberships.companyId, c), eq(agentMemberships.userId, uma)));
    expect(followed).toMatchObject({ agentId: hers.id, state: "joined" });
  });

  it("binds nothing for a person archived while their acceptance waits to bind", async () => {
    const c = await company(["owner-o"]);
    const vic = await newPerson("vic");
    const named = await hire(c, "Vic's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(made.status, shown(made)).toBe(201);
    // An ordinary update of the agent is open (any run's status write). It lets membership changes through, but the
    // binding waits for it: Vic is a member already, and an admin archives him in that moment.
    const other = createDb(temp.connectionString);
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    let held!: () => void;
    const holding = new Promise<void>(resolve => { held = resolve; });
    const holder = other.transaction(async tx => {
      await tx.update(agents).set({ updatedAt: new Date() }).where(eq(agents.id, named.id));
      held();
      await released;
    });
    await holding;
    const accepting = accept(vic, made.body.token, named.id).then(res => res);
    try {
      await expect.poll(async () => {
        const [row] = await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks where not granted`);
        return (await member(c, vic)) === "active" && Number(row?.waiting) > 0;
      }, { timeout: 15_000 }).toBe(true);
      await archive(c, vic);
    } finally { release(); await holder; }
    const accepted = await accepting;
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(await member(c, vic)).toBe("archived");
    expect(accepted.body.primaryAgent).toMatchObject({ bound: false, agentId: null, code: "person_not_active_member" });
    const [preference] = await db.select().from(userCompanyPreferences)
      .where(and(eq(userCompanyPreferences.companyId, c), eq(userCompanyPreferences.userId, vic)));
    expect(preference?.primaryAgentId ?? null).toBeNull();
    expect(await db.select().from(agentMemberships).where(and(eq(agentMemberships.companyId, c), eq(agentMemberships.userId, vic)))).toHaveLength(0);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
    expect((await activity(c, "primary_agent.invite_binding_refused"))[0]!.details).toEqual({ inviteId: made.body.id, code: "person_not_active_member" });
  });

  it("names its agent through no invite list, revoke answer, join request or other invite route, and a revoked or expired invite to no one", async () => {
    const c = await company(["owner-o"]);
    const owner = signedIn("owner-o", [c]);
    const named = await hire(c, "Uma's assistant");
    const names = (res: { body?: unknown }) => JSON.stringify(res.body ?? null).includes(named.id);
    const lists = async () => [
      await request(app(owner)).get(`/api/companies/${c}/invites`),
      await request(app(admin(c))).get(`/api/companies/${c}/invites`),
    ];
    // Open: the company's invite list, for an owner who manages invites or an instance admin, carries neither field.
    const open = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(open.status, shown(open)).toBe(201);
    for (const listed of await lists()) {
      expect(listed.status, shown(listed)).toBe(200);
      expect(names(listed), "an invite list names no agent").toBe(false);
      expect(listed.body.invites.find((row: { id: string }) => row.id === open.body.id)).not.toHaveProperty("primaryAgentNamedByUserId");
    }
    // The invite's other routes carry no agent either.
    const signedOut = request(app({ type: "none", source: "none" } as Express.Request["actor"]));
    for (const path of ["onboarding", "onboarding.txt", "logo"]) {
      const other = await signedOut.get(`/api/invites/${open.body.token}/${path}`);
      expect(JSON.stringify(other.body ?? null).includes(named.id) || (other.text ?? "").includes(named.id), `/${path} names no agent`).toBe(false);
    }
    // Revoked: the revoke answer, its repeat, the read and the accept name no agent; the read and the accept are 404.
    const revoked = await request(app(owner)).post(`/api/invites/${open.body.id}/revoke`);
    expect(revoked.status, shown(revoked)).toBe(200);
    expect(names(revoked), "the revoke answer names no agent").toBe(false);
    expect(names(await request(app(owner)).post(`/api/invites/${open.body.id}/revoke`)), "a repeated revoke names no agent").toBe(false);
    // Expired: the same.
    const later = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(later.status, shown(later)).toBe(201);
    await db.update(invites).set({ expiresAt: new Date(Date.now() - 60_000) }).where(eq(invites.id, later.body.id));
    for (const token of [open.body.token, later.body.token]) {
      const read = await summary("owner-o", token);
      expect(read.status, shown(read)).toBe(404);
      expect(names(read), "a revoked or expired invite's read names no agent").toBe(false);
      for (const reader of [signedOut, request(app(newcomer("owner-o")))]) {
        expect(names(await reader.get(`/api/invites/${token}`)), "no reader is told").toBe(false);
        const tried = await reader.post(`/api/invites/${token}/accept`).send({ requestType: "human" });
        expect(tried.status, shown(tried)).toBe(404);
        expect(names(tried), "a revoked or expired invite's accept names no agent").toBe(false);
      }
    }
    // Used: the invite list and the join requests name no agent, though the person is bound to it.
    const uma = await newPerson("uma");
    const third = await invite(admin(c), c, { primaryAgentId: named.id });
    expect(third.status, shown(third)).toBe(201);
    const accepted = await accept(uma, third.body.token, named.id);
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(await me(uma, c)).toMatchObject({ primaryAgentId: named.id, initialized: true });
    for (const listed of await lists()) expect(names(listed), "a used invite in the list names no agent").toBe(false);
    const joins = await request(app(admin(c))).get(`/api/companies/${c}/join-requests`);
    expect(joins.status, shown(joins)).toBe(200);
    expect(joins.body.length).toBeGreaterThan(0);
    expect(names(joins), "the join requests name no agent").toBe(false);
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
    expect(set.status, shown(set)).toBe(200);
    await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, forEve.id));
    const deeAccepted = await accept(dee, toDee.body.token, forDee.id);
    expect(deeAccepted.status, shown(deeAccepted)).toBe(202);
    expect(deeAccepted.body.primaryAgent).toMatchObject({ bound: false, code: "primary_agent_taken" });
    expect(await me(dee, c)).toMatchObject({ primaryAgentId: null, initialized: false });
    expect(await me("owner-o", c)).toMatchObject({ primaryAgentId: forDee.id });
    const eveAccepted = await accept(eve, toEve.body.token, forEve.id);
    expect(eveAccepted.body.primaryAgent).toMatchObject({ bound: false, code: "primary_agent_unavailable" });
    expect(await me(eve, c)).toMatchObject({ primaryAgentId: null });
    expect(await member(c, dee)).toBe("active");
    expect(await member(c, eve)).toBe("active");
  });
});

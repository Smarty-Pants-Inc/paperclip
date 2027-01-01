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
import { activityRoutes } from "../routes/activity.js";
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
    result.use("/api", activityRoutes(db));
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
  /** A new plain invite from the company's admin, accepted: the way back for a person whose access an admin ended. */
  const rejoin = async (companyId: string, userId: string) => {
    const made = await invite(admin(companyId), companyId, {});
    const res = await accept(userId, made.body.token);
    expect(res.status, shown(res)).toBe(202);
    expect(await member(companyId, userId)).toBe("active");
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
    expect(replayed.status, shown(replayed)).toBe(409);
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
    // His earlier join request was reused, so the invite holds none of its own.
    expect(await db.select().from(joinRequests).where(eq(joinRequests.inviteId, made.body.id))).toHaveLength(0);
    // Sue, another member with a join request of her own, holds the old link: no agent, and her accept names none.
    const seen = await summary(sue, made.body.token);
    expect(seen.body.primaryAgent ?? null, shown(seen)).toBeNull();
    expect(JSON.stringify(seen.body).includes(forRay.id), "another member's read names no agent").toBe(false);
    const tried = await accept(sue, made.body.token, forRay.id);
    expect(tried.status, shown(tried)).toBe(404);
    expect(JSON.stringify(tried.body).includes(forRay.id), "another member's accept names no agent").toBe(false);
    // No live offer to a signed-out reader or to Ray after the decision.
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
        const [row] = await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and not granted`);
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
    // The used link doesn't bring back a person whose access an admin ended. Once they are a member again, it tells the decision.
    expect((await accept(vic, made.body.token, named.id)).status).toBe(409);
    expect(await member(c, vic)).toBe("archived");
    await rejoin(c, vic);
    const back = await asMember(c, vic, made.body.token, named.id);
    expect(back.body.primaryAgent.code, shown(back)).toBe("person_not_active_member");
    expect(back.body.primaryAgent.message).toContain("were not an active member");
    expect(await activity(c, "primary_agent.invite_binding_refused")).toHaveLength(1);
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

  it("decides once: a refused invite binds nothing when the same person accepts it again after the reason is gone", async () => {
    const c = await company(["owner-o"]);
    const fay = await newPerson("fay");
    const forFay = await hire(c, "Fay's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: forFay.id });
    expect(made.status, shown(made)).toBe(201);
    const give = (who: string, agentId: string) => request(app(admin(c))).put(`/api/companies/${c}/primary-agents/${who}`).send({ primaryAgentId: agentId });
    // The owner has the agent when Fay accepts: she joins, and the refusal is on record.
    const taken = await give("owner-o", forFay.id);
    expect(taken.status, shown(taken)).toBe(200);
    const first = await accept(fay, made.body.token, forFay.id);
    expect(first.body.primaryAgent, shown(first)).toMatchObject({ bound: false, code: "primary_agent_taken" });
    expect((await asMember(c, fay, made.body.token, forFay.id)).status).toBe(409);
    // The owner takes another agent, so the reason is gone. Fay leaves, comes back with a new invite, and opens her used link again.
    const other = await hire(c, "The owner's assistant");
    const freed = await give("owner-o", other.id);
    expect(freed.status, shown(freed)).toBe(200);
    await archive(c, fay);
    expect((await accept(fay, made.body.token, forFay.id)).status).toBe(409);
    expect(await member(c, fay)).toBe("archived");
    await rejoin(c, fay);
    const again = await asMember(c, fay, made.body.token, forFay.id);
    expect(again.body.primaryAgent, shown(again)).toMatchObject({ bound: false, code: first.body.primaryAgent.code });
    expect(again.body.primaryAgent.message).toContain("was already another person's primary agent");
    expect(await me(fay, c)).toMatchObject({ primaryAgentId: null });
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
    expect(await activity(c, "primary_agent.invite_binding_refused")).toHaveLength(1);
  });

  it("decides once: an invite that set the agent does not set it again after the agent went to another person", async () => {
    const c = await company(["owner-o"]);
    const gus = await newPerson("gus");
    const forGus = await hire(c, "Gus's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: forGus.id });
    const first = await accept(gus, made.body.token, forGus.id);
    expect(first.body.primaryAgent, shown(first)).toMatchObject({ bound: true, agentId: forGus.id });
    // Gus leaves; his agent goes to the owner, and then the owner takes another one.
    await archive(c, gus);
    const other = await hire(c, "The owner's assistant");
    for (const agentId of [forGus.id, other.id]) {
      const set = await request(app(admin(c))).put(`/api/companies/${c}/primary-agents/owner-o`).send({ primaryAgentId: agentId });
      expect(set.status, shown(set)).toBe(200);
    }
    expect((await accept(gus, made.body.token, forGus.id)).status).toBe(409);
    expect(await member(c, gus)).toBe("archived");
    await rejoin(c, gus);
    const again = await asMember(c, gus, made.body.token, forGus.id);
    expect(again.body.primaryAgent, shown(again)).toMatchObject({ bound: false, code: "primary_agent_binding_ended" });
    expect(await me(gus, c)).toMatchObject({ primaryAgentId: null });
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
  });

  it("says that nothing was set, on record too, when the named agent was deleted after the invite", async () => {
    const c = await company();
    const hal = await newPerson("hal");
    const forHal = await hire(c, "Hal's assistant");
    const made = await invite(admin(c), c, { primaryAgentId: forHal.id });
    expect((await summary(hal, made.body.token)).body.primaryAgent).toMatchObject({ id: forHal.id });
    await db.delete(agents).where(eq(agents.id, forHal.id));
    const accepted = await accept(hal, made.body.token, forHal.id);
    expect(accepted.status, shown(accepted)).toBe(202);
    expect(accepted.body.primaryAgent, shown(accepted)).toMatchObject({ bound: false, agentId: null, code: "primary_agent_not_in_company" });
    expect(await member(c, hal)).toBe("active");
    const [refusal] = await activity(c, "primary_agent.invite_binding_refused");
    expect(refusal?.details).toEqual({ inviteId: made.body.id, code: "primary_agent_not_in_company" });
  });

  it("does not tell a returning person who has the named agent that it was not set, when its namer lost the admin role", async () => {
    const c = await company();
    const [ivy, boss] = [await newPerson("ivy"), await newPerson("boss")];
    await db.insert(instanceUserRoles).values({ userId: boss, role: "instance_admin" });
    const forIvy = await hire(c, "Ivy's assistant");
    // Ivy left, and still has the agent. A second instance admin invites her back, and then loses that role.
    await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: ivy, status: "archived", membershipRole: "operator" });
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: ivy, primaryAgentId: forIvy.id, primaryAgentInitialized: true });
    const made = await invite(signedIn(boss, [c], { isInstanceAdmin: true, memberships: [] }), c, { primaryAgentId: forIvy.id });
    expect(made.status, shown(made)).toBe(201);
    await db.delete(instanceUserRoles).where(eq(instanceUserRoles.userId, boss));
    const back = await accept(ivy, made.body.token, forIvy.id);
    expect(back.body.primaryAgent, shown(back)).toMatchObject({ bound: true, agentId: forIvy.id, code: null });
    expect(await me(ivy, c)).toMatchObject({ primaryAgentId: forIvy.id, initialized: true });
    expect(await activity(c, "primary_agent.invite_binding_refused")).toHaveLength(0);
  });

  async function offer(label: string) {
    const c = await company();
    const who = await newPerson(label);
    const agent = await hire(c, label + "'s assistant");
    const made = await invite(admin(c), c, { primaryAgentId: agent.id });
    expect(made.status, shown(made)).toBe(201);
    return { c, who, agent, token: made.body.token as string, id: made.body.id as string };
  }

  const asMember = (c: string, who: string, token: string, confirmPrimaryAgentId?: string) =>
    request(app(signedIn(who, [c]))).post(`/api/invites/${token}/accept`).send({ requestType: "human", confirmPrimaryAgentId });

  it("requires sign-in, and does not consume an open invite for an existing member", async () => {
    const { c, who, token, agent, id } = await offer("Jo");
    const outside = request(app({ type: "none", source: "none" } as Express.Request["actor"]));
    expect((await outside.post(`/api/invites/${token}/accept`).send({ requestType: "human" })).status).toBe(401);
    await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: who, status: "active" });
    expect((await asMember(c, who, token, agent.id)).status).toBe(409);
    expect((await db.select().from(invites).where(eq(invites.id, id)))[0]!.acceptedAt).toBeNull();
    expect(await me(who, c)).toMatchObject({ primaryAgentId: null });
  });

  it("requires the local board to confirm too", async () => {
    const { token, agent } = await offer("Lou");
    await person("local-board", "Local board");
    const board = request(app(signedIn("local-board", [], { source: "local_implicit" })));
    const post = (confirmPrimaryAgentId?: string) => board.post(`/api/invites/${token}/accept`).send({ requestType: "human", confirmPrimaryAgentId });
    expect((await post()).status).toBe(409);
    expect((await post(agent.id)).body.primaryAgent).toMatchObject({ bound: true, agentId: agent.id });
    expect((await board.get(`/api/invites/${token}`)).body.primaryAgent).toMatchObject({ id: agent.id });
  });

  it("does not use a stale email match to disclose or replay a used invite", async () => {
    const { who, token, agent, id } = await offer("Ren");
    expect((await accept(who, token, agent.id)).status).toBe(202);
    const other = await newPerson("Lee");
    await db.update(joinRequests).set({ requestEmailSnapshot: other + "@example.test" }).where(eq(joinRequests.inviteId, id));
    expect((await summary(other, token)).body.primaryAgent ?? null).toBeNull();
    for (const confirm of [undefined, agent.id]) expect((await accept(other, token, confirm)).status).toBe(404);
    expect((await summary(who, token)).body.primaryAgent).toMatchObject({ id: agent.id });
  });

  it("uses the accepting account, not an older request's matching email, for a new named invite", async () => {
    const { c, who, token, agent } = await offer("Kai");
    const other = await newPerson("Pat");
    const old = await invite(admin(c), c, {});
    expect((await accept(other, old.body.token)).status).toBe(202);
    await db.update(joinRequests).set({ requestEmailSnapshot: who + "@example.test" }).where(eq(joinRequests.inviteId, old.body.id));
    expect((await accept(who, token, agent.id)).status).toBe(202);
    expect(await member(c, who)).toBe("active");
    expect(await me(who, c)).toMatchObject({ primaryAgentId: agent.id });
    expect(await me(other, c)).toMatchObject({ primaryAgentId: null });
  });

  // Hold the row until both requests are waiting at the actual claim, not just in flight.
  for (const returning of [true, false]) {
    it(`admits just one of two ${returning ? "returning" : "new"} people racing for a human invite`, async () => {
      const c = await company();
      const people = [await newPerson("Al"), await newPerson("Bo")];
      const agent = returning ? await hire(c, "Assistant") : null;
      if (returning) {
        for (const who of people) {
          const old = await invite(admin(c), c, {});
          expect((await accept(who, old.body.token)).status).toBe(202);
          await archive(c, who);
        }
      }
      const made = await invite(admin(c), c, { primaryAgentId: agent?.id });
      const grants = (who: string) => db.select().from(principalPermissionGrants)
        .where(and(eq(principalPermissionGrants.companyId, c), eq(principalPermissionGrants.principalId, who)));
      const before = await Promise.all(people.map(grants));
      const claims: Promise<number>[] = [];
      await db.transaction(async tx => {
        await tx.select().from(invites).where(eq(invites.id, made.body.id)).for("update");
        for (const who of people) claims.push(accept(who, made.body.token, agent?.id).then(r => r.status));
        await expect.poll(async () => {
          const [row] = await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks
            where pid in (select pid from pg_stat_activity where datname = current_database()) and not granted and locktype in ('transactionid', 'tuple')`);
          return row?.waiting;
        }, { timeout: 15_000 }).toBe(2);
      });
      const statuses = await Promise.all(claims);
      expect([...statuses].sort()).toEqual([202, 404]);
      const loser = statuses.indexOf(404);
      expect(await member(c, people[loser]!)).toBe(returning ? "archived" : null);
      expect(await grants(people[loser]!)).toEqual(before[loser]);
      const bound = await activity(c, "primary_agent.bound_from_invite");
      expect(bound.map(row => row.entityId)).toEqual(agent ? [people[1 - loser]] : []);
      expect(await activity(c, "primary_agent.invite_binding_refused")).toHaveLength(0);
    }, 30_000);
  }

  async function pending() {
    const link = await offer("Kim");
    await db.update(invites).set({ acceptedAt: new Date() }).where(eq(invites.id, link.id));
    const [join] = await db.insert(joinRequests).values({
      companyId: link.c, inviteId: link.id, requestingUserId: link.who, requestType: "human", requestIp: "127.0.0.1",
    }).returning();
    return { ...link, requestId: join!.id };
  }

  it("does not consume a named invite if another account's pending request still holds the same email", async () => {
    const { c, who, id } = await pending();
    const other = await newPerson("Rae");
    await db.update(joinRequests).set({ requestEmailSnapshot: other + "@example.test" }).where(eq(joinRequests.inviteId, id));
    const agent = await hire(c, "A different assistant");
    const made = await invite(admin(c), c, { primaryAgentId: agent.id });
    const result = await accept(other, made.body.token, agent.id);
    expect(result.status, shown(result)).toBe(409);
    expect((await db.select().from(invites).where(eq(invites.id, made.body.id)))[0]!.acceptedAt).toBeNull();
    expect(await member(c, who)).toBeNull();
    expect(await member(c, other)).toBeNull();
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
  });

  it("lets the person finish a pending direct request but never after expiry", async () => {
    const { c, who, token, id, agent } = await pending();
    expect((await accept(who, token)).status).toBe(409);
    expect((await accept(who, token, agent.id)).body.primaryAgent).toMatchObject({ bound: true });
    await db.update(invites).set({ expiresAt: new Date(0) }).where(eq(invites.id, id));
    expect((await summary(who, token)).status).toBe(404);
    expect((await accept(who, token, agent.id)).status).toBe(404);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
  });

  it("manual approval is not consent: only the person can finish, without resetting grants or membership", async () => {
    const { c, who, token, agent, requestId } = await pending();
    const approved = await request(app(admin(c))).post(`/api/companies/${c}/join-requests/${requestId}/approve`).send({});
    expect(approved.status, shown(approved)).toBe(200);
    expect(JSON.stringify(approved.body).includes(agent.id)).toBe(false);
    expect(await me(who, c)).toMatchObject({ primaryAgentId: null });
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
    const [role] = await db.update(companyMemberships).set({ membershipRole: "viewer" }).where(eq(companyMemberships.companyId, c)).returning();
    const grants = () => db.select().from(principalPermissionGrants).where(eq(principalPermissionGrants.companyId, c));
    const before = await grants();
    const read = () => request(app(signedIn(who, [c]))).get(`/api/invites/${token}`);
    expect((await read()).body.canFinishPrimaryAgent).toBe(true);
    for (const confirm of [undefined, randomUUID()]) {
      expect((await asMember(c, who, token, confirm)).body.details?.code).toBe("primary_agent_confirmation_required");
    }
    const result = await asMember(c, who, token, agent.id);
    expect(result.status, shown(result)).toBe(202);
    expect(result.body.primaryAgent).toMatchObject({ bound: true, agentId: agent.id });
    expect((await read()).body.canFinishPrimaryAgent).not.toBe(true);
    expect((await asMember(c, who, token, agent.id)).status).toBe(409);
    expect(await grants()).toEqual(before);
    expect(await db.select().from(companyMemberships).where(eq(companyMemberships.companyId, c))).toEqual([role]);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
  });

  it("finishes without replaying access when another server approved the request and the session has not caught up", async () => {
    const { c, who, token, agent, requestId } = await pending();
    await db.update(joinRequests).set({ status: "approved", approvedAt: new Date() }).where(eq(joinRequests.id, requestId));
    const [membership] = await db.insert(companyMemberships).values({
      companyId: c, principalType: "user", principalId: who, status: "active", membershipRole: "viewer",
    }).returning();
    // The second server still sees this session as a newcomer. The saved membership takes precedence.
    const finished = await accept(who, token, agent.id);
    expect(finished.status, shown(finished)).toBe(202);
    expect(finished.body.primaryAgent).toMatchObject({ bound: true, agentId: agent.id });
    expect(await db.select().from(companyMemberships).where(eq(companyMemberships.companyId, c))).toEqual([membership]);
    expect(await db.select().from(principalPermissionGrants).where(eq(principalPermissionGrants.companyId, c))).toHaveLength(0);
    expect(await activity(c, "join.request_replayed")).toHaveLength(0);
  });

  it("finishes an interrupted binding once, even with concurrent confirmations", async () => {
    const { c, who, token, agent, requestId } = await pending();
    await db.update(joinRequests).set({ status: "approved", approvedAt: new Date() }).where(eq(joinRequests.id, requestId));
    await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: who, status: "active" });
    const results = await Promise.all([asMember(c, who, token, agent.id), asMember(c, who, token, agent.id)]);
    expect(results.map(r => r.status)).toContain(202);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
    expect(await me(who, c)).toMatchObject({ primaryAgentId: agent.id });
  });

  it("never infers consent from an unrelated join request after an interrupted rejoin", async () => {
    const { c, who, token, agent, id } = await offer("Moe");
    const old = await invite(admin(c), c, {});
    expect((await accept(who, old.body.token)).status).toBe(202);
    await db.update(invites).set({ acceptedAt: new Date() }).where(eq(invites.id, id));
    const read = await summary(who, token);
    expect(read.body.primaryAgent ?? null).toBeNull();
    expect(read.body.canFinishPrimaryAgent).not.toBe(true);
    expect((await asMember(c, who, token, agent.id)).status).toBe(404);
    expect(await me(who, c)).toMatchObject({ primaryAgentId: null });
  });

  it("reactivates a suspended person and retires only archived ownership", async () => {
    const { c, who, token, agent } = await offer("Sam");
    const former = await newPerson("Rob");
    await db.insert(companyMemberships).values([who, former].map(principalId => ({
      companyId: c, principalType: "user", principalId, status: principalId === who ? "suspended" : "archived",
    })));
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: former, primaryAgentId: agent.id });
    expect((await accept(who, token, agent.id)).body.primaryAgent).toMatchObject({ bound: true });
    expect(await member(c, who)).toBe("active");
    expect(await me(former, c)).toMatchObject({ primaryAgentId: null });
    await db.update(agentMemberships).set({ state: "left" }).where(eq(agentMemberships.companyId, c));
    await archive(c, who);
    expect((await accept(who, token, agent.id)).status).toBe(409);
    expect(await member(c, who)).toBe("archived");
    expect((await db.select().from(agentMemberships).where(eq(agentMemberships.companyId, c)))[0]?.state).toBe("left");
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
  });

  it("keeps pending and suspended owners, and refuses agents held in setup or awaiting approval", async () => {
    for (const status of ["pending", "suspended", "setup", "pending_approval"]) {
      const { c, who, token, agent } = await offer("Sue");
      const taken = status === "pending" || status === "suspended";
      if (taken) {
        const other = await newPerson("Val");
        await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: other, status });
        await db.insert(userCompanyPreferences).values({ companyId: c, userId: other, primaryAgentId: agent.id });
      } else {
        await db.update(agents).set(status === "setup" ? { lifecycleHolds: ["setup"] } : { status }).where(eq(agents.id, agent.id));
      }
      const result = await accept(who, token, agent.id);
      expect(result.body.primaryAgent).toMatchObject({ bound: false, code: taken ? "primary_agent_taken" : "primary_agent_unavailable" });
      expect(await me(who, c)).toMatchObject({ primaryAgentId: null });
    }
  });

  const readAs = (c: string, who: string, token: string) => request(app(signedIn(who, [c]))).get(`/api/invites/${token}`);

  it("a recorded refusal can still be read when its first answer was lost", async () => {
    for (const returning of [false, true]) {
      const { c, who, token, agent } = await offer("Una");
      if (returning) { const old = await invite(admin(c), c, {}); await accept(who, old.body.token); await archive(c, who); }
      await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, agent.id));
      const lost = await accept(who, token, agent.id); // recorded; the person never sees this answer
      expect(lost.body.primaryAgent.code).toBe("primary_agent_unavailable");
      const again = await asMember(c, who, token, agent.id);
      const page = await readAs(c, who, token);
      expect(again.body.primaryAgent?.code, shown(again)).toBe("primary_agent_unavailable");
      expect(page.body.primaryAgentDecision).toEqual(again.body.primaryAgent);
      const stranger = await readAs(c, await newPerson("Other"), token);
      expect(stranger.body.primaryAgentDecision).toBeUndefined();
      expect(stranger.body.primaryAgent ?? null).toBeNull();
      expect(await activity(c, "primary_agent.invite_binding_refused")).toHaveLength(1);
    }
  });

  it("a stop after the membership and before the request's approval can be finished", async () => {
    const { c, who, token, agent } = await offer("Tia");
    await db.execute(sql`create function made_up_stop() returns trigger language plpgsql as $$ begin
      if new.status = 'approved' then raise exception 'made-up stop'; end if; return new; end $$`);
    await db.execute(sql`create trigger made_up_stop before update on join_requests for each row execute function made_up_stop()`);
    try { expect((await accept(who, token, agent.id)).status).toBe(500); } finally {
      await db.execute(sql`drop trigger made_up_stop on join_requests`); await db.execute(sql`drop function made_up_stop()`);
    }
    expect(await member(c, who)).toBeNull();
    expect(await db.select().from(principalPermissionGrants).where(eq(principalPermissionGrants.companyId, c))).toHaveLength(0);
    expect(await activity(c, "primary_agent.invite_binding_refused")).toHaveLength(0);
    expect((await accept(who, token, agent.id)).body.primaryAgent).toMatchObject({ bound: true });
  });

  it("finishes a legacy pending request without changing the active member's grants or role", async () => {
    const { c, who, token, agent, requestId } = await pending();
    await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: who, status: "active", membershipRole: "viewer" });
    expect((await readAs(c, who, token)).body.canFinishPrimaryAgent).toBe(true);
    expect((await asMember(c, who, token)).status).toBe(409);
    expect((await asMember(c, who, token, agent.id)).body.primaryAgent).toMatchObject({ bound: true });
    expect((await db.select().from(joinRequests).where(eq(joinRequests.id, requestId)))[0]?.status).toBe("approved");
    expect(await db.select().from(principalPermissionGrants).where(eq(principalPermissionGrants.companyId, c))).toHaveLength(0);
    expect((await db.select().from(companyMemberships).where(eq(companyMemberships.companyId, c)))[0]?.membershipRole).toBe("viewer");
  });

  for (const from of ["open", "pending"]) it(`an active member whose session has not caught up keeps their role (${from} invite)`, async () => {
    const { c, who, token, agent } = from === "open" ? await offer("Eli") : await pending();
    await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: who, status: "active", membershipRole: "owner" });
    await accept(who, token, agent.id);
    expect((await db.select().from(companyMemberships).where(eq(companyMemberships.companyId, c)))[0]!.membershipRole).toBe("owner");
  });

  async function waitForClaims(count: number, answered?: () => boolean) {
    await expect.poll(async () => {
      const [row] = await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_locks
        where pid in (select pid from pg_stat_activity where datname = current_database()) and not granted and locktype in ('transactionid', 'tuple')`);
      return row?.waiting === count || Boolean(answered?.());
    }, { timeout: 15_000 }).toBe(true);
  }

  for (const named of [true, false]) for (const returning of [true, false]) {
    it(`returns both results when one ${returning ? "returning" : "new"} person claims a ${named ? "named" : "plain"} link twice`, async () => {
      const c = await company();
      const who = await newPerson("Wes");
      if (returning) {
        const old = await invite(admin(c), c, {});
        expect((await accept(who, old.body.token)).status).toBe(202);
        await archive(c, who);
      }
      const agent = named ? await hire(c, "Assistant") : null;
      const link = await invite(admin(c), c, { primaryAgentId: agent?.id });
      const sent: Promise<{ status: number; bound?: boolean }>[] = [];
      await db.transaction(async tx => {
        await tx.select().from(invites).where(eq(invites.id, link.body.id)).for("update");
        for (let i = 0; i < 2; i++) {
          sent.push(accept(who, link.body.token, agent?.id).then(r => ({ status: r.status, bound: r.body.primaryAgent?.bound })));
        }
        await waitForClaims(2);
      });
      expect(await Promise.all(sent)).toEqual(Array(2).fill({ status: 202, bound: named ? true : undefined }));
      expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(named ? 1 : 0);
      expect(await activity(c, "join.requested")).toHaveLength(returning ? 2 : 1);
    }, 30_000);
  }

  it("refuses a non-member instance admin's own primary at creation and at acceptance", async () => {
    for (const before of [true, false]) {
      const c = await company();
      const who = await newPerson("Flo");
      const agent = await hire(c, "The admin's own");
      const own = () => db.insert(userCompanyPreferences).values({
        companyId: c, userId: ADMIN, primaryAgentId: agent.id, primaryAgentInitialized: true,
      });
      if (before) await own();
      const made = await invite(admin(c), c, { primaryAgentId: agent.id });
      if (before) {
        expect(made.status, shown(made)).toBe(409);
        expect(made.body.details.code).toBe("primary_agent_taken");
      } else {
        await own();
        const result = await accept(who, made.body.token, agent.id);
        expect(result.body.primaryAgent).toMatchObject({ bound: false, code: "primary_agent_taken" });
        expect(await me(who, c)).toMatchObject({ primaryAgentId: null });
      }
      const mine = await request(app(admin(c))).get(`/api/companies/${c}/primary-agent/me`);
      expect(mine.body.primaryAgentId).toBe(agent.id);
    }
  });

  it("does not offer finish-only access to archived or suspended people, even with an active session", async () => {
    for (const status of ["archived", "suspended"]) {
      const { c, who, token, agent, requestId } = await pending();
      await db.update(joinRequests).set({ status: "approved" }).where(eq(joinRequests.id, requestId));
      await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: who, status });
      const page = await readAs(c, who, token);
      expect(page.body.canFinishPrimaryAgent).not.toBe(true);
      expect(page.body.primaryAgentDecision).toBeUndefined();
      expect((await asMember(c, who, token, agent.id)).status).toBe(409);
      expect(await member(c, who)).toBe(status);
      expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
    }
  });

  it("does not restore a cleared or deleted assignment on read or retry", async () => {
    for (const remove of [true, false]) {
      const { c, who, agent, token } = await offer("Jan");
      expect((await accept(who, token, agent.id)).status).toBe(202);
      if (remove) await db.delete(agents).where(eq(agents.id, agent.id));
      else await db.update(userCompanyPreferences).set({ primaryAgentId: null }).where(eq(userCompanyPreferences.companyId, c));
      expect((await readAs(c, who, token)).body.primaryAgentDecision?.code).toBe("primary_agent_binding_ended");
      expect((await asMember(c, who, token, agent.id)).body.primaryAgent?.code).toBe("primary_agent_binding_ended");
      expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
      expect(await me(who, c)).toMatchObject({ primaryAgentId: null });
    }
  });

  it("serializes two completions after the agent has been deleted", async () => {
    const { c, who, agent, token, requestId } = await pending();
    await db.delete(agents).where(eq(agents.id, agent.id));
    await db.update(joinRequests).set({ status: "approved" }).where(eq(joinRequests.id, requestId));
    await db.insert(companyMemberships).values({ companyId: c, principalType: "user", principalId: who, status: "active" });
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: who });
    const sent: Promise<string>[] = [];
    await db.transaction(async tx => {
      await tx.select().from(userCompanyPreferences).where(eq(userCompanyPreferences.companyId, c)).for("update");
      for (let i = 0; i < 2; i++) sent.push(asMember(c, who, token).then(r => r.body.primaryAgent?.code));
      await waitForClaims(2);
    });
    expect(await Promise.all(sent)).toEqual(["primary_agent_not_in_company", "primary_agent_not_in_company"]);
    expect(await activity(c, "primary_agent.invite_binding_refused")).toHaveLength(1);
  }, 30_000);

  it("keeps the losing link open when one person accepts two different named invites", async () => {
    const { c, who, token, agent, id } = await offer("Yan");
    const other = await hire(c, "Other assistant");
    const second = await invite(admin(c), c, { primaryAgentId: other.id });
    const sent: Promise<number>[] = [];
    await db.transaction(async tx => {
      await tx.select().from(invites).where(eq(invites.companyId, c)).for("update");
      sent.push(accept(who, token, agent.id).then(r => r.status), accept(who, second.body.token, other.id).then(r => r.status));
      await waitForClaims(2);
    });
    const results = await Promise.all(sent);
    expect([...results].sort()).toEqual([202, 409]);
    const loser = results[0] === 409 ? id : second.body.id;
    expect((await db.select().from(invites).where(eq(invites.id, loser)))[0]?.acceptedAt).toBeNull();
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
  }, 30_000);

  it("does not accept when revocation wins the claim or a pending request was rejected", async () => {
    const { c, who, token, agent, id } = await offer("Lee");
    let status!: Promise<number>;
    await db.transaction(async tx => {
      await tx.update(invites).set({ revokedAt: new Date() }).where(eq(invites.id, id));
      status = accept(who, token, agent.id).then(r => r.status);
      await waitForClaims(1);
    });
    expect(await status).toBe(404);
    expect(await member(c, who)).toBeNull();
    const p = await pending();
    await db.update(joinRequests).set({ status: "rejected" }).where(eq(joinRequests.id, p.requestId));
    expect((await summary(p.who, p.token)).body.primaryAgent).toBeNull();
    expect((await accept(p.who, p.token, p.agent.id)).status).toBe(404);
    expect(await member(p.c, p.who)).toBeNull();
  }, 30_000);

  it("a returning person's second request gets their own result while the first is being decided", async () => {
    const { c, who, token, agent } = await offer("Una");
    const old = await invite(admin(c), c, {});
    await accept(who, old.body.token);
    await archive(c, who);
    let first!: Promise<number>;
    let second!: Promise<number>;
    let answered = false;
    await db.transaction(async tx => {
      // An ordinary write of the agent is open: the first request has joined her and now waits to decide.
      await tx.update(agents).set({ updatedAt: new Date() }).where(eq(agents.id, agent.id));
      first = accept(who, token, agent.id).then(r => r.status);
      await expect.poll(() => member(c, who), { timeout: 15_000 }).toBe("active");
      second = asMember(c, who, token, agent.id).then(r => { answered = true; return r.status; });
      // Either both bindings are waiting on this row, or the later request returned early.
      await waitForClaims(2, () => answered);
    });
    expect(await first).toBe(202);
    expect(await second).toBe(202);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
    expect((await me(who, c)).primaryAgentId).toBe(agent.id);
  }, 30_000);

  it("finishing a pending link while claiming another one does not deadlock", async () => {
    const one = await pending();
    const other = await hire(one.c, "Other");
    const two = await invite(admin(one.c), one.c, { primaryAgentId: other.id });
    const sent: Promise<number>[] = [];
    await db.transaction(async tx => {
      await tx.select().from(authUsers).where(eq(authUsers.id, one.who)).for("update");
      sent.push(accept(one.who, two.body.token, other.id).then(r => r.status));
      await waitForClaims(1);
      sent.push(accept(one.who, one.token, one.agent.id).then(r => r.status));
      await waitForClaims(2);
    });
    const statuses = await Promise.all(sent);
    expect(statuses).toContain(202);
    expect(statuses.filter(status => status !== 202 && status !== 409)).toEqual([]);
  }, 30_000);

  it("a returning person who accepts two named invites at once uses only one", async () => {
    const c = await company();
    const who = await newPerson("Ren");
    const old = await invite(admin(c), c, {});
    await accept(who, old.body.token);
    await archive(c, who);
    const links: { agentId: string; token: string }[] = [];
    for (const name of ["One", "Two"]) {
      const agent = await hire(c, name);
      links.push({ agentId: agent.id, token: (await invite(admin(c), c, { primaryAgentId: agent.id })).body.token });
    }
    const sent: Promise<number>[] = [];
    await db.transaction(async tx => {
      await tx.select().from(invites).where(eq(invites.companyId, c)).for("update");
      for (const link of links) sent.push(accept(who, link.token, link.agentId).then(r => r.status));
      await waitForClaims(2);
    });
    expect((await Promise.all(sent)).sort()).toEqual([202, 409]);
    expect((await db.select().from(invites).where(eq(invites.companyId, c))).filter(row => !row.acceptedAt)).toHaveLength(1);
  }, 30_000);

  it("a request that an admin rejects while its accept waits stays rejected", async () => {
    const { c, who, token, agent, requestId } = await pending();
    let sent!: Promise<number>;
    await db.transaction(async tx => {
      await tx.update(joinRequests).set({ status: "rejected" }).where(eq(joinRequests.id, requestId));
      sent = accept(who, token, agent.id).then(r => r.status);
      await waitForClaims(1);
    });
    expect(await sent).toBe(409);
    expect(await member(c, who)).toBeNull();
    expect((await db.select().from(joinRequests).where(eq(joinRequests.id, requestId)))[0]!.status).toBe("rejected");
  }, 30_000);

  // Exercise the real claim and approval, but interrupt the separate assignment transaction.
  async function interruptedRejoin() {
    const link = await offer("Val");
    const old = await invite(admin(link.c), link.c, {});
    expect((await accept(link.who, old.body.token)).status).toBe(202);
    await archive(link.c, link.who);
    await db.execute(sql`create function stop_assignment() returns trigger language plpgsql as $$ begin
      raise exception 'interrupted assignment'; end $$`);
    await db.execute(sql`create trigger stop_assignment before insert on user_company_preferences
      for each row execute function stop_assignment()`);
    try {
      expect((await accept(link.who, link.token, link.agent.id)).status).toBe(500);
    } finally {
      await db.execute(sql`drop trigger stop_assignment on user_company_preferences`);
      await db.execute(sql`drop function stop_assignment()`);
    }
    expect(await member(link.c, link.who)).toBe("active");
    expect((await activity(link.c, "join.requested")).some(row =>
      row.actorId === link.who && row.details?.inviteId === link.id)).toBe(true);
    expect(await activity(link.c, "primary_agent.bound_from_invite")).toHaveLength(0);
    return link;
  }

  it("lets the active claimant finish a reused link with confirmation and without rewriting access", async () => {
    const { c, who, token, agent } = await interruptedRejoin();
    await db.update(companyMemberships).set({ membershipRole: "viewer" }).where(eq(companyMemberships.companyId, c));
    await db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.companyId, c));
    const page = await summary(who, token);
    expect(page.body.canFinishPrimaryAgent).toBe(true);
    expect(page.body.primaryAgent?.id).toBe(agent.id);
    expect((await asMember(c, who, token)).body.details?.code).toBe("primary_agent_confirmation_required");
    expect((await asMember(c, who, token, randomUUID())).status).toBe(409);
    expect((await me(who, c)).primaryAgentId).toBeNull();
    expect((await accept(who, token, agent.id)).body.primaryAgent).toMatchObject({ bound: true, agentId: agent.id });
    expect((await readAs(c, who, token)).body.primaryAgentDecision?.bound).toBe(true);
    expect((await asMember(c, who, token, agent.id)).status).toBe(409);
    expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(1);
    expect((await db.select().from(companyMemberships).where(eq(companyMemberships.companyId, c)))[0]?.membershipRole).toBe("viewer");
    expect(await db.select().from(principalPermissionGrants).where(eq(principalPermissionGrants.companyId, c))).toHaveLength(0);
  });

  it("does not let another member with an older request finish the claimant's invite", async () => {
    const { c, token, agent } = await interruptedRejoin();
    const other = await newPerson("Other");
    const plain = await invite(admin(c), c, {});
    expect((await accept(other, plain.body.token)).status).toBe(202);
    const page = await readAs(c, other, token);
    expect(page.body.canFinishPrimaryAgent).not.toBe(true);
    expect(page.body.primaryAgent ?? null).toBeNull();
    expect((await asMember(c, other, token, agent.id)).status).toBe(404);
    expect((await me(other, c)).primaryAgentId).toBeNull();
  });

  it("never restores archived or suspended membership from a claim on a reused request", async () => {
    for (const status of ["archived", "suspended"]) {
      const { c, who, token, agent } = await interruptedRejoin();
      await db.update(companyMemberships).set({ status }).where(eq(companyMemberships.companyId, c));
      const page = await readAs(c, who, token);
      expect(page.body.canFinishPrimaryAgent).not.toBe(true);
      expect(page.body.primaryAgent ?? null).toBeNull();
      expect(page.body.canReplayHumanInvite).toBe(false);
      expect((await asMember(c, who, token, agent.id)).status).toBe(404);
      expect(await member(c, who)).toBe(status);
      expect(await activity(c, "primary_agent.bound_from_invite")).toHaveLength(0);
    }
  });

  it("cannot finish an older rejoin whose claim did not identify the invite", async () => {
    const { c, who, token, agent, id } = await offer("Pat");
    const old = await invite(admin(c), c, {});
    const original = await accept(who, old.body.token);
    await db.update(invites).set({ acceptedAt: new Date() }).where(eq(invites.id, id));
    await db.insert(activityLog).values({ companyId: c, actorType: "user", actorId: who,
      action: "join.requested", entityType: "join_request", entityId: original.body.id,
      details: { requestType: "human", reusedExistingJoinRequest: true } });
    const page = await readAs(c, who, token);
    expect(page.body.canFinishPrimaryAgent).not.toBe(true);
    expect(page.body.primaryAgent ?? null).toBeNull();
    expect((await asMember(c, who, token, agent.id)).status).toBe(404);
    expect((await me(who, c)).primaryAgentId).toBeNull();
  });

  it("an archived instance admin can return with their own primary via a plain invite, not one naming it", async () => {
    const c = await company();
    const who = await newPerson("Rae");
    const agent = await hire(c, "Rae's assistant");
    const first = await invite(admin(c), c, { primaryAgentId: agent.id });
    expect((await accept(who, first.body.token, agent.id)).body.primaryAgent.bound).toBe(true);
    await archive(c, who);
    // An existing instance admin cannot be archived through the members page.
    await db.insert(instanceUserRoles).values({ userId: who, role: "instance_admin" });
    const named = await invite(admin(c), c, { primaryAgentId: agent.id });
    expect(named.status).toBe(409);
    expect(named.body.details.code).toBe("primary_agent_taken");
    const plain = await invite(admin(c), c, {});
    expect((await accept(who, plain.body.token)).status).toBe(202);
    expect(await member(c, who)).toBe("active");
    expect((await me(who, c)).primaryAgentId).toBe(agent.id);
  });

  const postActivity = (companyId: string, userId: string, row: Record<string, unknown>) => {
    const operator = signedIn(userId, [companyId], { memberships: [{ companyId, membershipRole: "operator", status: "active" }] });
    return request(app(operator)).post(`/api/companies/${companyId}/activity`).send({ actorType: "user", actorId: userId, ...row });
  };

  it("reserves join claims for the server even when a member has an approved request", async () => {
    const { c, token, id } = await interruptedRejoin();
    const other = await newPerson("Sam");
    const joined = await accept(other, (await invite(admin(c), c, {})).body.token);
    expect(joined.status).toBe(202);
    const result = await postActivity(c, other, {
      action: "join.requested", entityType: "join_request", entityId: joined.body.id, details: { inviteId: id },
    });
    expect(result.status).toBe(403);
    expect((await readAs(c, other, token)).body.primaryAgent ?? null).toBeNull();
  });

  it("does not accept primary agent records from the activity route", async () => {
    const { c, token, id, who, agent } = await offer("Val");
    const other = await newPerson("Sam");
    expect((await accept(other, (await invite(admin(c), c, {})).body.token)).status).toBe(202);
    for (const action of ["primary_agent.invite_binding_refused", "primary_agent.bound_from_invite"]) {
      const result = await postActivity(c, other, {
        action, actorId: who, entityType: "user_preference", entityId: who, details: { inviteId: id, code: "primary_agent_unavailable" },
      });
      expect(result.status).toBe(403);
    }
    expect((await accept(who, token, agent.id)).body.primaryAgent.bound).toBe(true);
  });

  it.each(["named", "plain"])("does not deadlock a plain claim with a pending %s invite for the same person", async kind => {
    const one = await pending();
    if (kind === "plain") await db.update(invites).set({ primaryAgentId: null, primaryAgentNamedByUserId: null }).where(eq(invites.id, one.id));
    const plain = await invite(admin(one.c), one.c, {});
    const sent: Promise<number>[] = [];
    await db.transaction(async tx => {
      // Pause the plain claim between writing the membership and approving the pending request.
      await tx.execute(sql`lock table principal_permission_grants in share mode`);
      sent.push(accept(one.who, plain.body.token).then(r => r.status));
      await expect.poll(async () => (await db.execute(sql`select 1 from pg_locks
        where pid in (select pid from pg_stat_activity where datname = current_database()) and not granted and relation = 'principal_permission_grants'::regclass`)).length, { timeout: 15_000 }).toBe(1);
      sent.push(accept(one.who, one.token, kind === "named" ? one.agent.id : undefined).then(r => r.status));
      await waitForClaims(1);
    });
    const statuses = await Promise.all(sent);
    expect(statuses).toContain(202);
    expect(statuses.filter(status => status !== 202 && status !== 409)).toEqual([]);
  }, 30_000);

  it("ignores plugin activity when reading the person's invite decision", async () => {
    const { c, token, agent, id, who } = await offer("Vic");
    const host = buildHostServices(db, `plugin-${randomUUID().slice(0, 8)}`, "invite-check", createPluginEventBus());
    try {
      await host.activity.log({
        companyId: c, message: "primary_agent.invite_binding_refused", entityType: "user_preference", entityId: who,
        metadata: { inviteId: id, code: "primary_agent_unavailable" },
      });
    } finally {
      host.dispose();
    }
    expect(await activity(c, "primary_agent.invite_binding_refused")).toMatchObject([{ actorType: "plugin" }]);
    expect((await accept(who, token, agent.id)).body.primaryAgent.bound).toBe(true);
    expect((await me(who, c)).primaryAgentId).toBe(agent.id);
  });
});

import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentConfigRevisions, authUsers, companies, companyMemberships, createDb, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { agentRoutes } from "../routes/agents.js";
import { attributionOf, requestAttribution, runWithAttribution } from "../lib/request-attribution.js";
import { companyPortabilityService } from "../services/company-portability.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Primary agent principals tests unavailable: ${support.reason}`);

/**
 * The sidebar list shows only people's primary agents, and an agent that is someone's primary keeps its name.
 * Real routes, real database.
 */
(support.supported ? describe : describe.skip)("primary agents: people only, fixed name", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-primary-agent-principals-");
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
  const app = (identity: Express.Request["actor"]) => {
    const result = express(); result.use(express.json());
    result.use((req, _res, next) => { req.actor = identity; next(); });
    result.use(requestAttribution());
    result.use("/api", primaryAgentRoutes(db));
    result.use("/api", agentRoutes(db));
    result.use(errorHandler);
    return result;
  };
  async function company(members: string[]) {
    const id = randomUUID();
    await db.insert(companies).values({ id, name: "People test", issuePrefix: `P${id.slice(0, 7)}` });
    await db.insert(companyMemberships).values(members.map(principalId => ({
      companyId: id, principalType: "user", principalId, status: "active", membershipRole: "admin" })));
    // Every member may configure agents, so only the name rule can refuse a rename.
    await db.insert(principalPermissionGrants).values(members.map(principalId => ({
      companyId: id, principalType: "user", principalId, permissionKey: "agents:configure" })));
    return id;
  }
  const hire = (companyId: string, name: string, userId: string) => createAgentLifecycle(db).requestHire(companyId, {
    name, adapterType: "process", status: "idle",
  }, { createdByUserId: userId });
  const plainAgent = async (companyId: string, name: string) =>
    (await db.insert(agents).values({ companyId, name, adapterType: "process" }).returning())[0]!;
  const nameOf = async (id: string) => (await db.select({ name: agents.name }).from(agents).where(eq(agents.id, id)))[0]!.name;

  it("lists only people: the local board account's primary is left out, a person's is listed, even when someone else created it", async () => {
    const c = await company(["viewer-v", "kay-k", "local-board"]);
    await person("viewer-v", "Vic Viewer"); await person("kay-k", "Kay K"); await person("local-board", "Local user");
    // The setup-like account hires an agent, which makes it that account's primary on hire.
    const setupMade = await hire(c, "Sync helper", "local-board");
    // A person's Smarty is created by the setup-like account; the person then picks it as their own.
    const kates = await plainAgent(c, "Kay's main agent");
    await request(app(actor(c, "kay-k"))).put(`/api/companies/${c}/primary-agent/me`).send({ primaryAgentId: kates.id }).expect(200);
    const listed = await request(app(actor(c, "viewer-v"))).get(`/api/companies/${c}/primary-agents`).expect(200);
    expect(listed.body.map((entry: { agentId: string }) => entry.agentId)).toEqual([kates.id]);
    expect(JSON.stringify(listed.body)).not.toContain(setupMade.id);
  });

  it("refuses a rename of a primary agent for its owner and for another member, allows an instance admin, and leaves a non-primary agent alone", async () => {
    const c = await company(["owner-o", "member-m"]);
    await person("owner-o", "Olive Owner"); await person("member-m", "Max Member");
    const primary = await hire(c, "Olive's main agent", "owner-o");
    const other = await plainAgent(c, "Side agent");
    const patch = (identity: Express.Request["actor"], id: string, name: string) =>
      request(app(identity)).patch(`/api/agents/${id}`).send({ name });

    const owner = await patch(actor(c, "owner-o"), primary.id, "Renamed by owner");
    expect(owner.status, JSON.stringify(owner.body)).toBe(403);
    expect(JSON.stringify(owner.body)).toContain("name is fixed");
    expect((await patch(actor(c, "member-m"), primary.id, "Renamed by member")).status).toBe(403);
    expect(await nameOf(primary.id)).toBe("Olive's main agent");
    // The same value is not a rename.
    expect((await patch(actor(c, "owner-o"), primary.id, "Olive's main agent")).status).toBe(200);
    // An instance admin may.
    const admin = await patch(actor(c, "root-r", { isInstanceAdmin: true, memberships: [] }), primary.id, "Renamed by admin");
    expect(admin.status, JSON.stringify(admin.body)).toBe(200);
    expect(await nameOf(primary.id)).toBe("Renamed by admin");
    // An agent nobody has as primary is renamed as before.
    expect((await patch(actor(c, "member-m"), other.id, "Side agent 2")).status).toBe(200);
    expect(await nameOf(other.id)).toBe("Side agent 2");
  });

  it("refuses a config rollback that would rename a primary agent", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const agent = await plainAgent(c, "Rollback A");
    const route = (identity: Express.Request["actor"]) => request(app(identity));
    await route(actor(c, "owner-o")).patch(`/api/agents/${agent.id}`).send({ name: "Rollback B" }).expect(200);
    await route(actor(c, "owner-o")).patch(`/api/agents/${agent.id}`).send({ name: "Rollback C" }).expect(200);
    const revisions = await db.select().from(agentConfigRevisions).where(eq(agentConfigRevisions.agentId, agent.id)).orderBy(agentConfigRevisions.createdAt);
    const toB = revisions.find(revision => (revision.afterConfig as { name?: string }).name === "Rollback B")!;
    await db.insert(userCompanyPreferences).values({ companyId: c, userId: "owner-o", primaryAgentId: agent.id, primaryAgentInitialized: true });
    const refused = await route(actor(c, "owner-o")).post(`/api/agents/${agent.id}/config-revisions/${toB.id}/rollback`).send({});
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect(await nameOf(agent.id)).toBe("Rollback C");
    // Unique key: one preference row per person per organization.
    await expect(db.insert(userCompanyPreferences).values({ companyId: c, userId: "owner-o", primaryAgentId: agent.id })).rejects.toThrow();
    expect(await db.select().from(userCompanyPreferences).where(and(eq(userCompanyPreferences.companyId, c), eq(userCompanyPreferences.userId, "owner-o")))).toHaveLength(1);
  });

  it("sets a primary on hire only for a signed-in person, never for a board key", async () => {
    const c = await company(["key-k", "session-s"]);
    await person("key-k", "Key Holder"); await person("session-s", "Sam Session");
    await db.insert(principalPermissionGrants).values(["key-k", "session-s"].map(principalId => ({
      companyId: c, principalType: "user", principalId, permissionKey: "agents:create" })));
    const create = (identity: Express.Request["actor"], name: string) =>
      request(app(identity)).post(`/api/companies/${c}/agents`).send({ name, adapterType: "process", role: "general" });
    const primaryOf = async (userId: string) => (await db.select().from(userCompanyPreferences)
      .where(and(eq(userCompanyPreferences.companyId, c), eq(userCompanyPreferences.userId, userId))))[0]?.primaryAgentId ?? null;
    const keyed = await create(actor(c, "key-k", { source: "board_key" }), "Made by key");
    expect(keyed.status, JSON.stringify(keyed.body)).toBe(201);
    expect(await primaryOf("key-k")).toBeNull();
    // The control: a signed-in person's hire still becomes their primary.
    const signedIn = await create(actor(c, "session-s"), "Made by person");
    expect(signedIn.status, JSON.stringify(signedIn.body)).toBe(201);
    expect(await primaryOf("session-s")).toBe(signedIn.body.id);
  });

  const asActor = <T>(actorIdentity: Express.Request["actor"], work: () => Promise<T>) => runWithAttribution(attributionOf(actorIdentity), work);
  const bundle = (slug: string, name: string) => ({
    "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
    [`agents/${slug}/AGENTS.md`]: `---\nname: "${name}"\nrole: engineer\n---\nInitial instructions.`,
    ".paperclip.yaml": `schemaVersion: 7\nagents:\n  ${slug}:\n    adapterType: claude_local\n`,
  });
  const importInput = (companyId: string, slug: string, name: string, extra: Record<string, unknown> = {}) => ({
    source: { type: "inline" as const, files: bundle(slug, name) },
    include: { company: false, agents: true, projects: false, issues: false },
    target: { mode: "existing_company" as const, companyId }, collisionStrategy: "rename" as const,
    adapterOverrides: { [slug]: { adapterType: "claude_local" } }, ...extra,
  });
  const primaryOf = async (companyId: string, userId: string) => (await db.select().from(userCompanyPreferences)
    .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, userId))))[0]?.primaryAgentId ?? null;

  it("makes a primary from an imported agent only for a signed-in person, never for a board key", async () => {
    const c = await company(["key-k", "session-s"]);
    await person("key-k", "Key Holder"); await person("session-s", "Sam Session");
    const portability = companyPortabilityService(db);
    await asActor(actor(c, "key-k", { source: "board_key" }), () => portability.importBundle(importInput(c, "keyed-import", "Keyed import"), "key-k"));
    expect(await primaryOf(c, "key-k")).toBeNull();
    const made = await asActor(actor(c, "session-s"), () => portability.importBundle(importInput(c, "person-import", "Person import"), "session-s"));
    expect(made.agents.some(entry => entry.name === "Person import")).toBe(true);
    expect(await primaryOf(c, "session-s")).not.toBeNull();
  });

  it("refuses an import that renames a primary agent before it changes anything, and lets an instance admin do it", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const primary = await asActor(actor(c, "owner-o"), () => hire(c, "Imported twin", "owner-o"));
    const input = importInput(c, "imported-twin", "Imported twin", { collisionStrategy: "replace", nameOverrides: { "imported-twin": "Renamed by import" } });
    const portability = companyPortabilityService(db);
    await expect(asActor(actor(c, "owner-o"), () => portability.importBundle(input, "owner-o", { pauseAutomations: true }))).rejects.toMatchObject({ status: 403 });
    const after = (await db.select().from(agents).where(eq(agents.id, primary.id)))[0]!;
    expect(after.name).toBe("Imported twin");
    expect(after.lifecycleHolds).not.toContain("import");
    await asActor(actor(c, "root-r", { isInstanceAdmin: true, memberships: [] }), () => portability.importBundle(input, "root-r"));
    expect(await nameOf(primary.id)).toBe("Renamed by import");
  });

  it("keeps the name of a live primary agent against any service write, and leaves a hire waiting for approval free to be named", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const lifecycle = createAgentLifecycle(db);
    const live = await asActor(actor(c, "owner-o"), () => hire(c, "Live main", "owner-o"));
    // No request, no admin: a direct write cannot rename it.
    await expect(lifecycle.updateConfiguration(live.id, { name: "Sneaky" })).rejects.toMatchObject({ status: 403 });
    expect(await nameOf(live.id)).toBe("Live main");
    const pending = await asActor(actor(c, "owner-o"), () => lifecycle.requestHire(c, { name: "Waiting", adapterType: "process", status: "pending_approval" }, { createdByUserId: "owner-o" }));
    const renamed = await lifecycle.updateConfiguration(pending.id, { name: "Named at approval" }, { allowPendingApprovalConfigUpdate: true });
    expect(renamed?.name).toBe("Named at approval");
  });

  it("counts a primary agent only while its person is an active member: an archived member leaves the name free", async () => {
    const c = await company(["owner-o", "member-m"]);
    await person("owner-o", "Olive Owner"); await person("member-m", "Max Member");
    const primary = await asActor(actor(c, "owner-o"), () => hire(c, "Departed main", "owner-o"));
    const rename = (name: string) => request(app(actor(c, "member-m"))).patch(`/api/agents/${primary.id}`).send({ name });
    const setMembership = (status: string) => db.update(companyMemberships).set({ status })
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "owner-o")));
    expect((await rename("While active")).status).toBe(403);
    await setMembership("archived");
    const freed = await rename("After archive");
    expect(freed.status, JSON.stringify(freed.body)).toBe(200);
    expect(await nameOf(primary.id)).toBe("After archive");
    // The retained preference counts again if the person is restored.
    await setMembership("active");
    expect((await rename("After restore")).status).toBe(403);
    expect(await nameOf(primary.id)).toBe("After archive");
  });

  it("lets an import rename an agent whose only owner is an archived member", async () => {
    const c = await company(["owner-o", "member-m"]);
    await person("owner-o", "Olive Owner"); await person("member-m", "Max Member");
    await asActor(actor(c, "owner-o"), () => hire(c, "Archived twin", "owner-o"));
    await db.update(companyMemberships).set({ status: "archived" })
      .where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "owner-o")));
    const input = importInput(c, "archived-twin", "Archived twin", { collisionStrategy: "replace", nameOverrides: { "archived-twin": "Renamed by import" } });
    await asActor(actor(c, "member-m"), () => companyPortabilityService(db).importBundle(input, "member-m"));
    expect((await db.select({ name: agents.name }).from(agents).where(and(eq(agents.companyId, c), eq(agents.name, "Renamed by import"))))).toHaveLength(1);
  });

  it("never leaves an agent paused by an import that was refused because a primary was chosen meanwhile", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const target = await plainAgent(c, "Race twin");
    // The owner's choice commits in the same instant the import's pause does (a real database trigger stands in for the
    // concurrent request, so the interleaving is exact): the import's first look found nobody's primary.
    const fn = `race_choose_${target.id.replaceAll("-", "")}`;
    await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$ begin
      insert into user_company_preferences (company_id, user_id, primary_agent_id, primary_agent_initialized)
        values (new.company_id, 'owner-o', new.id, true) on conflict do nothing; return new; end $$`));
    await db.execute(sql.raw(`create trigger ${fn} after update on agents for each row
      when (new.id = '${target.id}' and jsonb_array_length(new.lifecycle_holds) > jsonb_array_length(old.lifecycle_holds)) execute function ${fn}()`));
    const input = importInput(c, "race-twin", "Race twin", { collisionStrategy: "replace", nameOverrides: { "race-twin": "Renamed in the race" } });
    const outcome = await asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(input, "owner-o", { pauseAutomations: true }))
      .then(() => ({ status: 200 }), (error: { status?: number }) => ({ status: error.status ?? 500 }));
    const after = (await db.select().from(agents).where(eq(agents.id, target.id)))[0]!;
    // Either the import renamed it (the choice came after) or it was refused and changed nothing, pause included.
    if (outcome.status === 403) {
      expect(after.name).toBe("Race twin");
      expect(after.lifecycleHolds).not.toContain("import");
      expect(after.status).not.toBe("paused");
    } else {
      expect(outcome.status).toBe(200);
      expect(after.name).toBe("Renamed in the race");
    }
  });
});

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
    // A person's Smarty is created by the setup-like account; the person then picks it as their own (as an instance
    // admin may: a member picks only an agent they created).
    const kates = await plainAgent(c, "Kay's main agent");
    await request(app(actor(c, "kay-k", { isInstanceAdmin: true }))).put(`/api/companies/${c}/primary-agent/me`).send({ primaryAgentId: kates.id }).expect(200);
    const listed = await request(app(actor(c, "viewer-v"))).get(`/api/companies/${c}/primary-agents`).expect(200);
    expect(listed.body.map((entry: { agentId: string }) => entry.agentId)).toEqual([kates.id]);
    expect(JSON.stringify(listed.body)).not.toContain(setupMade.id);
  });

  it("refuses a rename of a primary agent for its owner, for another member and for an instance admin, and leaves a non-primary agent alone", async () => {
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
    // An instance admin is refused too: the name is fixed for everyone.
    const admin = await patch(actor(c, "root-r", { isInstanceAdmin: true, memberships: [] }), primary.id, "Renamed by admin");
    expect(admin.status, JSON.stringify(admin.body)).toBe(403);
    expect(JSON.stringify(admin.body)).toContain("name is fixed");
    expect(await nameOf(primary.id)).toBe("Olive's main agent");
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

  it("never leaves an earlier target changed or paused when a later target of the same import is refused", async () => {
    const c = await company(["owner-o", "colleague-p"]);
    await person("owner-o", "Olive Owner"); await person("colleague-p", "Pat Colleague");
    const first = await plainAgent(c, "Twin A");
    const second = await plainAgent(c, "Twin B");
    // The colleague chooses the SECOND target as their primary at the instant the import pauses the first (a real
    // database trigger stands in for the concurrent request, so the interleaving is exact).
    const fn = `race_two_${first.id.replaceAll("-", "")}`;
    await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$ begin
      insert into user_company_preferences (company_id, user_id, primary_agent_id, primary_agent_initialized)
        values (new.company_id, 'colleague-p', '${second.id}', true) on conflict do nothing; return new; end $$`));
    await db.execute(sql.raw(`create trigger ${fn} after update on agents for each row
      when (new.id = '${first.id}' and jsonb_array_length(new.lifecycle_holds) > jsonb_array_length(old.lifecycle_holds)) execute function ${fn}()`));
    const files = {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
      "agents/twin-a/AGENTS.md": '---\nname: "Twin A"\nrole: engineer\n---\nA.',
      "agents/twin-b/AGENTS.md": '---\nname: "Twin B"\nrole: engineer\n---\nB.',
      ".paperclip.yaml": "schemaVersion: 7\nagents:\n  twin-a:\n    adapterType: claude_local\n  twin-b:\n    adapterType: claude_local\n",
    };
    const input = {
      source: { type: "inline" as const, files }, include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company" as const, companyId: c }, collisionStrategy: "replace" as const,
      adapterOverrides: { "twin-a": { adapterType: "claude_local" }, "twin-b": { adapterType: "claude_local" } },
      nameOverrides: { "twin-a": "Twin A renamed", "twin-b": "Twin B renamed" },
    };
    const outcome = await asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(input, "owner-o", { pauseAutomations: true }))
      .then(() => ({ status: 200 }), (error: { status?: number }) => ({ status: error.status ?? 500 }));
    const after = async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0]!;
    // All or nothing: either every target was renamed (the choice came after) or none was touched.
    if (outcome.status === 403) {
      expect((await after(first.id)).name).toBe("Twin A");
      expect((await after(first.id)).lifecycleHolds).not.toContain("import");
      expect((await after(second.id)).name).toBe("Twin B");
    } else {
      expect(outcome.status).toBe(200);
      expect((await after(first.id)).name).toBe("Twin A renamed");
      expect((await after(second.id)).name).toBe("Twin B renamed");
    }
  });

  it("does not offer an agent still being set up as a primary to choose", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const draft = (await db.insert(agents).values({ companyId: c, name: "Draft agent", adapterType: "process", lifecycleHolds: ["setup"], createdByUserId: "owner-o" }).returning())[0]!;
    const refused = await request(app(actor(c, "owner-o"))).put(`/api/companies/${c}/primary-agent/me`).send({ primaryAgentId: draft.id });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(await primaryOf(c, "owner-o")).toBeNull();
  });

  const twoTargets = (companyId: string) => ({
    source: { type: "inline" as const, files: {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
      "agents/twin-a/AGENTS.md": '---\nname: "Twin A"\nrole: engineer\n---\nA.',
      "agents/twin-b/AGENTS.md": '---\nname: "Twin B"\nrole: engineer\n---\nB.',
      ".paperclip.yaml": "schemaVersion: 7\nagents:\n  twin-a:\n    adapterType: claude_local\n  twin-b:\n    adapterType: claude_local\n",
    } },
    include: { company: false, agents: true, projects: false, issues: false },
    target: { mode: "existing_company" as const, companyId }, collisionStrategy: "replace" as const,
    adapterOverrides: { "twin-a": { adapterType: "claude_local" }, "twin-b": { adapterType: "claude_local" } },
    nameOverrides: { "twin-a": "Twin A renamed", "twin-b": "Twin B renamed" },
  });

  it("refuses a two-target import, changing and pausing neither, when a primary is chosen while its renames are being applied", async () => {
    const c = await company(["owner-o", "colleague-p"]);
    await person("owner-o", "Olive Owner"); await person("colleague-p", "Pat Colleague");
    const first = await plainAgent(c, "Twin A");
    const second = await plainAgent(c, "Twin B");
    // The colleague's choice holds the second agent's row lock, as choosing a primary does, then commits.
    let release!: () => void; const hold = new Promise<void>(resolve => { release = resolve; });
    let locked!: (pid: number) => void; const gotLock = new Promise<number>(resolve => { locked = resolve; });
    const choosing = db.transaction(async tx => {
      await tx.select().from(agents).where(eq(agents.id, second.id)).for("update");
      locked(Number((await tx.execute(sql`select pg_backend_pid() as pid`) as unknown as Array<{ pid: number }>)[0]!.pid));
      await hold;
      await tx.insert(userCompanyPreferences).values({ companyId: c, userId: "colleague-p", primaryAgentId: second.id, primaryAgentInitialized: true });
    });
    const choosingPid = await gotLock;
    const importing = asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(twoTargets(c), "owner-o", { pauseAutomations: true }))
      .then(() => ({ status: 200 }), (error: { status?: number }) => ({ status: error.status ?? 500 }));
    await expect.poll(async () => {
      const rows = await db.execute(sql`select count(*)::int as n from pg_stat_activity where ${choosingPid} = any(pg_blocking_pids(pid))`);
      return Number((rows as unknown as Array<{ n: number }>)[0]?.n ?? 0);
    }, { timeout: 20_000 }).toBeGreaterThan(0);
    release(); await choosing;
    expect((await importing).status).toBe(403);
    for (const [agent, name] of [[first, "Twin A"], [second, "Twin B"]] as const) {
      const row = (await db.select().from(agents).where(eq(agents.id, agent.id)))[0]!;
      expect(row.name).toBe(name);
      expect(row.lifecycleHolds).not.toContain("import");
      expect(row.status).not.toBe("paused");
    }
  });

  it("still renames and pauses every target of a clean two-target import", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const first = await plainAgent(c, "Twin A");
    const second = await plainAgent(c, "Twin B");
    await asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(twoTargets(c), "owner-o", { pauseAutomations: true }));
    const rows = await db.select().from(agents).where(eq(agents.companyId, c));
    expect(rows.find(row => row.id === first.id)).toMatchObject({ name: "Twin A renamed", lifecycleHolds: ["import"] });
    expect(rows.find(row => row.id === second.id)).toMatchObject({ name: "Twin B renamed", lifecycleHolds: ["import"] });
  });

  it("leaves every name unchanged when the import is refused for a bad blob after a valid rename", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const target = await plainAgent(c, "Imported twin");
    const input = importInput(c, "imported-twin", "Imported twin", { collisionStrategy: "replace", nameOverrides: { "imported-twin": "Renamed by import" } });
    const withBadBlob = { ...input, source: { ...input.source, files: { ...input.source.files, [`blobs/${"a".repeat(64)}`]: "not the content this name declares" } } };
    await expect(asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(withBadBlob, "owner-o", { pauseAutomations: true })))
      .rejects.toMatchObject({ status: 422 });
    expect(await nameOf(target.id)).toBe("Imported twin");
  });

  it("keeps a subordinate's manager link when the manager is renamed by the same import", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const lead = await plainAgent(c, "Lead");
    const files = {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
      "agents/lead/AGENTS.md": '---\nname: "Lead"\nrole: engineer\n---\nLead.',
      "agents/helper/AGENTS.md": '---\nname: "Helper"\nrole: engineer\n---\nHelper.',
      ".paperclip.yaml": 'schemaVersion: 7\nagents:\n  lead:\n    adapterType: claude_local\n  helper:\n    adapterType: claude_local\n    reportsToExistingAgentSlug: "lead"\n',
    };
    const input = {
      source: { type: "inline" as const, files }, include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company" as const, companyId: c }, collisionStrategy: "replace" as const,
      adapterOverrides: { lead: { adapterType: "claude_local" }, helper: { adapterType: "claude_local" } },
      nameOverrides: { lead: "Director" },
    };
    await asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(input, "owner-o"));
    const rows = await db.select().from(agents).where(eq(agents.companyId, c));
    expect(rows.find(row => row.id === lead.id)?.name).toBe("Director");
    expect(rows.find(row => row.name === "Helper")?.reportsTo).toBe(lead.id);
  });

  it("leaves every name unchanged, and a retry makes no duplicate, when an agent's adapter is refused after a valid rename", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const target = await plainAgent(c, "Imported twin");
    const files = {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
      "agents/imported-twin/AGENTS.md": '---\nname: "Imported twin"\nrole: engineer\n---\nTwin.',
      // An installed adapter the preview accepts but whose preparation refuses: opencode_local needs a model.
      ".paperclip.yaml": "schemaVersion: 7\nagents:\n  imported-twin:\n    adapterType: opencode_local\n",
    };
    const input = {
      source: { type: "inline" as const, files }, include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company" as const, companyId: c }, collisionStrategy: "replace" as const,
      adapterOverrides: { "imported-twin": { adapterType: "opencode_local", runner: "legacy" as const } },
      nameOverrides: { "imported-twin": "Renamed by import" },
    };
    const run = () => asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(input, "owner-o"));
    await expect(run()).rejects.toMatchObject({ status: 422 });
    expect(await nameOf(target.id)).toBe("Imported twin");
    await expect(run()).rejects.toMatchObject({ status: 422 });
    const rows = await db.select().from(agents).where(eq(agents.companyId, c));
    expect(rows.map(row => row.name)).toEqual(["Imported twin"]);
  });

  // A value supplied through the import's inputs is bound into the agent's config before its runner is chosen, so the
  // checks made before the renames must decide on that same config.
  const inputsBundle = (adapterType: string, config: string, key: string, value: string) => ({
    files: {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
      "agents/imported-twin/AGENTS.md": '---\nname: "Imported twin"\nrole: engineer\n---\nTwin.',
      ".paperclip.yaml": ["schema: paperclip/v1", "agents:", "  imported-twin:", "    adapter:", `      type: ${adapterType}`, "      config:", config,
        "    inputs:", "      env:", `        ${key}:`, "          kind: plain", "          requirement: required", ""].join("\n"),
    },
    secretValues: { [`agent:imported-twin:${key}`]: value },
  });
  const inputsImport = (companyId: string, bundle: ReturnType<typeof inputsBundle>, adapterType: string, runner?: "paperclip" | "legacy") => ({
    source: { type: "inline" as const, files: bundle.files }, include: { company: false, agents: true, projects: false, issues: false },
    target: { mode: "existing_company" as const, companyId }, collisionStrategy: "replace" as const,
    adapterOverrides: { "imported-twin": { adapterType, ...(runner ? { runner } : {}) } },
    nameOverrides: { "imported-twin": "Renamed by import" }, secretValues: bundle.secretValues,
  });

  it("accepts an import whose model comes from a plain input bound into a Bedrock-routed Claude config", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const target = await plainAgent(c, "Imported twin");
    const bundle = inputsBundle("claude_local", "        env:\n          CLAUDE_CODE_USE_BEDROCK:\n            type: plain\n            value: \"1\"", "ANTHROPIC_MODEL", "claude-sonnet-5-5");
    await asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(inputsImport(c, bundle, "claude_local", "paperclip"), "owner-o"));
    expect(await nameOf(target.id)).toBe("Renamed by import");
  });

  it("refuses, with every name unchanged, an import whose supplied input makes the runner choice fail, and a corrected retry makes no duplicate", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const target = await plainAgent(c, "Imported twin");
    const refusing = inputsBundle("codex_local", "        {}", "PAPERCLIP_CODEX_ACP_NETWORK_ACCESS", "false");
    await expect(asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(inputsImport(c, refusing, "codex_local", "paperclip"), "owner-o")))
      .rejects.toMatchObject({ status: 422 });
    expect(await nameOf(target.id)).toBe("Imported twin");
    const corrected = inputsBundle("codex_local", "        {}", "PAPERCLIP_CODEX_ACP_NETWORK_ACCESS", "true");
    await asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(inputsImport(c, corrected, "codex_local", "paperclip"), "owner-o"));
    const rows = await db.select().from(agents).where(eq(agents.companyId, c));
    expect(rows.map(row => row.name)).toEqual(["Renamed by import"]);
  });

  it("refuses, with every name unchanged, an import whose supplied input is a redacted placeholder, and the corrected retry makes no duplicate", async () => {
    const c = await company(["owner-o"]);
    await person("owner-o", "Olive Owner");
    const target = await plainAgent(c, "Imported twin");
    const placeholder = inputsBundle("claude_local", "        {}", "ANTHROPIC_MODEL", "***REDACTED***");
    await expect(asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(inputsImport(c, placeholder, "claude_local", "legacy"), "owner-o")))
      .rejects.toMatchObject({ status: 422 });
    expect(await nameOf(target.id)).toBe("Imported twin");
    const corrected = inputsBundle("claude_local", "        {}", "ANTHROPIC_MODEL", "claude-sonnet-5-5");
    await asActor(actor(c, "owner-o"), () => companyPortabilityService(db).importBundle(inputsImport(c, corrected, "claude_local", "legacy"), "owner-o"));
    const rows = await db.select().from(agents).where(eq(agents.companyId, c));
    expect(rows.map(row => row.name)).toEqual(["Renamed by import"]);
  });
});

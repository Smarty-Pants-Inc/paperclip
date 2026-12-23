import { join } from "node:path";
import { randomUUID } from "node:crypto";
import express, { type Request } from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, plugins, principalPermissionGrants, type Db } from "@paperclipai/db";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { companyRoutes } from "../routes/companies.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A reserved place takes room from every company on the server, so only an admin of the whole server gives one. The real
// routes and the real export and import, on real PostgreSQL.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("who can reserve places for an agent", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const storage = createStorageService(createLocalDiskStorageProvider(join(process.env.PAPERCLIP_HOME!, "storage")));
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("reserved-runs-setting-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function company(reservedRuns?: number) {
    const userId = `user-${randomUUID()}`, companyId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: `S${companyId.slice(0, 6)}`, defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const heartbeat = { enabled: false, maxConcurrentRuns: 5, ...(reservedRuns === undefined ? {} : { reservedRuns }) };
    const add = async (name: string, role: string) => (await db.insert(agents).values({ companyId, name, role, status: "idle",
      adapterType: "codex_local", adapterConfig: { model: "gpt-5" }, permissions: { canCreateAgents: true }, runtimeConfig: { heartbeat } }).returning())[0]!;
    const lead = await add("Lead", "ceo"), mail = await add("Mail", "engineer");
    await db.insert(companyMemberships).values([lead, mail].map(agent => ({ companyId, principalType: "agent" as const, principalId: agent.id, status: "active" as const })));
    // The agent that asks may change other agents' settings, so only the number itself can be what refuses it.
    await db.insert(principalPermissionGrants).values((["agents:configure", "agents:create"] as const).map(permissionKey => ({ companyId, principalType: "agent" as const,
      principalId: lead.id, permissionKey })));
    await db.insert(principalPermissionGrants).values((["agents:configure", "agents:create"] as const).map(permissionKey => ({ companyId, principalType: "user" as const,
      principalId: userId, permissionKey })));
    const app = (actor: Request["actor"]) => {
      const server = express();
      server.use(express.json());
      server.use((req, _res, next) => { req.actor = actor; next(); });
      server.use("/api/companies", companyRoutes(db, storage));
      server.use("/api", agentRoutes(db), approvalRoutes(db));
      server.use(errorHandler);
      return server;
    };
    const saved = async (id: string) => ((await db.select().from(agents).where(eq(agents.id, id)))[0]!.runtimeConfig as { heartbeat: Record<string, unknown> }).heartbeat;
    const person = (isInstanceAdmin: boolean): Request["actor"] => ({ type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin,
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] });
    return { companyId, userId, lead, mail, heartbeat, saved, member: app(person(false)), admin: app(person(true)),
      board: app({ type: "board", source: "local_implicit", userId, companyIds: [companyId] }),
      agent: app({ type: "agent", source: "agent_key", agentId: lead.id, companyId }) };
  }

  it("lets an admin of the server set a whole number from 0 to 10, and nothing else", async () => {
    const f = await company();
    const save = (reservedRuns: unknown) => request(f.board).patch(`/api/agents/${f.mail.id}`).send({ runtimeConfig: { heartbeat: { ...f.heartbeat, reservedRuns } } });
    for (const wrong of [11, -1, 1.5, "2", null, true]) expect((await save(wrong)).status, String(wrong)).toBe(400);
    expect((await f.saved(f.mail.id)).reservedRuns).toBeUndefined();
    expect((await save(4)).status).toBe(200);
    expect(await f.saved(f.mail.id)).toEqual({ ...f.heartbeat, reservedRuns: 4 });
    expect((await save(0)).status).toBe(200);
  }, 60_000);

  it("refuses an owner of the company who is no admin of the server, and lets a change of other settings through", async () => {
    const f = await company(2);
    const save = (who: typeof f.member, heartbeat: object) => request(who).patch(`/api/agents/${f.mail.id}`).send({ runtimeConfig: { heartbeat } });
    for (const reservedRuns of [3, 1, 0]) {
      const refused = await save(f.member, { ...f.heartbeat, reservedRuns });
      expect(refused.status).toBe(403);
      expect(refused.body.error).toContain("Guaranteed runs");
    }
    expect((await save(f.member, { enabled: false })).status).toBe(403);
    expect(await f.saved(f.mail.id)).toEqual(f.heartbeat);
    expect((await save(f.member, { ...f.heartbeat, maxConcurrentRuns: 4 })).status).toBe(200);
    expect((await save(f.admin, { ...f.heartbeat, reservedRuns: 3 })).status).toBe(200);
    expect((await f.saved(f.mail.id)).reservedRuns).toBe(3);
    const created = { name: "Helper", role: "engineer", adapterType: "codex_local", adapterConfig: { model: "gpt-5" }, runtimeConfig: { heartbeat: { enabled: false, reservedRuns: 1 } } };
    for (const path of ["agents", "agent-hires"]) expect((await request(f.member).post(`/api/companies/${f.companyId}/${path}`).send(created)).status).toBe(403);
    expect((await request(f.member).post(`/api/companies/${f.companyId}/approvals`).send({ type: "hire_agent", payload: created })).status).toBe(403);
    expect((await request(f.admin).post(`/api/companies/${f.companyId}/agents`).send(created)).status).toBe(201);
  }, 60_000);

  it("takes the number from an imported file only when an admin of the server imports it", async () => {
    const source = await company(4), f = await company(2);
    const exported = await companyPortabilityService(db, storage).exportBundle(source.companyId, { include: { company: false, agents: true, projects: false, issues: false } });
    const bring = (who: typeof f.member, collisionStrategy: "rename" | "replace") => request(who).post("/api/companies/import").send({
      source: { type: "inline", rootPath: exported.rootPath, files: exported.files }, include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company", companyId: f.companyId }, agents: "all", collisionStrategy });
    const numbers = async () => (await db.select().from(agents).where(eq(agents.companyId, f.companyId)))
      .map(agent => (agent.runtimeConfig as { heartbeat: { reservedRuns?: number } }).heartbeat.reservedRuns ?? null).sort();
    const added = await bring(f.member, "rename");
    expect(added.status, JSON.stringify(added.body).slice(0, 300)).toBe(200);
    expect(await numbers()).toEqual([2, 2, null, null]);
    // An agent that has a number keeps it when a member replaces the agent.
    expect((await bring(f.member, "replace")).status).toBe(200);
    expect(await numbers()).toEqual([2, 2, null, null]);
    expect((await bring(f.admin, "replace")).status).toBe(200);
    expect(await numbers()).toEqual([4, 4, null, null]);
  }, 60_000);

  it("refuses an agent's change for itself and for another, and lets one that keeps the number through", async () => {
    const f = await company(2);
    const save = (id: string, heartbeat: object) => request(f.agent).patch(`/api/agents/${id}`).send({ runtimeConfig: { heartbeat } });
    for (const id of [f.lead.id, f.mail.id]) {
      for (const reservedRuns of [3, 1, 0]) expect((await save(id, { ...f.heartbeat, reservedRuns })).status).toBe(403);
      // A save replaces the whole runtimeConfig, so leaving the number out would remove it.
      const partial = await save(id, { enabled: false, maxConcurrentRuns: 3 });
      expect(partial.status).toBe(403);
      expect(partial.body.error).toContain("reservedRuns");
      expect(await f.saved(id)).toEqual(f.heartbeat);
      expect((await save(id, { ...f.heartbeat, maxConcurrentRuns: 3 })).status).toBe(200);
      expect(await f.saved(id)).toEqual({ ...f.heartbeat, maxConcurrentRuns: 3 });
      // A request that says nothing about the runtimeConfig keeps it.
      expect((await request(f.agent).patch(`/api/agents/${id}`).send({ capabilities: "Reads mail" })).status).toBe(200);
      expect((await f.saved(id)).reservedRuns).toBe(2);
    }
    const none = await company();
    expect((await request(none.agent).patch(`/api/agents/${none.lead.id}`).send({ runtimeConfig: { heartbeat: { enabled: false } } })).status).toBe(200);
  }, 60_000);

  it("refuses an agent that restores an older revision with another number", async () => {
    const f = await company();
    const save = (reservedRuns: number) => request(f.board).patch(`/api/agents/${f.mail.id}`).send({ runtimeConfig: { heartbeat: { ...f.heartbeat, reservedRuns } } });
    expect((await save(4)).status).toBe(200);
    const [revision] = (await request(f.board).get(`/api/agents/${f.mail.id}/config-revisions`)).body;
    expect((await save(1)).status).toBe(200);
    expect((await request(f.agent).post(`/api/agents/${f.mail.id}/config-revisions/${revision.id}/rollback`)).body.error).toContain("reservedRuns");
    expect((await f.saved(f.mail.id)).reservedRuns).toBe(1);
    expect((await request(f.board).post(`/api/agents/${f.mail.id}/config-revisions/${revision.id}/rollback`)).status).toBe(200);
    expect((await f.saved(f.mail.id)).reservedRuns).toBe(4);
  }, 60_000);

  it("refuses an agent that hires, creates or proposes an agent with reserved places", async () => {
    const f = await company();
    const hire = (reservedRuns?: number) => ({ name: `Helper ${randomUUID()}`, role: "engineer", adapterType: "codex_local",
      adapterConfig: { model: "gpt-5" }, runtimeConfig: { heartbeat: { enabled: false, ...(reservedRuns === undefined ? {} : { reservedRuns }) } } });
    const names = async () => (await db.select({ name: agents.name }).from(agents).where(eq(agents.companyId, f.companyId))).length;
    for (const path of ["agents", "agent-hires"]) {
      const refused = await request(f.agent).post(`/api/companies/${f.companyId}/${path}`).send(hire(3));
      expect(refused.status).toBe(403);
      expect(refused.body.error).toContain("reservedRuns");
    }
    expect(await names()).toBe(2);
    const propose = (payload: object) => request(f.agent).post(`/api/companies/${f.companyId}/approvals`)
      .send({ type: "hire_agent", requestedByAgentId: f.lead.id, payload });
    expect((await propose(hire(3))).status).toBe(403);
    const proposal = await propose(hire());
    expect(proposal.status).toBe(201);
    expect((await request(f.board).post(`/api/approvals/${proposal.body.id}/request-revision`).send({ decisionNote: "Again" })).status).toBe(200);
    expect((await request(f.agent).post(`/api/approvals/${proposal.body.id}/resubmit`).send({ payload: hire(3) })).status).toBe(403);
    expect((await request(f.agent).post(`/api/approvals/${proposal.body.id}/resubmit`).send({ payload: hire() })).status).toBe(200);
  }, 60_000);

  it("keeps the number through an admin's export and import, and drops it in the import that agents can use", async () => {
    const f = await company(4);
    const portability = companyPortabilityService(db, storage);
    const include = { company: true, agents: true, projects: false, issues: false };
    const exported = await portability.exportBundle(f.companyId, { include });
    const source = { type: "inline" as const, rootPath: exported.rootPath, files: exported.files };
    const numbers = async (companyId: string) => (await db.select().from(agents).where(eq(agents.companyId, companyId)))
      .map(agent => (agent.runtimeConfig as { heartbeat: { reservedRuns?: number } }).heartbeat.reservedRuns ?? null);
    const copy = await portability.importBundle({ source, include, target: { mode: "new_company", newCompanyName: "Copy" }, agents: "all",
      collisionStrategy: "rename" }, f.userId);
    expect(await numbers(copy.company.id)).toEqual([4, 4]);
    const other = await company();
    await portability.importBundle({ source, include: { ...include, company: false }, target: { mode: "existing_company", companyId: other.companyId },
      agents: "all", collisionStrategy: "rename" }, other.userId, { mode: "agent_safe", sourceCompanyId: other.companyId });
    expect(await numbers(other.companyId)).toEqual([null, null, null, null]);
  }, 60_000);

  it("keeps a waiting agent's number when an approval is applied later, whatever that proposal says", async () => {
    const f = await company();
    await db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, f.companyId));
    const settings = (reservedRuns?: number) => ({ role: "engineer", adapterType: "codex_local", adapterConfig: { model: "gpt-5" },
      runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 5, ...(reservedRuns === undefined ? {} : { reservedRuns }) } } });
    const propose = (who: typeof f.member, payload: object) => request(who).post(`/api/companies/${f.companyId}/approvals`).send({ type: "hire_agent", payload });
    const approve = async (id: string) => {
      const approved = await request(f.member).post(`/api/approvals/${id}/approve`).send({});
      expect(approved.status, JSON.stringify(approved.body).slice(0, 300)).toBe(200);
    };
    // [who hires, with this number; who files a second proposal for the waiting agent, with this number]
    for (const [hires, saved, proposes, later] of [[f.admin, 3, f.member, undefined], [f.member, undefined, f.admin, 3], [f.admin, 1, f.admin, 4]] as const) {
      const name = `Helper ${randomUUID()}`;
      const waiting = await request(hires).post(`/api/companies/${f.companyId}/agent-hires`).send({ name, ...settings(saved) });
      expect(waiting.status, JSON.stringify(waiting.body).slice(0, 300)).toBe(201);
      const id = waiting.body.agent.id as string;
      const second = settings(later);
      const proposal = await propose(proposes, { name, agentId: id, ...second, runtimeConfig: { heartbeat: { ...second.runtimeConfig.heartbeat, maxConcurrentRuns: 4 } } });
      expect(proposal.status, JSON.stringify(proposal.body).slice(0, 300)).toBe(201);
      await approve(proposal.body.id);
      expect(await f.saved(id), `hired with ${saved}, proposed ${later}`).toEqual({ ...settings(saved).runtimeConfig.heartbeat, maxConcurrentRuns: 4 });
    }
    // Approving a proposal without a waiting agent makes the agent, with none of the proposal's runtimeConfig.
    const name = `Helper ${randomUUID()}`;
    expect((await propose(f.member, { name, ...settings(2) })).status).toBe(403);
    await approve((await propose(f.admin, { name, ...settings(2) })).body.id);
    const [made] = await db.select().from(agents).where(eq(agents.name, name));
    expect((await f.saved(made!.id)).reservedRuns).toBeUndefined();
  }, 60_000);

  it("ignores a number in a plug-in's manifest, and keeps the agent's own when the plug-in resets it", async () => {
    const f = await company();
    for (const requireBoardApprovalForNewAgents of [false, true]) {
      await db.update(companies).set({ requireBoardApprovalForNewAgents }).where(eq(companies.id, f.companyId));
      const pluginId = randomUUID(), key = `test.reserved-${pluginId}`, displayName = `Keeper ${pluginId.slice(0, 8)}`;
      const manifest = { id: key, apiVersion: 1, version: "0.1.0", displayName: "Reserved", description: "Test", author: "Test", categories: ["automation"],
        capabilities: ["agents.managed"], entrypoints: { worker: "./dist/worker.js" }, agents: [{ agentKey: "keeper", displayName, role: "engineer",
          adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 5, reservedRuns: 9 } } }] } as unknown as PaperclipPluginManifestV1;
      await db.insert(plugins).values({ id: pluginId, pluginKey: key, packageName: key, version: "0.1.0", apiVersion: 1, categories: manifest.categories,
        manifestJson: manifest, status: "ready", installOrder: 1 });
      const bus = { forPlugin: () => ({ emit: async () => {}, subscribe: () => {} }) } as unknown as Parameters<typeof buildHostServices>[3];
      const host = buildHostServices(db, pluginId, key, bus, undefined, { manifest });
      const params = { companyId: f.companyId, agentKey: "keeper" };
      const made = await host.agents.managedReconcile(params);
      expect(await f.saved(made.agentId!)).toEqual({ enabled: false, maxConcurrentRuns: 5 });
      if (made.approvalId) expect((await request(f.member).post(`/api/approvals/${made.approvalId}/approve`).send({})).status).toBe(200);
      expect((await f.saved(made.agentId!)).reservedRuns).toBeUndefined();
      expect((await request(f.admin).patch(`/api/agents/${made.agentId}`).send({ runtimeConfig: { heartbeat: { enabled: false, maxConcurrentRuns: 7, reservedRuns: 4 } } })).status).toBe(200);
      expect((await host.agents.managedReset(params)).status).toBe("reset");
      expect(await f.saved(made.agentId!)).toEqual({ enabled: false, maxConcurrentRuns: 5, reservedRuns: 4 });
    }
  }, 60_000);

  it("refuses a member who goes back to an earlier version with another number or none", async () => {
    const f = await company();
    const save = (who: typeof f.member, heartbeat: object) => request(who).patch(`/api/agents/${f.mail.id}`).send({ runtimeConfig: { heartbeat } });
    const newest = async () => (await request(f.admin).get(`/api/agents/${f.mail.id}/config-revisions`)).body[0].id as string;
    const back = (who: typeof f.member, id: string) => request(who).post(`/api/agents/${f.mail.id}/config-revisions/${id}/rollback`);
    expect((await save(f.member, { ...f.heartbeat, maxConcurrentRuns: 4 })).status).toBe(200);
    const none = await newest();
    expect((await save(f.admin, { ...f.heartbeat, reservedRuns: 4 })).status).toBe(200);
    const four = await newest();
    expect((await save(f.admin, { ...f.heartbeat, reservedRuns: 1 })).status).toBe(200);
    for (const id of [none, four]) expect((await back(f.member, id)).status).toBe(403);
    expect(await f.saved(f.mail.id)).toEqual({ ...f.heartbeat, reservedRuns: 1 });
    // The same number, other settings: a member may go back.
    expect((await save(f.member, { ...f.heartbeat, maxConcurrentRuns: 2, reservedRuns: 1 })).status).toBe(200);
    const same = await newest();
    expect((await save(f.member, { ...f.heartbeat, maxConcurrentRuns: 3, reservedRuns: 1 })).status).toBe(200);
    expect((await back(f.member, same)).status).toBe(200);
    expect(await f.saved(f.mail.id)).toEqual({ ...f.heartbeat, maxConcurrentRuns: 2, reservedRuns: 1 });
  }, 60_000);

  it("holds for what the text of the tab \"Advanced\" sends, and for a copy of an agent or a company", async () => {
    const f = await company(2);
    // The tab sends each changed part of the text whole, with the revision it was read at.
    const text = async (who: typeof f.member, heartbeat: object) => request(who).patch(`/api/agents/${f.mail.id}`).send({ runtimeConfig: { heartbeat },
      expectedConfigurationRevision: (await request(who).get(`/api/agents/${f.mail.id}/configuration`)).body.configurationRevision });
    const { reservedRuns: _number, ...without } = f.heartbeat;
    for (const heartbeat of [{ ...without, reservedRuns: 5 }, without]) expect((await text(f.member, heartbeat)).status).toBe(403);
    expect((await text(f.member, { ...f.heartbeat, maxConcurrentRuns: 4 })).status).toBe(200);
    expect((await text(f.admin, { ...f.heartbeat, reservedRuns: 5 })).status).toBe(200);
    expect((await f.saved(f.mail.id)).reservedRuns).toBe(5);
    const copy = { name: "Mail 2", role: "engineer", adapterType: "codex_local", adapterConfig: { model: "gpt-5" }, runtimeConfig: { heartbeat: await f.saved(f.mail.id) } };
    expect((await request(f.member).post(`/api/companies/${f.companyId}/agents`).send(copy)).status).toBe(403);
    const include = { company: true, agents: true, projects: false, issues: false };
    const exported = await companyPortabilityService(db, storage).exportBundle(f.companyId, { include });
    const count = async () => (await db.select({ id: companies.id }).from(companies)).length;
    const before = await count();
    const copied = await request(f.member).post("/api/companies/import").send({ source: { type: "inline", rootPath: exported.rootPath, files: exported.files }, include,
      target: { mode: "new_company", newCompanyName: "Copy" }, agents: "all", collisionStrategy: "rename" });
    expect(copied.status, JSON.stringify(copied.body).slice(0, 300)).toBe(403);
    expect(await count()).toBe(before);
  }, 60_000);

  it.each(["left out", "as it is saved"] as const)("lets a member finish a setup draft whose number an admin has set, with the number %s", async sent => {
    const f = await company();
    const setupId = randomUUID(), base = { name: "Mail 2", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } };
    const draft = await request(f.member).post(`/api/companies/${f.companyId}/agents`).send({ ...base, setupId, runtimeConfig: { heartbeat: f.heartbeat } });
    expect(draft.status, JSON.stringify(draft.body).slice(0, 300)).toBe(201);
    const set = await request(f.admin).patch(`/api/agents/${setupId}`).send({ runtimeConfig: { heartbeat: { ...f.heartbeat, reservedRuns: 4 } } });
    expect(set.status, JSON.stringify(set.body).slice(0, 300)).toBe(200);
    const finish = (heartbeat: object) => request(f.member).post(`/api/companies/${f.companyId}/agent-hires`)
      .send({ ...base, setupAgentId: setupId, runtimeConfig: { heartbeat } });
    for (const reservedRuns of [5, 0]) expect((await finish({ ...f.heartbeat, reservedRuns })).status, String(reservedRuns)).toBe(403);
    const finished = await finish({ ...f.heartbeat, maxConcurrentRuns: 3, ...(sent === "left out" ? {} : { reservedRuns: 4 }) });
    expect(finished.status, JSON.stringify(finished.body).slice(0, 300)).toBe(201);
    expect(await f.saved(setupId)).toMatchObject({ maxConcurrentRuns: 3, reservedRuns: 4 });
  }, 60_000);

  it.each(["saves other settings", "goes back to an earlier version"] as const)("keeps the number that an admin sets while a member %s", async how => {
    const f = await company(2);
    const save = (maxConcurrentRuns: number) => request(f.member).patch(`/api/agents/${f.mail.id}`).send({ runtimeConfig: { heartbeat: { ...f.heartbeat, maxConcurrentRuns } } });
    expect((await save(3)).status).toBe(200);
    const earlier = (await request(f.admin).get(`/api/agents/${f.mail.id}/config-revisions`)).body[0].id as string;
    expect((await save(4)).status).toBe(200);
    // The admin's change is written, but not yet committed: the member's request has read the old number and waits for the row.
    let answer!: Promise<request.Response>;
    await db.transaction(async tx => {
      await tx.update(agents).set({ runtimeConfig: { heartbeat: { ...f.heartbeat, maxConcurrentRuns: 4, reservedRuns: 6 } } }).where(eq(agents.id, f.mail.id));
      answer = (how === "saves other settings" ? save(3) : request(f.member).post(`/api/agents/${f.mail.id}/config-revisions/${earlier}/rollback`)).then(response => response);
      await expect.poll(async () => Number((await db.execute(sql`select count(*) as waiting from pg_stat_activity where datname = current_database()
        and wait_event_type = 'Lock'`) as unknown as Array<{ waiting: string }>)[0]!.waiting), { timeout: 20_000 }).toBeGreaterThan(0);
    });
    const { status, body } = await answer;
    expect(status, JSON.stringify(body).slice(0, 300)).toBe(200);
    expect(await f.saved(f.mail.id)).toEqual({ ...f.heartbeat, maxConcurrentRuns: 3, reservedRuns: 6 });
  }, 60_000);
});

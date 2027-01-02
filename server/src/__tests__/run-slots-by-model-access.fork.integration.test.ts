import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, instanceSettings, instanceUserRoles, principalPermissionGrants, type Db } from "@paperclipai/db";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { errorHandler } from "../middleware/error-handler.js";
import { accessService } from "../services/access.js";
import { agentJoinGrantsFromDefaults } from "../services/invite-grants.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const key = "run_slots:manage";
const grant = { permissionKey: key, enabled: true, scope: { instanceWide: true } };
const permission = (id: string) => `/api/agents/${id}/permission-grants`;
const slots = (id: string) => `/api/companies/${id}/run-slots-by-model`;
const general = "/api/instance/settings/general";

describe("admin delegation of instance model slots", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const admin = randomUUID(), member = randomUUID(), companyId = randomUUID(), second = randomUUID();
  const agentId = randomUUID(), report = randomUUID(), foreign = randomUUID();
  const path = slots(companyId);
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("run-slots-access");
    db = createDb(database.connectionString, { maxConnections: 8 });
    await db.insert(authUsers).values([admin, member].map(id => ({ id, name: id, email: `${id}@paperclip.test`, createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(instanceUserRoles).values({ userId: admin, role: "instance_admin" });
    await db.insert(companies).values([{ id: companyId, name: "One", issuePrefix: "ONE" }, { id: second, name: "Two", issuePrefix: "TWO" }]);
    await db.insert(agents).values([{ id: agentId, companyId, name: "Operator", role: "ceo" },
      { id: report, companyId, name: "Report", reportsTo: agentId }, { id: foreign, companyId: second, name: "Other" }]);
    await db.insert(companyMemberships).values([...[admin, member].map(principalId => ({ companyId, principalType: "user", principalId, membershipRole: "owner" })),
      ...[agentId, report, foreign].map(principalId => ({ companyId: principalId === foreign ? second : companyId, principalType: "agent", principalId, membershipRole: "member" }))]
      .map(row => ({ ...row, status: "active" })));
    await db.insert(activityLog).values({ companyId, entityType: "agent", entityId: report, action: "agent.created", actorType: "agent", actorId: agentId });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: member, permissionKey: "users:manage_permissions" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  beforeEach(async () => {
    await db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.permissionKey, key));
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, agentId));
    await db.update(companyMemberships).set({ status: "active" }).where(eq(companyMemberships.principalId, agentId));
    await db.delete(instanceSettings);
  });
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  function api(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json(), (req, _res, next) => { req.actor = { ...actor }; next(); });
    app.use("/api", agentPermissionGrantRoutes(db), instanceSettingsRoutes(db), errorHandler);
    return request(app);
  }
  const board = (userId = admin) => api({ type: "board", source: "session", userId, isInstanceAdmin: userId === admin, companyIds: [companyId, second] });
  const agent = (id = agentId) => api({ type: "agent", source: "agent_key", agentId: id, companyId: id === foreign ? second : companyId });
  const delegate = () => board().patch(permission(agentId)).send(grant).expect(200);

  it("merges individual keys across both endpoints and audits the actor and exact transition", async () => {
    await board().get(path).expect(200, {});
    const initial = { claude: 4, gpt: 2, claudeHelpers: 0 };
    await board().patch(path).send(initial).expect(200, initial);
    await delegate();
    await agent().get(path).expect(200, initial);
    await agent().patch(path).send({ gpt: null }).expect(200, { claude: 4, claudeHelpers: 0 });
    const changed = await board().patch(general).send({ runSlotsByModel: { claude: null, gpt: 3 } }).expect(200);
    expect(changed.body.runSlotsByModel).toEqual({ claudeHelpers: 0, gpt: 3 });
    await agent().get(path).expect(200, { claudeHelpers: 0, gpt: 3 });
    await board().get(slots(second)).expect(200, { claudeHelpers: 0, gpt: 3 });
    await agent().patch(general).send({ runSlotsByModel: { gpt: 9 } }).expect(403);
    const logs = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "instance_settings")));
    expect(logs).toEqual(expect.arrayContaining([
      expect.objectContaining({ actorId: agentId, actorType: "agent", details: expect.objectContaining({ old: initial, new: { claude: 4, claudeHelpers: 0 } }) }),
      expect.objectContaining({ actorId: admin, actorType: "user", details: expect.objectContaining({ old: { claude: 4, claudeHelpers: 0 }, new: { claudeHelpers: 0, gpt: 3 } }) }),
    ]));
  });

  it("keeps concurrent writes to different keys, even on first use and beside a general save", async () => {
    await delegate();
    // The grant audit can initialize settings while redacting its event. Exercise the first-save upsert too.
    await db.delete(instanceSettings);
    await Promise.all([
      agent().patch(path).send({ gpt: 2 }).expect(200),
      board().patch(general).send({ runSlotsByModel: { claude: 3 } }).expect(200),
      board().patch(path).send({ claudeHelpers: 1 }).expect(200),
      board().patch(general).send({ censorUsernameInLogs: true }).expect(200),
    ]);
    const [row] = await db.select().from(instanceSettings);
    expect(row!.general).toMatchObject({ censorUsernameInLogs: true, runSlotsByModel: { gpt: 2, claude: 3, claudeHelpers: 1 } });
  });

  it("defaults to no role, requires the named active principal, and notices revocation", async () => {
    await agent().get(path).expect(403);
    await board(member).patch(path).send({ gpt: 1 }).expect(403);
    await board(member).get(path).expect(403);
    await delegate();
    await agent(report).get(path).expect(403);
    await agent(report).patch(path).send({ gpt: 1 }).expect(403);
    await agent(foreign).get(path).expect(403);
    await agent().get(slots(second)).expect(403);
    await agent().get(path).expect(200);
    await board().patch(permission(agentId)).send({ permissionKey: key, enabled: false }).expect(200);
    await agent().get(path).expect(403);
    await agent().patch(path).send({ gpt: 1 }).expect(403);
    await delegate();
    await db.update(companyMemberships).set({ status: "suspended" }).where(eq(companyMemberships.principalId, agentId));
    await agent().get(path).expect(403);
  });

  it("requires the instance-wide scope even for a stored grant and accepts no implicit delegation", async () => {
    await board().patch(permission(agentId)).send({ permissionKey: key, enabled: true }).expect(400);
    await board(member).patch(permission(agentId)).send(grant).expect(403);
    await agent().patch(permission(agentId)).send(grant).expect(403);
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: agentId, permissionKey: key, scope: null });
    await agent().get(path).expect(403);
    await db.update(principalPermissionGrants).set({ scope: { instanceWide: true, agentId } }).where(eq(principalPermissionGrants.permissionKey, key));
    await agent().get(path).expect(403);
    await delegate();
    await agent().patch(permission(report)).send(grant).expect(403);
    await agent().patch(permission(agentId)).send({ permissionKey: key, enabled: false }).expect(403);
    expect(agentJoinGrantsFromDefaults({ agent: { grants: [grant] } }, report).some(g => g.permissionKey === key)).toBe(false);
    const access = accessService(db);
    const incoming = [{ permissionKey: key as typeof key, scope: grant.scope }];
    const target = await access.getMembership(companyId, "agent", report);
    await expect(access.setPrincipalGrants(companyId, "agent", report, incoming, member)).rejects.toThrow("individual agent");
    await expect(access.setMemberPermissions(companyId, target!.id, incoming, member)).rejects.toThrow("individual agent");
    await expect(access.updateMemberAndPermissions(companyId, target!.id, { grants: incoming }, member)).rejects.toThrow("individual agent");
    await expect(access.setPrincipalPermission(companyId, "agent", report, key, true, member, grant.scope)).rejects.toThrow("individual agent");
    await access.setPrincipalGrants(companyId, "agent", agentId, [], member);
    await agent().get(path).expect(200);
    await agent(report).get(path).expect(403);
  });

  it("lets independently granted agents in one company merge simultaneous changes and revokes them separately", async () => {
    await Promise.all([agentId, report].map(id => board().patch(permission(id)).send(grant).expect(200)));
    await board().patch(permission(foreign)).send(grant).expect(409);
    await Promise.all([
      agent().patch(path).send({ claude: 3, claudeHelpers: 1 }).expect(200),
      agent(report).patch(path).send({ gpt: 4 }).expect(200),
    ]);
    for (const id of [agentId, report]) await agent(id).get(path).expect(200, { claude: 3, claudeHelpers: 1, gpt: 4 });
    const revoke = { permissionKey: key, enabled: false };
    await board().patch(permission(agentId)).send(revoke).expect(200);
    await agent().patch(path).send({ gpt: 9 }).expect(403);
    await agent(report).patch(path).send({ claude: null }).expect(200, { claudeHelpers: 1, gpt: 4 });
    await board().patch(permission(foreign)).send(grant).expect(409);
    await board().patch(permission(report)).send(revoke).expect(200);
    await board().patch(permission(foreign)).send(grant).expect(200);
    await agent(foreign).get(slots(second)).expect(200, { claudeHelpers: 1, gpt: 4 });
  });

  it("allows only one granting company across the instance, including concurrent saves", async () => {
    const responses = await Promise.all([agentId, foreign].map(id => board().patch(permission(id)).send(grant)));
    expect(responses.map(r => r.status).sort()).toEqual([200, 409]);
  });

  it("denies low trust on either the agent or the run and allows a standard responsible-user turn", async () => {
    await delegate();
    const jwt = { type: "agent" as const, source: "agent_jwt" as const, companyId, agentId, onBehalfOfUserId: member,
      onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] };
    await api(jwt).patch(path).send({ gpt: 2 }).expect(200);
    const restricted = { trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", rootIssueId: randomUUID() } };
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", contextSnapshot: { executionPolicy: restricted } }).returning();
    await api({ ...jwt, runId: run!.id }).patch(path).send({ gpt: 9 }).expect(403);
    await db.update(agents).set({ permissions: restricted }).where(eq(agents.id, agentId));
    await agent().get(path).expect(403);
    await agent().patch(path).send({ gpt: 9 }).expect(403);
    await board().get(path).expect(200, { gpt: 2 });
    await board().patch(permission(agentId)).send({ permissionKey: key, enabled: false }).expect(200);
    await board().patch(permission(agentId)).send(grant).expect(403);
  });

  it.each([{ claude: 0 }, { gpt: 0 }, { claude: 1, claudeHelpers: 0 }, { gpt: 1, gptHelpers: 0 }])(
    "rejects the entire agent patch if any limit is zero: %j", async patch => {
      await delegate();
      const response = await agent().patch(path).send(patch).expect(400);
      expect(response.body.error).toBe("Set each limit to 1 or more, or send null to remove it.");
      await board().get(path).expect(200, {});
    },
  );

  it("validates only whole numbers and never accepts another General setting", async () => {
    await delegate();
    for (const body of [{ gpt: -1 }, { claude: 1.5 }, { claudeHelpers: "0" }, { executionMode: "any" }]) {
      await agent().patch(path).send(body).expect(400);
    }
    await agent().patch(path).send({ gpt: 1, gptHelpers: 1 }).expect(200, { gpt: 1, gptHelpers: 1 });
    await agent().patch(path).send({}).expect(200, { gpt: 1, gptHelpers: 1 });
    await agent().patch(path).send({ gpt: null }).expect(200, { gptHelpers: 1 });
    await agent().patch(path).send({ gptHelpers: null }).expect(200, {});
  });

  it("rolls back the setting when the activity write fails", async () => {
    await board().patch(path).send({ claude: 3 }).expect(200);
    await db.execute(sql`create function reject_slot_log() returns trigger language plpgsql as $$ begin raise exception 'log unavailable'; end $$`);
    await db.execute(sql`create trigger reject_slot_log before insert on activity_log for each row when (new.entity_type = 'instance_settings') execute function reject_slot_log()`);
    try {
      await board().patch(path).send({ gpt: 2 }).expect(500);
      await board().get(path).expect(200, { claude: 3 });
    } finally { await db.execute(sql`drop trigger reject_slot_log on activity_log`); }
  });
});

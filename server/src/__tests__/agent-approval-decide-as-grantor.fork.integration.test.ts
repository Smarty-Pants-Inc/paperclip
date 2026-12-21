// Fork: fork-only suite: a person's approvals:decide grant lets their agent approve or reject a
// board approval AS that person. Real routes and a real database: PATCH /api/agents/:id/permission-grants
// stores the grant, POST /api/approvals/:id/approve and /reject decide it, and the stored decision and
// activity row name the person and the agent. The controls hold on the base and after the fix.
import { createHash, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog,
  agentApiKeys,
  agents,
  approvals,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRuns,
  principalPermissionGrants,
  userCompanyPreferences,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { approvalRoutes } from "../routes/approvals.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("an agent decides approvals as the granting person (fork)", () => {
  const ctx = useEmbeddedPostgres("agent-approval-decide-");

  async function addPerson(companyId: string, name: string, role: "owner" | "member" | "viewer" = "member") {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({
      id: userId, name, email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: role, updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId, principalId: userId, membershipRole: role, grantedByUserId: null,
    });
    return userId;
  }

  async function addAgent(companyId: string, createdByUserId: string, name: string) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name, adapterType: "process", status: "idle", createdByUserId,
    }).returning();
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member",
      updatedAt: new Date(),
    });
    return agent!;
  }

  async function makeMainAgent(companyId: string, userId: string, agentId: string) {
    await ctx.db.insert(userCompanyPreferences).values({
      companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true,
    });
  }

  async function seed() {
    const seeded = await seedCompanyWithBoardAccess(ctx.db, "Approval decide");
    await ctx.db.insert(authUsers).values({
      id: seeded.userId, name: "Person P", email: `${seeded.userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date(),
    });
    const agent = await addAgent(seeded.companyId, seeded.userId, "Person P's main agent");
    await makeMainAgent(seeded.companyId, seeded.userId, agent.id);
    return { ...seeded, personId: seeded.userId, agent };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  const boardActor = (companyId: string, userId: string, role = "owner"): Express.Request["actor"] => ({
    type: "board", source: "session", userId, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: role, status: "active" }], isInstanceAdmin: false,
  });
  const agentActor = (companyId: string, agentId: string): Express.Request["actor"] => ({
    type: "agent", source: "agent_key", agentId, companyId,
  });

  function appFor(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { ...actor }; next(); });
    app.use("/api", agentPermissionGrantRoutes(ctx.db));
    app.use("/api", approvalRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }

  async function pendingApproval(
    companyId: string,
    requestedBy: { userId?: string | null; agentId?: string | null } = {},
    overrides: Partial<typeof approvals.$inferInsert> = {},
  ) {
    const [approval] = await ctx.db.insert(approvals).values({
      companyId, type: "request_board_approval", status: "pending",
      requestedByUserId: requestedBy.userId ?? null, requestedByAgentId: requestedBy.agentId ?? null,
      payload: { title: "Release the banner" }, decisionNote: null, decidedByUserId: null, decidedAt: null,
      ...overrides,
    }).returning();
    return approval!;
  }

  function realAgentApp() {
    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(ctx.db, { deploymentMode: "authenticated", resolveSession: async () => null }));
    app.use("/api", agentPermissionGrantRoutes(ctx.db));
    app.use("/api", approvalRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }

  async function agentKey(companyId: string, agentId: string, responsibleUserId: string) {
    const token = `pcp_${randomUUID()}`;
    await ctx.db.insert(agentApiKeys).values({
      companyId, agentId, responsibleUserId, name: `Test key for ${agentId}`,
      keyHash: createHash("sha256").update(token).digest("hex"),
    });
    return token;
  }

  function authHeaders(token: string, runId?: string) {
    return {
      Authorization: `Bearer ${token}`,
      ...(runId ? { "X-Paperclip-Run-Id": runId } : {}),
    };
  }

  const insertGrant = (companyId: string, agentId: string, grantedByUserId: string | null) =>
    ctx.db.insert(principalPermissionGrants).values({
      companyId, principalType: "agent", principalId: agentId, permissionKey: "approvals:decide",
      scope: null, grantedByUserId,
    });

  const storedApproval = (id: string) => ctx.db.select().from(approvals).where(eq(approvals.id, id)).then(rows => rows[0]!);
  const decisionActivity = (entityId: string, action: "approval.approved" | "approval.rejected") =>
    ctx.db.select().from(activityLog).where(and(eq(activityLog.entityId, entityId), eq(activityLog.action, action)));

  it("RED: a person grants approvals:decide through the route and the agent approves as that person", async () => {
    const f = await seed();
    const approval = await pendingApproval(f.companyId, { userId: f.personId });

    const granted = await request(appFor(boardActor(f.companyId, f.personId)))
      .patch(`/api/agents/${f.agent.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: true });
    expect(granted.status, granted.text).toBe(200);
    const grants = await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.companyId, f.companyId),
      eq(principalPermissionGrants.principalId, f.agent.id),
      eq(principalPermissionGrants.permissionKey, "approvals:decide"),
    ));
    expect(grants).toEqual([expect.objectContaining({ grantedByUserId: f.personId, scope: null })]);

    const decided = await request(appFor(agentActor(f.companyId, f.agent.id)))
      .post(`/api/approvals/${approval.id}/approve`)
      .send({ decisionNote: "Approved by my agent" });
    expect(decided.status, decided.text).toBe(200);
    expect(decided.body).toMatchObject({ id: approval.id, status: "approved", decidedByUserId: f.personId });

    const stored = await storedApproval(approval.id);
    expect(stored).toMatchObject({
      status: "approved",
      decidedByUserId: f.personId,
      decisionNote: "Approved by my agent",
    });
    expect(stored.decidedAt).toBeInstanceOf(Date);

    const activity = await decisionActivity(approval.id, "approval.approved");
    expect(activity).toHaveLength(1);
    expect(activity[0]).toMatchObject({
      companyId: f.companyId,
      actorType: "user",
      actorId: f.personId,
      agentId: f.agent.id,
      entityType: "approval",
      entityId: approval.id,
      details: expect.objectContaining({ type: "request_board_approval", decidedByAgentId: f.agent.id }),
    });
  });

  it("RED: a person grants approvals:decide through the route and the agent rejects as that person", async () => {
    const f = await seed();
    const approval = await pendingApproval(f.companyId, { userId: f.personId });

    const granted = await request(appFor(boardActor(f.companyId, f.personId)))
      .patch(`/api/agents/${f.agent.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: true });
    expect(granted.status, granted.text).toBe(200);

    const decided = await request(appFor(agentActor(f.companyId, f.agent.id)))
      .post(`/api/approvals/${approval.id}/reject`)
      .send({ decisionNote: "Not this one" });
    expect(decided.status, decided.text).toBe(200);
    expect(decided.body).toMatchObject({ id: approval.id, status: "rejected", decidedByUserId: f.personId });

    const stored = await storedApproval(approval.id);
    expect(stored).toMatchObject({
      status: "rejected",
      decidedByUserId: f.personId,
      decisionNote: "Not this one",
    });
    expect(stored.decidedAt).toBeInstanceOf(Date);

    const activity = await decisionActivity(approval.id, "approval.rejected");
    expect(activity).toHaveLength(1);
    expect(activity[0]).toMatchObject({
      actorType: "user",
      actorId: f.personId,
      agentId: f.agent.id,
      details: expect.objectContaining({ type: "request_board_approval", decidedByAgentId: f.agent.id }),
    });
  });

  it("control: without the grant the agent is refused for approve and reject", async () => {
    const f = await seed();
    const approval = await pendingApproval(f.companyId, { userId: f.personId });
    const agentApp = appFor(agentActor(f.companyId, f.agent.id));

    const approve = await request(agentApp).post(`/api/approvals/${approval.id}/approve`).send({});
    const reject = await request(agentApp).post(`/api/approvals/${approval.id}/reject`).send({});

    expect(approve.status, approve.text).toBe(403);
    expect(reject.status, reject.text).toBe(403);
    expect(await storedApproval(approval.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null, decisionNote: null,
    });
    expect(await decisionActivity(approval.id, "approval.approved")).toEqual([]);
    expect(await decisionActivity(approval.id, "approval.rejected")).toEqual([]);
  });

  it("control: a managing agent cannot grant approvals:decide", async () => {
    const f = await seed();
    const lead = await addAgent(f.companyId, f.personId, "Managing agent");
    const hire = await addAgent(f.companyId, lead.id, "Report agent");
    await ctx.db.update(agents).set({ reportsTo: lead.id }).where(eq(agents.id, hire.id));
    await ctx.db.insert(activityLog).values({
      companyId: f.companyId, actorType: "agent", actorId: lead.id, agentId: lead.id,
      action: "agent.hire_created", entityType: "agent", entityId: hire.id, details: {},
    });

    const res = await request(appFor(agentActor(f.companyId, lead.id)))
      .patch(`/api/agents/${hire.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: true });

    expect([400, 403], res.text).toContain(res.status);
    const grants = await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.companyId, f.companyId),
      eq(principalPermissionGrants.principalId, hire.id),
      eq(principalPermissionGrants.permissionKey, "approvals:decide"),
    ));
    expect(grants).toEqual([]);
  });

  it("control: a grant by a person who cannot decide that approval gives the agent no more authority", async () => {
    const f = await seed();
    // Person Q owns another main agent; Q cannot decide an approval that person P's primary agent requested.
    const otherPersonId = await addPerson(f.companyId, "Person Q", "owner");
    const otherAgent = await addAgent(f.companyId, otherPersonId, "Person Q's main agent");
    await makeMainAgent(f.companyId, otherPersonId, otherAgent.id);
    const approval = await pendingApproval(f.companyId, { agentId: f.agent.id });
    await insertGrant(f.companyId, otherAgent.id, otherPersonId);

    const byPerson = await request(appFor(boardActor(f.companyId, otherPersonId)))
      .post(`/api/approvals/${approval.id}/approve`)
      .send({});
    const byAgent = await request(appFor(agentActor(f.companyId, otherAgent.id)))
      .post(`/api/approvals/${approval.id}/approve`)
      .send({});

    expect(byPerson.status, byPerson.text).toBe(403);
    expect(byAgent.status, byAgent.text).toBe(403);
    expect(await storedApproval(approval.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null,
    });
    expect(await decisionActivity(approval.id, "approval.approved")).toEqual([]);
  });

  it("control: an approval the agent requested itself cannot be decided by it", async () => {
    const f = await seed();
    const approval = await pendingApproval(f.companyId, { agentId: f.agent.id });
    await insertGrant(f.companyId, f.agent.id, f.personId);
    const agentApp = appFor(agentActor(f.companyId, f.agent.id));

    const approve = await request(agentApp).post(`/api/approvals/${approval.id}/approve`).send({});
    const reject = await request(agentApp).post(`/api/approvals/${approval.id}/reject`).send({});

    expect(approve.status, approve.text).toBe(403);
    expect(reject.status, reject.text).toBe(403);
    expect(await storedApproval(approval.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null,
    });
    expect(await decisionActivity(approval.id, "approval.approved")).toEqual([]);
    expect(await decisionActivity(approval.id, "approval.rejected")).toEqual([]);
  });

  it("control: a board user's approve is unchanged", async () => {
    const f = await seed();
    const approval = await pendingApproval(f.companyId, { userId: f.personId });

    const res = await request(appFor(boardActor(f.companyId, f.personId)))
      .post(`/api/approvals/${approval.id}/approve`)
      .send({ decisionNote: "Approved by the person" });

    expect(res.status, res.text).toBe(200);
    expect(res.body).toMatchObject({ id: approval.id, status: "approved", decidedByUserId: f.personId });
    const stored = await storedApproval(approval.id);
    expect(stored).toMatchObject({
      status: "approved", decidedByUserId: f.personId, decisionNote: "Approved by the person",
    });
    expect(stored.decidedAt).toBeInstanceOf(Date);
    const activity = await decisionActivity(approval.id, "approval.approved");
    expect(activity).toHaveLength(1);
    expect(activity[0]).toMatchObject({
      actorType: "user", actorId: f.personId, entityType: "approval", entityId: approval.id,
      details: expect.objectContaining({ type: "request_board_approval" }),
    });
    expect(activity[0]!.details).not.toHaveProperty("decidedByAgentId");
  });

  it("RED: blocker 1 refuses a delegated decision on another person's approval", async () => {
    const f = await seed();
    const otherPersonId = await addPerson(f.companyId, "Person Q", "member");
    const otherAgent = await addAgent(f.companyId, otherPersonId, "Person Q's worker agent");
    const approval = await pendingApproval(f.companyId, { userId: otherPersonId, agentId: otherAgent.id });
    await insertGrant(f.companyId, f.agent.id, f.personId);
    const token = await agentKey(f.companyId, f.agent.id, f.personId);
    const app = realAgentApp();

    const approve = await request(app)
      .post(`/api/approvals/${approval.id}/approve`)
      .set(authHeaders(token))
      .send({ decisionNote: "Another person's approval" });
    const reject = await request(app)
      .post(`/api/approvals/${approval.id}/reject`)
      .set(authHeaders(token))
      .send({ decisionNote: "Another person's rejection" });

    expect(approve.status, approve.text).toBe(403);
    expect(reject.status, reject.text).toBe(403);
    expect(await storedApproval(approval.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null, decisionNote: null,
    });
    expect(await decisionActivity(approval.id, "approval.approved")).toEqual([]);
    expect(await decisionActivity(approval.id, "approval.rejected")).toEqual([]);
  });

  it("RED: blocker 2 refuses a delegated decision by the agent that submitted the approval", async () => {
    const f = await seed();
    const otherAgent = await addAgent(f.companyId, f.personId, "Sibling worker agent");
    const token = await agentKey(f.companyId, f.agent.id, f.personId);
    const app = realAgentApp();

    const created = await request(app)
      .post(`/api/companies/${f.companyId}/approvals`)
      .set(authHeaders(token))
      .send({
        type: "request_board_approval",
        requestedByAgentId: otherAgent.id,
        payload: { title: "Requested by the deciding agent" },
      });
    expect(created.status, created.text).toBe(201);
    const approvalId = created.body.id as string;
    const [createdActivity] = await ctx.db.select().from(activityLog).where(and(
      eq(activityLog.entityType, "approval"), eq(activityLog.entityId, approvalId), eq(activityLog.action, "approval.created"),
    ));
    expect(createdActivity).toMatchObject({ actorType: "agent", actorId: f.agent.id, agentId: f.agent.id });

    await insertGrant(f.companyId, f.agent.id, f.personId);
    const decided = await request(app)
      .post(`/api/approvals/${approvalId}/approve`)
      .set(authHeaders(token))
      .send({ decisionNote: "Self-approval through a forged requester" });

    expect(decided.status, decided.text).toBe(403);
    expect(await storedApproval(approvalId)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null,
    });
    expect(await decisionActivity(approvalId, "approval.approved")).toEqual([]);
  });

  it("RED: blocker 3 applies the original agent's write restrictions and status-only guard before the swap", async () => {
    const f = await seed();
    await insertGrant(f.companyId, f.agent.id, f.personId);
    const app = realAgentApp();

    // The key's responsible user is a viewer: the original agent actor cannot write,
    // even though the granting person is an owner.
    const viewerId = await addPerson(f.companyId, "Viewer V", "viewer");
    const viewerToken = await agentKey(f.companyId, f.agent.id, viewerId);
    const viewerApproval = await pendingApproval(f.companyId, { userId: f.personId });
    const viewerDecision = await request(app)
      .post(`/api/approvals/${viewerApproval.id}/approve`)
      .set(authHeaders(viewerToken))
      .send({ decisionNote: "Viewer key decision" });

    expect.soft(viewerDecision.status, viewerDecision.text).toBe(403);
    expect.soft(await storedApproval(viewerApproval.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null,
    });

    // A status-only recovery run cannot decide through the grant either.
    const statusOnlyToken = await agentKey(f.companyId, f.agent.id, f.personId);
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: runId, companyId: f.companyId, agentId: f.agent.id, status: "running",
      contextSnapshot: {
        recoveryIntent: "status_only",
        allowDeliverableWork: false,
        allowDocumentUpdates: false,
        resumeRequiresNormalModel: true,
      },
    });
    const statusOnlyApproval = await pendingApproval(f.companyId, { userId: f.personId });
    const statusOnlyDecision = await request(app)
      .post(`/api/approvals/${statusOnlyApproval.id}/approve`)
      .set(authHeaders(statusOnlyToken, runId))
      .send({ decisionNote: "Status-only decision" });

    expect.soft(statusOnlyDecision.status, statusOnlyDecision.text).toBe(403);
    expect.soft(await storedApproval(statusOnlyApproval.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null,
    });
    expect(await decisionActivity(viewerApproval.id, "approval.approved")).toEqual([]);
    expect(await decisionActivity(statusOnlyApproval.id, "approval.approved")).toEqual([]);
  });

  it("RED: blocker 4 validates the grant inside the transaction that writes the decision", async () => {
    const f = await seed();
    const approval = await pendingApproval(f.companyId, { userId: f.personId });
    await insertGrant(f.companyId, f.agent.id, f.personId);
    const token = await agentKey(f.companyId, f.agent.id, f.personId);

    let locked!: () => void;
    let release!: () => void;
    const lockedPromise = new Promise<void>((resolve) => { locked = resolve; });
    const releasePromise = new Promise<void>((resolve) => { release = resolve; });
    const holder = ctx.db.transaction(async (tx) => {
      await tx.select({ id: approvals.id }).from(approvals).where(eq(approvals.id, approval.id)).for("update");
      locked();
      await releasePromise;
      await tx.delete(principalPermissionGrants).where(and(
        eq(principalPermissionGrants.companyId, f.companyId),
        eq(principalPermissionGrants.principalType, "agent"),
        eq(principalPermissionGrants.principalId, f.agent.id),
        eq(principalPermissionGrants.permissionKey, "approvals:decide"),
      ));
    });

    try {
      await lockedPromise;
      const decisionPromise = request(realAgentApp())
        .post(`/api/approvals/${approval.id}/approve`)
        .set(authHeaders(token))
        .send({ decisionNote: "Raced approval" })
        .then((res) => res);
      const deadline = Date.now() + 10_000;
      let blocked = false;
      while (Date.now() < deadline) {
        const rows = await ctx.db.execute(sql`
          select pid from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock'
        `);
        if (rows.length > 0) {
          blocked = true;
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
      expect(blocked, "the decision waited on the approval row lock").toBe(true);
      release();
      const decision = await decisionPromise;
      await holder;

      expect(decision.status, decision.text).toBe(403);
      expect(await storedApproval(approval.id)).toMatchObject({
        status: "pending", decidedByUserId: null, decidedAt: null,
      });
      expect(await decisionActivity(approval.id, "approval.approved")).toEqual([]);
    } finally {
      release();
      await holder.catch(() => {});
    }
  });

  it("RED: blocker 5 writes an agent decision and its activity row atomically", async () => {
    for (const [action, status] of [["approve", "approved"], ["reject", "rejected"]] as const) {
      const f = await seed();
      const approval = await pendingApproval(f.companyId, { userId: f.personId });
      await insertGrant(f.companyId, f.agent.id, f.personId);
      const token = await agentKey(f.companyId, f.agent.id, f.personId);
      const suffix = randomUUID().replaceAll("-", "");
      const functionName = `fail_decision_activity_${suffix}`;
      const triggerName = `fail_decision_activity_${suffix}`;
      await ctx.db.execute(sql.raw(`create function ${functionName}() returns trigger language plpgsql as $$
        begin
          if new.entity_type = 'approval' and new.action = 'approval.${status}' and new.entity_id = '${approval.id}' then
            raise exception 'injected approval activity failure';
          end if;
          return new;
        end $$`));
      await ctx.db.execute(sql.raw(
        `create trigger ${triggerName} before insert on activity_log for each row execute function ${functionName}()`,
      ));
      try {
        const decision = await request(realAgentApp())
          .post(`/api/approvals/${approval.id}/${action}`)
          .set(authHeaders(token))
          .send({ decisionNote: "Atomic decision" });

        expect(decision.status, decision.text).toBeGreaterThanOrEqual(400);
        expect(await storedApproval(approval.id)).toMatchObject({
          status: "pending", decidedByUserId: null, decidedAt: null, decisionNote: null,
        });
        expect(await decisionActivity(approval.id, `approval.${status}`)).toEqual([]);
      } finally {
        await ctx.db.execute(sql.raw(`drop trigger if exists ${triggerName} on activity_log`));
        await ctx.db.execute(sql.raw(`drop function if exists ${functionName}()`));
      }
    }
  });

  it("RED: blocker 6 refuses a delegated budget-override decision with a clear reason", async () => {
    const f = await seed();
    await ctx.db.update(companies).set({ budgetOwnerUserId: f.personId }).where(eq(companies.id, f.companyId));
    const approval = await pendingApproval(f.companyId, {}, {
      type: "budget_override_required",
      payload: { title: "Override the budget hard stop" },
    });
    await insertGrant(f.companyId, f.agent.id, f.personId);
    const token = await agentKey(f.companyId, f.agent.id, f.personId);

    const decision = await request(realAgentApp())
      .post(`/api/approvals/${approval.id}/approve`)
      .set(authHeaders(token))
      .send({ decisionNote: "Delegated override" });

    expect(decision.status, decision.text).toBe(403);
    expect(decision.body.error).toMatch(/budget override/i);
    expect(decision.body.error).toMatch(/budget owner|person/i);
    expect(await storedApproval(approval.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null,
    });
    expect(await decisionActivity(approval.id, "approval.approved")).toEqual([]);
  });

  it("control: a real agent key approves and rejects approvals addressed to its granting person", async () => {
    const f = await seed();
    await insertGrant(f.companyId, f.agent.id, f.personId);
    const token = await agentKey(f.companyId, f.agent.id, f.personId);
    const app = realAgentApp();
    const approveApproval = await pendingApproval(f.companyId, { userId: f.personId });
    const rejectApproval = await pendingApproval(f.companyId, { userId: f.personId });

    const approved = await request(app)
      .post(`/api/approvals/${approveApproval.id}/approve`)
      .set(authHeaders(token))
      .send({ decisionNote: "Approved by the granting person's agent" });
    expect(approved.status, approved.text).toBe(200);
    expect(approved.body).toMatchObject({
      id: approveApproval.id, status: "approved", decidedByUserId: f.personId,
    });
    const rejected = await request(app)
      .post(`/api/approvals/${rejectApproval.id}/reject`)
      .set(authHeaders(token))
      .send({ decisionNote: "Rejected by the granting person's agent" });
    expect(rejected.status, rejected.text).toBe(200);
    expect(rejected.body).toMatchObject({
      id: rejectApproval.id, status: "rejected", decidedByUserId: f.personId,
    });
    expect(await decisionActivity(approveApproval.id, "approval.approved")).toHaveLength(1);
    expect(await decisionActivity(rejectApproval.id, "approval.rejected")).toHaveLength(1);
  });
});

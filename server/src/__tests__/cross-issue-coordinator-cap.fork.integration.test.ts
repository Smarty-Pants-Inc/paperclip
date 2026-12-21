import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
  principalPermissionGrants,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { agentInteractionPermissionRoutes } from "../routes/agent-interaction-permissions.js";
import { agentService } from "../services/agents.js";
import {
  CROSS_ISSUE_INFLUENCE_LIMIT,
  resolveCrossIssueInfluenceLimit,
} from "../services/cross-issue-influence-limit.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

const THRESHOLD_ACTION = "issue.cross_issue_influence_threshold_passed";
const OBSERVED_ACTION = "issue.cross_issue_influence_observed";

describeEmbeddedPostgres("coordinator cross-issue write cap (routes + postgres)", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let issueSequence = 0;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-coordinator-cap-");
    db = createDb(tempDb.connectionString);
  }, 30_000);

  afterAll(async () => {
    await db.$client.end();
    await tempDb?.cleanup();
  });

  async function seed(prefix: string) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const userId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Coordinator cap ${prefix}`,
      issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(authUsers).values({
      id: userId,
      name: "Permission manager",
      email: `${userId}@example.com`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Coordinator",
      role: "general",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" },
    ]);
    await db.insert(principalPermissionGrants).values(
      ["users:manage_permissions", "agents:read"].map(permissionKey => ({
        companyId,
        principalType: "user",
        principalId: userId,
        permissionKey,
      })),
    );
    return { companyId, agentId, userId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function seedIssue(companyId: string, prefix: string, assigneeAgentId: string) {
    const issueId = randomUUID();
    issueSequence += 1;
    await db.insert(issues).values({
      id: issueId,
      companyId,
      identifier: `${prefix}-${issueSequence}`,
      title: `${prefix} issue ${issueSequence}`,
      status: "in_progress",
      priority: "medium",
      assigneeAgentId,
    });
    return issueId;
  }

  async function seedRun(
    companyId: string,
    agentId: string,
    sourceIssueId: string,
    responsibleUserId: string,
  ) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      invocationSource: "assignment",
      triggerDetail: "system",
      status: "running",
      responsibleUserId,
      contextSnapshot: { issueId: sourceIssueId, wakeReason: "issue_assigned" },
    });
    return runId;
  }

  function boardActor(f: Fixture) {
    return {
      type: "board",
      source: "session",
      userId: f.userId,
      companyIds: [f.companyId],
      memberships: [{ companyId: f.companyId, status: "active", membershipRole: "operator" }],
      isInstanceAdmin: false,
    };
  }

  function agentActor(f: Fixture, runId: string) {
    return { type: "agent", source: "agent_key", companyId: f.companyId, agentId: f.agentId, runId };
  }

  function app(actor: Record<string, unknown>) {
    const testApp = express();
    testApp.use(express.json());
    testApp.use((req, _res, next) => {
      (req as unknown as { actor: Record<string, unknown> }).actor = actor;
      next();
    });
    testApp.use("/api", issueRoutes(db, {} as never, {}));
    testApp.use("/api", agentInteractionPermissionRoutes(db));
    testApp.use(errorHandler);
    return testApp;
  }

  function postComment(testApp: ReturnType<typeof app>, issueId: string, body: string) {
    return request(testApp).post(`/api/issues/${issueId}/comments`).send({ body });
  }

  function permissionPath(f: Fixture) {
    return `/api/agents/${f.agentId}/interaction-permissions`;
  }

  async function spendObserved(companyId: string, agentId: string, runId: string, count: number, entityId: string) {
    if (count <= 0) return;
    await db.insert(activityLog).values(
      Array.from({ length: count }, () => ({
        companyId,
        actorType: "agent" as const,
        actorId: agentId,
        agentId,
        runId,
        action: OBSERVED_ACTION,
        entityType: "issue",
        entityId,
      })),
    );
  }

  async function thresholdRows(companyId: string, runId: string) {
    return db
      .select()
      .from(activityLog)
      .where(and(
        eq(activityLog.companyId, companyId),
        eq(activityLog.runId, runId),
        eq(activityLog.action, THRESHOLD_ACTION),
      ));
  }

  async function countObserved(companyId: string, runId: string) {
    const rows = await db
      .select({ id: activityLog.id })
      .from(activityLog)
      .where(and(
        eq(activityLog.companyId, companyId),
        eq(activityLog.runId, runId),
        eq(activityLog.action, OBSERVED_ACTION),
      ));
    return rows.length;
  }

  it("lets only a person grant or revoke canCoordinateAcrossTasks", async () => {
    const f = await seed("GRT");
    const otherAgentId = randomUUID();
    const runId = randomUUID();
    await db.insert(agents).values({
      id: otherAgentId,
      companyId: f.companyId,
      name: "Other coordinator",
      role: "general",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    const boardApp = app(boardActor(f));
    const agentApp = app(agentActor(f, runId));

    await db.update(agents).set({
      permissions: { canConfigureOtherAgents: true },
    }).where(eq(agents.id, f.agentId));

    for (const targetId of [f.agentId, otherAgentId]) {
      const denied = await request(agentApp)
        .patch(`/api/agents/${targetId}/interaction-permissions`)
        .send({ canCoordinateAcrossTasks: true });
      expect(denied.status, denied.text).toBe(403);
      expect(denied.body).toMatchObject({
        error: "User access required",
        code: "board_access_required",
      });
      expect(denied.body.remediation).toContain("user-only");
    }

    await expect(
      agentService(db).updatePermissions(f.agentId, {
        canCreateAgents: false,
        interactions: { canCoordinateAcrossTasks: true },
      }),
    ).rejects.toMatchObject({
      status: 403,
      details: { code: "agent_interaction_permissions_separate_endpoint" },
    });

    const granted = await request(boardApp)
      .patch(permissionPath(f))
      .send({ canCoordinateAcrossTasks: true });
    expect(granted.status, granted.text).toBe(200);
    expect(granted.body.overrides).toMatchObject({ canCoordinateAcrossTasks: true });
    expect(granted.body.effective).toMatchObject({ canCoordinateAcrossTasks: true });

    const malformed = await request(boardApp)
      .patch(permissionPath(f))
      .send({ canCoordinateAcrossTasks: "true" });
    expect(malformed.status, malformed.text).toBe(400);

    const revoked = await request(boardApp)
      .patch(permissionPath(f))
      .send({ canCoordinateAcrossTasks: null });
    expect(revoked.status, revoked.text).toBe(200);
    expect(revoked.body.overrides).not.toHaveProperty("canCoordinateAcrossTasks");
  });

  it("lets a granted coordinator pass 20 and 100, records each threshold once, then refuses the 201st", async () => {
    const f = await seed("CAP");
    const sourceIssueId = await seedIssue(f.companyId, "CAP", f.agentId);
    const targetIssueId = await seedIssue(f.companyId, "CAP", f.agentId);
    const runId = await seedRun(f.companyId, f.agentId, sourceIssueId, f.userId);
    const boardApp = app(boardActor(f));
    const agentApp = app(agentActor(f, runId));

    const granted = await request(boardApp)
      .patch(permissionPath(f))
      .send({ canCoordinateAcrossTasks: true });
    expect.soft(granted.status, granted.text).toBe(200);

    for (let attempt = 1; attempt <= 21; attempt += 1) {
      const response = await postComment(agentApp, targetIssueId, `Coordinator comment ${attempt}`);
      expect(response.status, `attempt ${attempt}: ${response.text}`).toBe(201);
    }

    let rows = await thresholdRows(f.companyId, runId);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      action: THRESHOLD_ACTION,
      runId,
      agentId: f.agentId,
      responsibleUserId: f.userId,
      details: expect.objectContaining({ threshold: 20, count: 20, cap: 200 }),
    });

    await spendObserved(f.companyId, f.agentId, runId, 78, targetIssueId);
    const hundredth = await postComment(agentApp, targetIssueId, "Coordinator comment 100");
    expect(hundredth.status, hundredth.text).toBe(201);

    rows = await thresholdRows(f.companyId, runId);
    const at20 = rows.filter(row => (row.details as { threshold?: number }).threshold === 20);
    const at100 = rows.filter(row => (row.details as { threshold?: number }).threshold === 100);
    expect(at20).toHaveLength(1);
    expect(at100).toHaveLength(1);
    expect(rows).toHaveLength(2);
    expect(at100[0]).toMatchObject({
      agentId: f.agentId,
      responsibleUserId: f.userId,
      details: expect.objectContaining({ threshold: 100, count: 100, cap: 200 }),
    });

    await spendObserved(f.companyId, f.agentId, runId, 100, targetIssueId);
    const refused = await postComment(agentApp, targetIssueId, "Coordinator comment 201");
    expect(refused.status, refused.text).toBe(429);
    expect(refused.body.details).toMatchObject({
      code: "cross_issue_influence_cap_exceeded",
      cap: 200,
      count: 201,
    });
    expect(refused.body.error).toContain("200");
  });

  it("records the 1000 threshold once when a coordinator cap reaches it", async () => {
    const original = process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT;
    try {
      process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT = "1001";
      const f = await seed("KTH");
      const sourceIssueId = await seedIssue(f.companyId, "KTH", f.agentId);
      const targetIssueId = await seedIssue(f.companyId, "KTH", f.agentId);
      const runId = await seedRun(f.companyId, f.agentId, sourceIssueId, f.userId);
      const boardApp = app(boardActor(f));
      const agentApp = app(agentActor(f, runId));

      const granted = await request(boardApp)
        .patch(permissionPath(f))
        .send({ canCoordinateAcrossTasks: true });
      expect(granted.status, granted.text).toBe(200);

      await spendObserved(f.companyId, f.agentId, runId, 999, targetIssueId);
      const thousandth = await postComment(agentApp, targetIssueId, "Coordinator comment 1000");
      expect(thousandth.status, thousandth.text).toBe(201);
      const thousandFirst = await postComment(agentApp, targetIssueId, "Coordinator comment 1001");
      expect(thousandFirst.status, thousandFirst.text).toBe(201);

      const rows = await thresholdRows(f.companyId, runId);
      const at1000 = rows.filter(row => (row.details as { threshold?: number }).threshold === 1000);
      expect(at1000).toHaveLength(1);
      expect(at1000[0]).toMatchObject({
        agentId: f.agentId,
        responsibleUserId: f.userId,
        details: expect.objectContaining({ threshold: 1000, count: 1000, cap: 1001 }),
      });
    } finally {
      if (original === undefined) delete process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT;
      else process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT = original;
    }
  });

  it("keeps the 20-write cap for an ungranted agent and records its passing-20 row", async () => {
    const f = await seed("UNG");
    const sourceIssueId = await seedIssue(f.companyId, "UNG", f.agentId);
    const targetIssueId = await seedIssue(f.companyId, "UNG", f.agentId);
    const runId = await seedRun(f.companyId, f.agentId, sourceIssueId, f.userId);
    const agentApp = app(agentActor(f, runId));

    for (let attempt = 1; attempt <= CROSS_ISSUE_INFLUENCE_LIMIT; attempt += 1) {
      const response = await postComment(agentApp, targetIssueId, `Ordinary comment ${attempt}`);
      expect(response.status, `attempt ${attempt}: ${response.text}`).toBe(201);
    }
    const refused = await postComment(agentApp, targetIssueId, "Ordinary comment 21");
    expect(refused.status, refused.text).toBe(429);
    expect(refused.body.details).toMatchObject({
      code: "cross_issue_influence_cap_exceeded",
      cap: 20,
      count: 21,
    });
    expect(refused.body.error).toContain("20");

    const rows = await thresholdRows(f.companyId, runId);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      agentId: f.agentId,
      responsibleUserId: f.userId,
      details: expect.objectContaining({ threshold: 20, count: 20, cap: 20 }),
    });
  });

  it("reads the permission on each write so revoking it mid-run applies to the next write", async () => {
    const f = await seed("REV");
    const sourceIssueId = await seedIssue(f.companyId, "REV", f.agentId);
    const targetIssueId = await seedIssue(f.companyId, "REV", f.agentId);
    const runId = await seedRun(f.companyId, f.agentId, sourceIssueId, f.userId);
    const boardApp = app(boardActor(f));
    const agentApp = app(agentActor(f, runId));

    const granted = await request(boardApp)
      .patch(permissionPath(f))
      .send({ canCoordinateAcrossTasks: true });
    expect(granted.status, granted.text).toBe(200);

    for (let attempt = 1; attempt <= 20; attempt += 1) {
      const response = await postComment(agentApp, targetIssueId, `Before revoke ${attempt}`);
      expect(response.status, `attempt ${attempt}: ${response.text}`).toBe(201);
    }

    const revoked = await request(boardApp)
      .patch(permissionPath(f))
      .send({ canCoordinateAcrossTasks: false });
    expect(revoked.status, revoked.text).toBe(200);

    const next = await postComment(agentApp, targetIssueId, "After revoke 21");
    expect(next.status, next.text).toBe(429);
    expect(next.body.details).toMatchObject({
      code: "cross_issue_influence_cap_exceeded",
      cap: 20,
      count: 21,
    });
  });

  it("uses the 200 coordinator cap when the coordinator variable is 0, empty or invalid, and honours a positive value", async () => {
    const original = process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT;
    try {
      for (const [index, raw] of ["0", "abc", ""].entries()) {
        const prefix = `E${index}V`;
        const f = await seed(prefix);
        const sourceIssueId = await seedIssue(f.companyId, prefix, f.agentId);
        const targetIssueId = await seedIssue(f.companyId, prefix, f.agentId);
        const runId = await seedRun(f.companyId, f.agentId, sourceIssueId, f.userId);
        const boardApp = app(boardActor(f));
        const agentApp = app(agentActor(f, runId));
        const granted = await request(boardApp)
          .patch(permissionPath(f))
          .send({ canCoordinateAcrossTasks: true });
        expect(granted.status, granted.text).toBe(200);

        process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT = raw;
        await spendObserved(f.companyId, f.agentId, runId, 199, targetIssueId);
        const allowed = await postComment(agentApp, targetIssueId, `Raw ${raw} attempt 200`);
        expect(allowed.status, allowed.text).toBe(201);
        const refused = await postComment(agentApp, targetIssueId, `Raw ${raw} attempt 201`);
        expect(refused.status, refused.text).toBe(429);
        expect(refused.body.details).toMatchObject({
          code: "cross_issue_influence_cap_exceeded",
          cap: 200,
          count: 201,
        });
      }

      const f = await seed("POS");
      const sourceIssueId = await seedIssue(f.companyId, "POS", f.agentId);
      const targetIssueId = await seedIssue(f.companyId, "POS", f.agentId);
      const runId = await seedRun(f.companyId, f.agentId, sourceIssueId, f.userId);
      const boardApp = app(boardActor(f));
      const agentApp = app(agentActor(f, runId));
      const granted = await request(boardApp)
        .patch(permissionPath(f))
        .send({ canCoordinateAcrossTasks: true });
      expect(granted.status, granted.text).toBe(200);

      process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT = "25";
      await spendObserved(f.companyId, f.agentId, runId, 24, targetIssueId);
      const allowed = await postComment(agentApp, targetIssueId, "Adjusted coordinator attempt 25");
      expect(allowed.status, allowed.text).toBe(201);
      const refused = await postComment(agentApp, targetIssueId, "Adjusted coordinator attempt 26");
      expect(refused.status, refused.text).toBe(429);
      expect(refused.body.details).toMatchObject({
        code: "cross_issue_influence_cap_exceeded",
        cap: 25,
        count: 26,
      });
    } finally {
      if (original === undefined) delete process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT;
      else process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_COORDINATOR_LIMIT = original;
    }
  });

  it("never counts writes to the run's own task", async () => {
    const f = await seed("OWN");
    const ownIssueId = await seedIssue(f.companyId, "OWN", f.agentId);
    const otherIssueId = await seedIssue(f.companyId, "OWN", f.agentId);
    const runId = await seedRun(f.companyId, f.agentId, ownIssueId, f.userId);
    const agentApp = app(agentActor(f, runId));

    for (let attempt = 1; attempt <= 21; attempt += 1) {
      const response = await postComment(agentApp, ownIssueId, `Own task comment ${attempt}`);
      expect(response.status, `own attempt ${attempt}: ${response.text}`).toBe(201);
    }
    expect(await countObserved(f.companyId, runId)).toBe(0);
    expect(await thresholdRows(f.companyId, runId)).toEqual([]);

    const firstCross = await postComment(agentApp, otherIssueId, "First cross-issue comment");
    expect(firstCross.status, firstCross.text).toBe(201);
    expect(await countObserved(f.companyId, runId)).toBe(1);
  });

  it("keeps PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT behaviour unchanged", async () => {
    expect(resolveCrossIssueInfluenceLimit({})).toBe(CROSS_ISSUE_INFLUENCE_LIMIT);
    expect(resolveCrossIssueInfluenceLimit({
      PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT: "25",
    })).toBe(25);

    const original = process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT;
    try {
      const f = await seed("LIM");
      const sourceIssueId = await seedIssue(f.companyId, "LIM", f.agentId);
      const targetIssueId = await seedIssue(f.companyId, "LIM", f.agentId);
      const runId = await seedRun(f.companyId, f.agentId, sourceIssueId, f.userId);
      const agentApp = app(agentActor(f, runId));

      process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT = "25";
      await spendObserved(f.companyId, f.agentId, runId, 24, targetIssueId);
      const allowed = await postComment(agentApp, targetIssueId, "Adjusted ordinary attempt 25");
      expect(allowed.status, allowed.text).toBe(201);
      const refused = await postComment(agentApp, targetIssueId, "Adjusted ordinary attempt 26");
      expect(refused.status, refused.text).toBe(429);
      expect(refused.body.details).toMatchObject({
        code: "cross_issue_influence_cap_exceeded",
        cap: 25,
        count: 26,
      });
    } finally {
      if (original === undefined) delete process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT;
      else process.env.PAPERCLIP_CROSS_ISSUE_INFLUENCE_LIMIT = original;
    }
  });
});

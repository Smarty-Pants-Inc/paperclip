// test-budget:allow-standalone-db: fork-only real-Postgres route proof of where an exhausted agent review round escalates for a board-key task and an agent-created task.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentApiKeys,
  agentWakeupRequests,
  authUsers,
  boardApiKeys,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
  type Db,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("review round escalation through real routes", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;
  const app = express();

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET ??= randomUUID();
    database = await startEmbeddedPostgresTestDatabase("review-round-escalation-");
    db = createDb(database.connectionString);
    home = await mkdtemp(join(tmpdir(), "review-round-escalation-"));
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(home, "assets")))));
    app.use(errorHandler);
  }, 120_000);

  afterAll(async () => {
    await heartbeatService(db).drainActiveRunExecutions().catch(() => undefined);
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 60_000);

  const hash = (token: string) => createHash("sha256").update(token).digest("hex");
  const waitForWakesDrained = async () => {
    await heartbeatService(db).drainActiveRunExecutions();
  };

  async function seed(input: {
    creator: "board-key" | "agent" | "agent-no-person";
    explicitResponsibleUserId?: boolean;
  }) {
    const companyId = randomUUID();
    const boardKeyUserId = randomUUID();
    const agentResponsibleUserId = randomUUID();
    const workerResponsibleUserId = randomUUID();
    const explicitUserId = randomUUID();
    const workerId = randomUUID();
    const checkerId = randomUUID();
    const creatorAgentId = randomUUID();
    const now = new Date();

    await db.insert(companies).values({
      id: companyId,
      name: "Review rounds",
      issuePrefix: `RR${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
    });
    await db.insert(authUsers).values([
      { id: boardKeyUserId, name: "Board Key Owner", email: `board-${boardKeyUserId}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: agentResponsibleUserId, name: "Agent Responsible User", email: `resp-${agentResponsibleUserId}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: workerResponsibleUserId, name: "Worker Responsible User", email: `worker-${workerResponsibleUserId}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: explicitUserId, name: "Explicit Responsible User", email: `explicit-${explicitUserId}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: boardKeyUserId, membershipRole: "owner", status: "active" },
      { companyId, principalType: "user", principalId: agentResponsibleUserId, membershipRole: "member", status: "active" },
      { companyId, principalType: "user", principalId: workerResponsibleUserId, membershipRole: "member", status: "active" },
      { companyId, principalType: "user", principalId: explicitUserId, membershipRole: "member", status: "active" },
    ]);
    const agentConfig = {
      adapterType: "process" as const,
      adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false, intervalSec: 0 } },
      status: "idle" as const,
      permissions: {},
    };
    await db.insert(agents).values([
      { id: workerId, companyId, name: "Worker W", role: "engineer", ...agentConfig },
      { id: checkerId, companyId, name: "Checker C", role: "qa", ...agentConfig },
      { id: creatorAgentId, companyId, name: "Creator Agent", role: "engineer", ...agentConfig },
    ]);

    const boardToken = `pcp_board_${randomUUID().replaceAll("-", "")}`;
    await db.insert(boardApiKeys).values({
      userId: boardKeyUserId,
      companyId,
      name: "Board key",
      keyHash: hash(boardToken),
    });

    const mkAgentToken = async (agentId: string, responsibleUserId: string) => {
      const token = `pcp_agent_${randomUUID().replaceAll("-", "")}`;
      await db.insert(agentApiKeys).values({
        companyId,
        agentId,
        name: `Key for ${agentId}`,
        responsibleUserId,
        scopeConfig: { kind: "standard" },
        keyHash: hash(token),
      });
      return token;
    };
    let createToken = boardToken;
    if (input.creator === "agent") {
      createToken = await mkAgentToken(creatorAgentId, agentResponsibleUserId);
    } else if (input.creator === "agent-no-person") {
      const creatorRunId = randomUUID();
      await db.insert(heartbeatRuns).values({
        id: creatorRunId,
        companyId,
        agentId: creatorAgentId,
        status: "running",
        startedAt: new Date(),
        contextSnapshot: {},
      });
      createToken = createLocalAgentJwt(creatorAgentId, companyId, "process", creatorRunId, null)!;
    }
    const createRes = await request(app)
      .post(`/api/companies/${companyId}/issues`)
      .set("authorization", `Bearer ${createToken}`)
      .send({
        title: "Round limit check",
        description: "Made-up test data for review round escalation.",
        status: "todo",
        assigneeAgentId: workerId,
        ...(input.explicitResponsibleUserId ? { responsibleUserId: explicitUserId } : {}),
        executionPolicy: {
          mode: "normal",
          stages: [{ type: "review", participants: [{ type: "agent", agentId: checkerId }] }],
        },
      });
    expect(createRes.status, JSON.stringify(createRes.body)).toBe(201);
    const issueId = createRes.body.id as string;
    await waitForWakesDrained();

    return {
      companyId,
      issueId,
      boardKeyUserId,
      agentResponsibleUserId,
      workerResponsibleUserId,
      explicitUserId,
      workerId,
      checkerId,
      creatorAgentId,
      boardToken,
      createToken,
    };
  }

  const patchIssue = (token: string, issueId: string, body: Record<string, unknown>) =>
    request(app).patch(`/api/issues/${issueId}`).set("authorization", `Bearer ${token}`).send(body);

  const freshRunToken = async (
    companyId: string,
    issueId: string,
    agentId: string,
    responsibleUserId: string | null,
  ) => {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      startedAt: new Date(),
      contextSnapshot: { issueId },
    });
    return createLocalAgentJwt(agentId, companyId, "process", runId, responsibleUserId)!;
  };

  const issueRow = async (issueId: string) =>
    (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;

  const wakesFor = async (companyId: string, agentId: string) =>
    db.select({ id: agentWakeupRequests.id, reason: agentWakeupRequests.reason, status: agentWakeupRequests.status })
      .from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)));

  async function assertEscalation(scenario: "board-key" | "board-key-explicit" | "agent") {
    const createdByAgent = scenario === "agent";
    const f = await seed({
      creator: createdByAgent ? "agent" : "board-key",
      explicitResponsibleUserId: scenario === "board-key-explicit",
    });
    const expectedUser = createdByAgent
      ? f.agentResponsibleUserId
      : scenario === "board-key-explicit"
        ? f.explicitUserId
        : f.boardKeyUserId;
    const row = await issueRow(f.issueId);
    // Record what creation stored for the escalation target resolution.
    expect(row).toMatchObject({
      companyId: f.companyId,
      assigneeAgentId: f.workerId,
      createdByAgentId: createdByAgent ? f.creatorAgentId : null,
      createdByUserId: createdByAgent ? null : f.boardKeyUserId,
      responsibleUserId: expectedUser,
    });
    const stageId = (row.executionPolicy as any).stages[0].id as string;

    for (let round = 1; round <= 3; round += 1) {
      const workerToken = await freshRunToken(f.companyId, f.issueId, f.workerId, f.workerResponsibleUserId);
      const submit = await patchIssue(workerToken, f.issueId, {
        status: "done",
        comment: `Round ${round} submission from worker`,
      });
      expect(submit.status, `round ${round} submit: ${JSON.stringify(submit.body)}`).toBe(200);
      await waitForWakesDrained();
      let current = await issueRow(f.issueId);
      expect(current).toMatchObject({ status: "in_review", assigneeAgentId: f.checkerId, assigneeUserId: null });
      expect(current.executionState).toMatchObject({
        status: "pending",
        currentStageId: stageId,
        currentParticipant: { type: "agent", agentId: f.checkerId },
        changesRequestedCount: round - 1,
      });

      const wakesBeforeDecision = new Set([
        ...(await wakesFor(f.companyId, f.workerId)).map((w) => w.id),
        ...(await wakesFor(f.companyId, f.checkerId)).map((w) => w.id),
      ]);
      const checkerToken = await freshRunToken(f.companyId, f.issueId, f.checkerId, f.workerResponsibleUserId);
      const changes = await patchIssue(checkerToken, f.issueId, {
        status: "in_progress",
        comment: `Round ${round} changes requested by checker`,
      });
      expect(changes.status, `round ${round} changes: ${JSON.stringify(changes.body)}`).toBe(200);
      await waitForWakesDrained();
      current = await issueRow(f.issueId);

      if (round < 3) {
        expect(current).toMatchObject({ status: "in_progress", assigneeAgentId: f.workerId, assigneeUserId: null });
        expect(current.executionState).toMatchObject({
          status: "changes_requested",
          changesRequestedCount: round,
        });
      } else {
        // After the third changes-requested round the pending review lands on the person.
        expect(current).toMatchObject({
          status: "in_review",
          assigneeAgentId: null,
          assigneeUserId: expectedUser,
        });
        expect(current.responsibleUserId).toBe(expectedUser);
        expect(current.createdByUserId).toBe(createdByAgent ? null : f.boardKeyUserId);
        expect(current.createdByAgentId).toBe(createdByAgent ? f.creatorAgentId : null);
        expect(current.executionState).toMatchObject({
          status: "pending",
          currentStageId: stageId,
          currentParticipant: { type: "user", userId: expectedUser },
          returnAssignee: { type: "agent", agentId: f.workerId },
          changesRequestedCount: 3,
        });
        const escalatedWakes = new Set([
          ...(await wakesFor(f.companyId, f.workerId)).map((w) => w.id),
          ...(await wakesFor(f.companyId, f.checkerId)).map((w) => w.id),
        ]);
        expect([...escalatedWakes].sort()).toEqual([...wakesBeforeDecision].sort());

        // The review must be visibly waiting on that person, not silently held.
        const read = await request(app).get(`/api/issues/${f.issueId}`).set("authorization", `Bearer ${f.boardToken}`);
        expect(read.status, JSON.stringify(read.body)).toBe(200);
        expect(read.body).toMatchObject({
          status: "in_review",
          assigneeAgentId: null,
          assigneeUserId: expectedUser,
          executionState: {
            status: "pending",
            currentParticipant: { type: "user", userId: expectedUser },
            changesRequestedCount: 3,
          },
        });
        expect(read.body.reviewAttention).toMatchObject({ state: "covered" });
        expect(read.body.reviewAttention.paths).toEqual(expect.arrayContaining([
          expect.objectContaining({ kind: "execution_participant", ref: expectedUser }),
          expect.objectContaining({ kind: "human_reviewer", ref: expectedUser }),
        ]));

        // Fourth round: neither W nor C can advance the escalated hold, and none get wakes.
        const beforeFourthRound = new Set([
          ...(await wakesFor(f.companyId, f.workerId)).map((w) => w.id),
          ...(await wakesFor(f.companyId, f.checkerId)).map((w) => w.id),
        ]);
        const fourthWorkerToken = await freshRunToken(f.companyId, f.issueId, f.workerId, f.workerResponsibleUserId);
        const fourthSubmit = await patchIssue(fourthWorkerToken, f.issueId, {
          status: "done",
          comment: "Round 4 submission from worker",
        });
        expect([403, 422], JSON.stringify(fourthSubmit.body)).toContain(fourthSubmit.status);
        expect(
          fourthSubmit.body.code === "issue_handed_off" ||
            String(fourthSubmit.body.error).includes("Only the escalated reviewer can advance the current execution stage"),
          JSON.stringify(fourthSubmit.body),
        ).toBe(true);
        await waitForWakesDrained();
        const fourthCheckerToken = await freshRunToken(f.companyId, f.issueId, f.checkerId, f.workerResponsibleUserId);
        const fourthChanges = await patchIssue(fourthCheckerToken, f.issueId, {
          status: "in_progress",
          comment: "Round 4 changes requested by checker",
        });
        expect([403, 422], JSON.stringify(fourthChanges.body)).toContain(fourthChanges.status);
        expect(
          fourthChanges.body.code === "issue_handed_off" ||
            String(fourthChanges.body.error).includes("Only the escalated reviewer can advance the current execution stage"),
          JSON.stringify(fourthChanges.body),
        ).toBe(true);
        await waitForWakesDrained();
        const afterFourthRound = await issueRow(f.issueId);
        expect(afterFourthRound).toMatchObject({
          status: "in_review",
          assigneeAgentId: null,
          assigneeUserId: expectedUser,
          executionState: {
            status: "pending",
            currentParticipant: { type: "user", userId: expectedUser },
            changesRequestedCount: 3,
          },
        });
        const endWakes = new Set([
          ...(await wakesFor(f.companyId, f.workerId)).map((w) => w.id),
          ...(await wakesFor(f.companyId, f.checkerId)).map((w) => w.id),
        ]);
        expect([...endWakes].sort()).toEqual([...beforeFourthRound].sort());
      }
    }
    return { f, expectedUser };
  }

  it("escalates a board-key-created task to the board key's user after three changes-requested rounds", async () => {
    const { f, expectedUser } = await assertEscalation("board-key");
    expect(expectedUser).toBe(f.boardKeyUserId);
    expect(expectedUser).not.toBe(f.workerResponsibleUserId);
    expect(expectedUser).not.toBe(f.agentResponsibleUserId);
  });

  it("prefers an explicit responsible user on a board-key-created task over the board key's user", async () => {
    const { f, expectedUser } = await assertEscalation("board-key-explicit");
    expect(expectedUser).toBe(f.explicitUserId);
    expect(expectedUser).not.toBe(f.boardKeyUserId);
    expect(f.workerResponsibleUserId).not.toBe(f.explicitUserId);
  });

  it("escalates an agent-created task to the agent key's responsible user", async () => {
    const { f, expectedUser } = await assertEscalation("agent");
    expect(expectedUser).toBe(f.agentResponsibleUserId);
    expect(expectedUser).not.toBe(f.workerResponsibleUserId);
  });

  it("fails to escalate an agent-created task with no person and keeps waking the worker after three rounds", async () => {
    const f = await seed({ creator: "agent-no-person" });
    const created = await issueRow(f.issueId);
    expect(created).toMatchObject({
      companyId: f.companyId,
      assigneeAgentId: f.workerId,
      createdByAgentId: f.creatorAgentId,
      createdByUserId: null,
      responsibleUserId: null,
    });
    const stageId = (created.executionPolicy as any).stages[0].id as string;

    let wakesBeforeThirdDecision: string[] = [];
    for (let round = 1; round <= 3; round += 1) {
      const workerToken = await freshRunToken(f.companyId, f.issueId, f.workerId, f.workerResponsibleUserId);
      const submit = await patchIssue(workerToken, f.issueId, {
        status: "done",
        comment: `Round ${round} submission from worker`,
      });
      expect(submit.status, `round ${round} submit: ${JSON.stringify(submit.body)}`).toBe(200);
      await waitForWakesDrained();
      const pending = await issueRow(f.issueId);
      expect(pending).toMatchObject({ status: "in_review", assigneeAgentId: f.checkerId });
      expect(pending.executionState).toMatchObject({
        status: "pending",
        currentStageId: stageId,
        changesRequestedCount: round - 1,
      });
      if (round === 3) {
        wakesBeforeThirdDecision = [
          ...(await wakesFor(f.companyId, f.workerId)).map((w) => w.id),
          ...(await wakesFor(f.companyId, f.checkerId)).map((w) => w.id),
        ].sort();
      }
      const checkerToken = await freshRunToken(f.companyId, f.issueId, f.checkerId, f.workerResponsibleUserId);
      const changes = await patchIssue(checkerToken, f.issueId, {
        status: "in_progress",
        comment: `Round ${round} changes requested by checker`,
      });
      expect(changes.status, `round ${round} changes: ${JSON.stringify(changes.body)}`).toBe(200);
      await waitForWakesDrained();
    }

    const afterCap = await issueRow(f.issueId);
    const wakesAfterCap = [
      ...(await wakesFor(f.companyId, f.workerId)).map((w) => w.id),
      ...(await wakesFor(f.companyId, f.checkerId)).map((w) => w.id),
    ].sort();
    const read = await request(app).get(`/api/issues/${f.issueId}`).set("authorization", `Bearer ${f.boardToken}`);
    expect(read.status, JSON.stringify(read.body)).toBe(200);

    // Desired contract: after three agent changes-requested rounds the review is
    // visibly waiting on a person and W/C receive no further wakes. With no
    // responsible/creator user, base instead hands back to W and wakes it again.
    expect.soft({
      status: afterCap.status,
      assigneeAgentId: afterCap.assigneeAgentId,
      assigneeUserId: afterCap.assigneeUserId,
      executionState: afterCap.executionState,
      reviewAttention: read.body.reviewAttention,
      wakesAfterCap,
      wakesBeforeThirdDecision,
    }).toMatchObject({
      status: "in_review",
      assigneeAgentId: null,
      assigneeUserId: expect.any(String),
      executionState: {
        status: "pending",
        currentParticipant: { type: "user", userId: expect.any(String) },
        changesRequestedCount: 3,
      },
      reviewAttention: { state: "covered" },
      wakesAfterCap: wakesBeforeThirdDecision,
    });

    const fourthWorkerToken = await freshRunToken(f.companyId, f.issueId, f.workerId, f.workerResponsibleUserId);
    const fourthSubmit = await patchIssue(fourthWorkerToken, f.issueId, {
      status: "done",
      comment: "Round 4 submission from worker",
    });
    expect.soft(fourthSubmit.status, JSON.stringify(fourthSubmit.body)).not.toBe(200);
  });
});

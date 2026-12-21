import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { agentRoutes } from "../routes/agents.js";
import { heartbeatService } from "../services/heartbeat.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a paused agent's reopened done task across resume", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let app: ReturnType<typeof express>;
  let lifecycleWorker: ReturnType<typeof configureAgentLifecycle>;
  const dispatchedRunIds: string[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paused-done-resume-cycle-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    lifecycleWorker = configureAgentLifecycle(db, {
      requiredPluginIds: async () => [],
      runPlugin: async () => "complete",
      runHost: async () => "complete",
    });
    registerServerAdapter({
      type: "codex_local",
      supportsLocalAgentJwt: false,
      execute: async (input) => {
        dispatchedRunIds.push(input.runId);
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({
        adapterType: "codex_local",
        status: "pass",
        checks: [],
        testedAt: new Date().toISOString(),
      }),
    });
    app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = {
        type: "board",
        source: "local_implicit",
        userId: "board",
      };
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use("/api", agentRoutes(db, {} as Parameters<typeof agentRoutes>[1]));
    app.use(errorHandler);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await lifecycleWorker?.stop();
    unregisterServerAdapter("codex_local");
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seedDoneTaskWithSucceededRun() {
    const companyId = randomUUID();
    const userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({
      id: userId,
      name: "Board",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(authUsers).values({
      id: "board",
      name: "Board",
      email: "board@example.test",
      createdAt: new Date(),
      updatedAt: new Date(),
    }).onConflictDoNothing();
    await db.insert(companies).values({
      id: companyId,
      name: "Resume comment fixture",
      issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "owner",
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: "board",
      status: "active",
      membershipRole: "owner",
    }).onConflictDoNothing();

    const agentId = randomUUID();
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Builder",
      role: "engineer",
      status: "idle",
      lifecycleState: "ready",
      lifecycleHolds: [],
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {},
    });
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Finished task",
      status: "done",
      assigneeAgentId: agentId,
      responsibleUserId: userId,
      issueNumber: 1,
    });
    const runId = randomUUID();
    const finishedAt = new Date(Date.now() - 120_000);
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "succeeded",
      runtimeMode: "native",
      invocationSource: "automation",
      issueId,
      nativeIssueId: issueId,
      responsibleUserId: userId,
      contextSnapshot: { issueId, taskId: issueId },
      createdAt: new Date(finishedAt.getTime() - 60_000),
      startedAt: new Date(finishedAt.getTime() - 50_000),
      finishedAt,
      resultJson: { stopReason: "completed" },
    });
    return { companyId, agentId, issueId };
  }

  it("keeps the task waiting while paused, then runs it once when the agent resumes", async () => {
    const { companyId, agentId, issueId } = await seedDoneTaskWithSucceededRun();

    const pause = await request(app).post(`/api/agents/${agentId}/pause`).send({});
    expect(pause.status, JSON.stringify(pause.body)).toBe(200);
    await heartbeat.cancelActiveForAgent(agentId);
    await lifecycleWorker.process(agentId);
    const [pausedAgent] = await db.select().from(agents).where(eq(agents.id, agentId));
    expect(pausedAgent).toMatchObject({
      status: "paused",
      lifecycleState: "paused",
      lifecycleHolds: ["manual"],
    });

    const comment = await request(app)
      .post(`/api/issues/${issueId}/comments`)
      .send({ body: "Resume this task.", resume: true });
    expect(comment.status, JSON.stringify(comment.body)).toBe(201);

    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });

    const [waiting] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(waiting).toMatchObject({ status: "todo", assigneeAgentId: agentId });
    const holds = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId),
    ));
    expect(holds, "a person-paused agent's reopened done task is not blocked to the board").toEqual([]);
    const deferred = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"),
    ));
    expect(deferred).toHaveLength(1);
    expect(deferred[0]).toMatchObject({
      reason: "issue_reopened_via_comment",
    });
    expect(deferred[0]?.payload).toMatchObject({
      issueId,
      resumeIntent: true,
      executionWait: { reason: "agent.not_invokable", trigger: "pause_lifted" },
    });

    const resume = await request(app).post(`/api/agents/${agentId}/resume`).send({});
    expect(resume.status, JSON.stringify(resume.body)).toBe(200);
    await lifecycleWorker.process(agentId);
    const [resumedAgent] = await db.select().from(agents).where(eq(agents.id, agentId));
    expect(resumedAgent).toMatchObject({ status: "idle", lifecycleState: "ready", lifecycleHolds: [] });

    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: deferred[0]!.id });
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();

    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId),
    ));
    const reopenedRuns = runs.filter((run) =>
      (run.contextSnapshot as Record<string, unknown> | null)?.source === "issue.comment.reopen");
    expect(reopenedRuns, "the resumed comment starts exactly one run").toHaveLength(1);
    expect(reopenedRuns[0]).toMatchObject({ status: "succeeded" });
    expect(dispatchedRunIds.filter((id) => id === reopenedRuns[0]!.id)).toHaveLength(1);
  }, 120_000);
});

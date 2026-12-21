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
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { completingBackend } from "./helpers/completing-native-backend.js";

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
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    const completing = completingBackend(db, { finishesTask: true });
    heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: (execution, context) => {
        const backend = completing(execution, context);
        return {
          ...backend,
          openSession: async (input) => {
            dispatchedRunIds.push(execution.binding.runId);
            return backend.openSession(input);
          },
          ...(backend.recoverSession
            ? {
                recoverSession: async (snapshot, options) => {
                  dispatchedRunIds.push(execution.binding.runId);
                  return backend.recoverSession!(snapshot, options);
                },
              }
            : {}),
        };
      },
    });
    lifecycleWorker = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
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
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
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
    return { companyId, agentId, issueId, seededRunId: runId };
  }

  it("keeps the task waiting while paused, then runs it once when the agent resumes", async () => {
    const { companyId, agentId, issueId, seededRunId } = await seedDoneTaskWithSucceededRun();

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
    expect(dispatchedRunIds, "no run is dispatched before the agent resumes").toEqual([]);
    const runsBeforeResume = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId),
    ));
    expect(runsBeforeResume.map((run) => run.id)).toEqual([seededRunId]);

    const resume = await request(app).post(`/api/agents/${agentId}/resume`).send({});
    expect(resume.status, JSON.stringify(resume.body)).toBe(200);
    await lifecycleWorker.process(agentId);
    const [resumedAgent] = await db.select().from(agents).where(eq(agents.id, agentId));
    expect(resumedAgent).toMatchObject({ status: "idle", lifecycleState: "ready", lifecycleHolds: [] });

    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: deferred[0]!.id });
    await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.drainActiveRunExecutions();

    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId),
    ));
    const newRuns = runs.filter((run) => run.id !== seededRunId);
    expect(newRuns, "the resumed comment starts exactly one new task run").toHaveLength(1);
    expect(newRuns[0]).toMatchObject({ status: "succeeded", runtimeMode: "native" });
    expect(newRuns[0]?.contextSnapshot).toMatchObject({
      source: "issue.comment.reopen",
      wakeReason: "issue_reopened_via_comment",
      resumeIntent: true,
    });
    expect(dispatchedRunIds, "the task has exactly one total dispatch").toEqual([newRuns[0]!.id]);
    expect(dispatchedRunIds.filter((id) => id === newRuns[0]!.id)).toHaveLength(1);

    const [finishedIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(finishedIssue?.status, "the resumed run records a durable done disposition").toBe("done");
    const repairRuns = runs.filter((run) =>
      (run.contextSnapshot as Record<string, unknown> | null)?.source === "issue.deliberate_wait_disposition_repair");
    expect(repairRuns, "no disposition-repair run follows the durable disposition").toEqual([]);
    const recoveryActions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId),
    ));
    expect(recoveryActions).toEqual([]);
  }, 120_000);
});

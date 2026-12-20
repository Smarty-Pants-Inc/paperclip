// Fork integration test: an agent run of a routine with responsible person U
// creates a task (createdByAgentId = the agent, no assignee user, inherited
// responsibleUserId = U). The agent asks U a question on that task through the
// product's real ask_user_questions path. The question card must reach U's
// Inbox "Assigned to you" query (attention view=mine, the default filter on
// /decisions) exactly once, and U's answer must be accepted and wake the agent.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, desc, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companyMemberships,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { routineRoutes } from "../routes/routines.js";
import { startTaskDrain, stopTaskDrain } from "../services/task-admission.js";
import {
  describeEmbeddedPostgres,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a routine agent's question reaches the responsible person's Assigned to you inbox (fork)", () => {
  const ctx = useEmbeddedPostgres("agent-question-responsible-");

  async function seedRoutineAgent(companyId: string, userId: string) {
    await ctx.db.insert(authUsers).values({
      id: userId,
      name: "Responsible Person",
      email: `${userId}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    const [agent] = await ctx.db
      .insert(agents)
      .values({
        companyId,
        name: "Routine Agent",
        role: "engineer",
        adapterType: "process",
        adapterConfig: {},
        runtimeConfig: {},
        permissions: {},
        status: "idle",
      })
      .returning();
    await ctx.db.insert(companyMemberships).values({
      companyId,
      principalType: "agent",
      principalId: agent!.id,
      status: "active",
      membershipRole: "member",
      updatedAt: new Date(),
    });
    return agent!;
  }

  it("shows the question once in U's Assigned to you feed and wakes the agent on U's answer", async () => {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Agent question reach");
    const agent = await seedRoutineAgent(f.companyId, f.userId);

    // Keep admitted wakes queued instead of executing a real adapter in-process.
    startTaskDrain({ purpose: "idle" });
    try {

    // A real run of the agent starts the routine. The run is left running
    // because no executor is started in this route-level integration test.
    const [triggerRun] = await ctx.db
      .insert(heartbeatRuns)
      .values({
        companyId: f.companyId,
        agentId: agent.id,
        status: "running",
        invocationSource: "on_demand",
        startedAt: new Date(),
      })
      .returning();

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      const actorKind = req.header("x-test-actor");
      const runId = req.header("x-test-run-id");
      (req as any).actor =
        actorKind === "agent"
          ? {
              type: "agent",
              source: "agent_jwt",
              agentId: agent.id,
              companyId: f.companyId,
              runId,
              onBehalfOfUserId: f.userId,
              onBehalfOfMemberships: [
                {
                  companyId: f.companyId,
                  principalType: "user",
                  membershipRole: "owner",
                  status: "active",
                },
              ],
            }
          : f.actor;
      next();
    });
    app.use("/api", routineRoutes(ctx.db));
    app.use("/api", issueRoutes(ctx.db, {} as never, {}));
    app.use("/api", attentionRoutes(ctx.db));
    app.use(errorHandler);

    // U owns the routine, so its responsible person is U.
    const routineRes = await request(app)
      .post(`/api/companies/${f.companyId}/routines`)
      .send({
        title: "Prepare the weekly customer summary",
        description: "Draft the summary and ask before sending anything.",
        assigneeAgentId: agent.id,
      });
    expect(routineRes.status, JSON.stringify(routineRes.body)).toBe(201);
    const routine = routineRes.body as { id: string; responsibleUserId: string | null };
    expect(routine.responsibleUserId).toBe(f.userId);

    // The agent run starts the routine, which creates the task.
    const runRes = await request(app)
      .post(`/api/routines/${routine.id}/run`)
      .set("x-test-actor", "agent")
      .set("x-test-run-id", triggerRun!.id)
      .send({});
    expect(runRes.status, JSON.stringify(runRes.body)).toBe(202);
    const routineRun = runRes.body as { status: string; linkedIssueId: string | null };
    expect(routineRun.status, JSON.stringify(runRes.body)).toBe("issue_created");
    expect(routineRun.linkedIssueId).toBeTruthy();
    const issueId = routineRun.linkedIssueId!;

    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, issueId));
    expect(task, "the routine run should create a task").toBeDefined();
    expect(task).toMatchObject({
      companyId: f.companyId,
      createdByAgentId: agent.id,
      createdByUserId: null,
      responsibleUserId: f.userId,
      assigneeAgentId: agent.id,
      assigneeUserId: null,
    });

    // The agent's queued work run on the new task asks U a question through the
    // real interaction route. No addressee is supplied; the responsible person
    // is inherited from the task, not copied into addresseeUserId by the caller.
    const queuedRuns = await ctx.db
      .select()
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.issueId, issueId)))
      .orderBy(desc(heartbeatRuns.createdAt));
    const workRun = queuedRuns.find((run) => run.id !== triggerRun!.id);
    expect(workRun, "routine task creation should queue a run for the assigned agent").toBeDefined();

    const questionRes = await request(app)
      .post(`/api/issues/${issueId}/interactions`)
      .set("x-test-actor", "agent")
      .set("x-test-run-id", workRun!.id)
      .send({
        kind: "ask_user_questions",
        continuationPolicy: "wake_assignee",
        idempotencyKey: `question-${randomUUID()}`,
        payload: {
          version: 1,
          title: "Which option should I use?",
          questions: [
            {
              id: "option",
              prompt: "Which option should I use for the summary?",
              selectionMode: "single",
              required: true,
              options: [
                { id: "option_a", label: "Option A" },
                { id: "option_b", label: "Option B" },
              ],
            },
          ],
        },
      });
    expect(questionRes.status, JSON.stringify(questionRes.body)).toBe(201);
    const question = questionRes.body as {
      id: string;
      kind: string;
      status: string;
      createdByAgentId: string | null;
      addresseeUserId: string | null;
      addresseeAgentId: string | null;
    };
    expect(question).toMatchObject({
      kind: "ask_user_questions",
      status: "pending",
      createdByAgentId: agent.id,
      addresseeUserId: null,
      addresseeAgentId: null,
    });

    // U's Inbox "Assigned to you" filter loads attention view=mine.
    const mineRes = await request(app).get(
      `/api/companies/${f.companyId}/attention?all=true&view=mine`,
    );
    expect(mineRes.status, JSON.stringify(mineRes.body)).toBe(200);
    const allRes = await request(app).get(
      `/api/companies/${f.companyId}/attention?all=true&view=all`,
    );
    expect(allRes.status, JSON.stringify(allRes.body)).toBe(200);

    type FeedItem = {
      sourceKind: string;
      subject: { id: string };
      audience: { kind: string; userId: string | null; reason: string };
    };
    const mineQuestions = (mineRes.body.items as FeedItem[]).filter(
      (item) =>
        item.sourceKind === "issue_thread_interaction" && item.subject.id === question.id,
    );
    const allQuestion = (allRes.body.items as FeedItem[]).find(
      (item) =>
        item.sourceKind === "issue_thread_interaction" && item.subject.id === question.id,
    );
    const diagnosis =
      `question=${question.id} in U's view=mine ${mineQuestions.length} time(s); ` +
      `in view=all audience=${JSON.stringify(allQuestion?.audience ?? null)}`;

    // The card must be in U's Assigned to you feed exactly once.
    expect.soft(mineQuestions.length, diagnosis).toBe(1);
    if (mineQuestions.length > 0) {
      expect.soft(mineQuestions[0]!.audience).toMatchObject({
        kind: "user",
        userId: f.userId,
      });
    }

    // U answers the question from the card.
    const answerRes = await request(app)
      .post(`/api/issues/${issueId}/interactions/${question.id}/respond`)
      .send({
        answers: [{ questionId: "option", optionIds: ["option_a"] }],
      });
    expect(answerRes.status, JSON.stringify(answerRes.body)).toBe(200);

    const [answered] = await ctx.db
      .select()
      .from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, question.id));
    expect(answered?.status).toBe("answered");

    // The answer reaches the agent through a durable wake request.
    const [wake] = await ctx.db
      .select()
      .from(agentWakeupRequests)
      .where(
        and(
          eq(agentWakeupRequests.companyId, f.companyId),
          eq(agentWakeupRequests.agentId, agent.id),
          eq(agentWakeupRequests.idempotencyKey, `question-response:${question.id}`),
        ),
      );
    expect(wake, "answering the question should enqueue a wake for the agent").toBeDefined();
    expect(["failed", "cancelled"]).not.toContain(wake!.status);
    } finally {
      stopTaskDrain();
    }
  });
});

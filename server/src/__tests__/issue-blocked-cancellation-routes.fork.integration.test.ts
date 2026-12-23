import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  companies,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueRelations,
  issueThreadInteractions,
  issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;

describePostgres("blocked issue status transitions with unresolved blockers", () => {
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-blocked-cancellation-");
    db = createDb(tempDb.connectionString);
  }, 30_000);

  afterEach(async () => {
    await db.delete(issueThreadInteractions);
    await db.delete(issueRelations);
    await db.delete(issueComments);
    await db.delete(activityLog);
    await db.delete(heartbeatRunEvents);
    await db.delete(heartbeatRuns);
    await db.delete(agentWakeupRequests);
    await db.delete(issues);
    await db.delete(agents);
    await db.delete(companies);
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  async function seedBlockedTask() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const blockedIssueId = randomUUID();
    const blockerIssueId = randomUUID();
    const interactionId = randomUUID();
    const runId = randomUUID();
    const prefix = `BC${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`;

    await db.insert(companies).values({
      id: companyId,
      name: "Blocked Cancellation Co",
      issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      role: "engineer",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(issues).values([
      {
        id: blockedIssueId,
        companyId,
        title: "Blocked task",
        status: "blocked",
        priority: "medium",
        assigneeAgentId: agentId,
        issueNumber: 1,
        identifier: `${prefix}-1`,
      },
      {
        id: blockerIssueId,
        companyId,
        title: "Unresolved blocker",
        status: "todo",
        priority: "medium",
        issueNumber: 2,
        identifier: `${prefix}-2`,
      },
    ]);
    await db.insert(issueRelations).values({
      companyId,
      issueId: blockerIssueId,
      relatedIssueId: blockedIssueId,
      type: "blocks",
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      invocationSource: "manual",
      status: "running",
      startedAt: new Date(),
      contextSnapshot: { issueId: blockedIssueId },
    });
    await db.insert(issueThreadInteractions).values({
      id: interactionId,
      companyId,
      issueId: blockedIssueId,
      kind: "ask_user_questions",
      payload: {
        version: 1,
        questions: [
          {
            id: "confirm",
            prompt: "Should this task continue?",
            selectionMode: "single",
            options: [
              { id: "yes", label: "Yes" },
              { id: "no", label: "No" },
            ],
          },
        ],
      },
    });

    return { companyId, agentId, blockedIssueId, blockerIssueId, interactionId, runId };
  }

  function appFor(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = actor;
      next();
    });
    app.use("/api", issueRoutes(db, {} as any));
    app.use(errorHandler);
    return app;
  }

  function agentActor(companyId: string, agentId: string, runId: string): Express.Request["actor"] {
    return {
      type: "agent",
      source: "agent_jwt",
      companyId,
      agentId,
      runId,
    };
  }

  it("lets the assigned agent cancel a blocked task with unresolved blockers", async () => {
    const f = await seedBlockedTask();
    const res = await request(appFor(agentActor(f.companyId, f.agentId, f.runId)))
      .patch(`/api/issues/${f.blockedIssueId}`)
      .send({ status: "cancelled" });

    expect(res.status, JSON.stringify(res.body)).toBe(200);
    expect(res.body).toMatchObject({ id: f.blockedIssueId, status: "cancelled" });

    const [issue] = await db.select().from(issues).where(eq(issues.id, f.blockedIssueId));
    expect(issue?.status).toBe("cancelled");
    expect(issue?.cancelledAt).not.toBeNull();

    const [interaction] = await db
      .select()
      .from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, f.interactionId));
    expect(interaction?.status).toBe("expired");

    const runsAfter = await db.select().from(heartbeatRuns);
    expect(runsAfter.map((run) => run.id)).toEqual([f.runId]);
    expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
  });

  it.each(["todo", "in_progress"])(
    "still refuses an agent moving a blocked task to %s while blockers are unresolved",
    async (status) => {
      const f = await seedBlockedTask();
      const res = await request(appFor(agentActor(f.companyId, f.agentId, f.runId)))
        .patch(`/api/issues/${f.blockedIssueId}`)
        .send({ status });

      expect(res.status, JSON.stringify(res.body)).toBe(409);
      expect(res.body.error).toBe("Issue follow-up blocked by unresolved blockers");

      const [issue] = await db.select().from(issues).where(eq(issues.id, f.blockedIssueId));
      expect(issue?.status).toBe("blocked");
      expect(await db.select().from(heartbeatRuns)).toHaveLength(1);
    },
  );

  it("refuses a peer agent cancelling another agent's blocked task with unresolved blockers", async () => {
    const f = await seedBlockedTask();
    const peerAgentId = randomUUID();
    const peerRunId = randomUUID();
    await db.insert(agents).values({
      id: peerAgentId,
      companyId: f.companyId,
      name: "Peer",
      role: "engineer",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(heartbeatRuns).values({
      id: peerRunId,
      companyId: f.companyId,
      agentId: peerAgentId,
      invocationSource: "manual",
      status: "running",
      startedAt: new Date(),
      contextSnapshot: { issueId: f.blockedIssueId },
    });

    const res = await request(appFor(agentActor(f.companyId, peerAgentId, peerRunId)))
      .patch(`/api/issues/${f.blockedIssueId}`)
      .send({ status: "cancelled" });

    expect(res.status, JSON.stringify(res.body)).toBe(409);
    expect(res.body.error).toBe("Issue follow-up blocked by unresolved blockers");

    const [issue] = await db.select().from(issues).where(eq(issues.id, f.blockedIssueId));
    expect(issue?.status).toBe("blocked");
    expect(issue?.assigneeAgentId).toBe(f.agentId);
    const [interaction] = await db
      .select()
      .from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, f.interactionId));
    expect(interaction?.status).not.toBe("expired");
    expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
  });

  it("still refuses an assigned agent closing a blocked task as done while blockers are unresolved", async () => {
    const f = await seedBlockedTask();
    const res = await request(appFor(agentActor(f.companyId, f.agentId, f.runId)))
      .patch(`/api/issues/${f.blockedIssueId}`)
      .send({ status: "done" });

    expect(res.status, JSON.stringify(res.body)).toBe(409);
    expect(res.body.error).toBe("Issue follow-up blocked by unresolved blockers");

    const [issue] = await db.select().from(issues).where(eq(issues.id, f.blockedIssueId));
    expect(issue?.status).toBe("blocked");
    expect(issue?.completedAt).toBeNull();
    expect(await db.select().from(heartbeatRuns)).toHaveLength(1);
    expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
  });

  it("refuses an assigned agent's done through a review stage while blockers are unresolved", async () => {
    const f = await seedBlockedTask();
    const reviewerAgentId = randomUUID();
    const stageId = randomUUID();
    await db.insert(agents).values({
      id: reviewerAgentId,
      companyId: f.companyId,
      name: "Reviewer",
      role: "qa",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db
      .update(issues)
      .set({
        executionPolicy: {
          stages: [
            {
              id: stageId,
              type: "review",
              participants: [{ type: "agent", agentId: reviewerAgentId }],
            },
          ],
        },
      })
      .where(eq(issues.id, f.blockedIssueId));

    const res = await request(appFor(agentActor(f.companyId, f.agentId, f.runId)))
      .patch(`/api/issues/${f.blockedIssueId}`)
      .send({ status: "done" });

    expect(res.status, JSON.stringify(res.body)).toBe(409);
    expect(res.body.error).toBe("Issue follow-up blocked by unresolved blockers");

    const [issue] = await db.select().from(issues).where(eq(issues.id, f.blockedIssueId));
    expect(issue?.status).toBe("blocked");
    expect(issue?.assigneeAgentId).toBe(f.agentId);
    expect(issue?.executionState).toBeNull();
    expect(issue?.executionPolicy).toMatchObject({
      stages: [{ id: stageId, type: "review" }],
    });
    expect(await db.select().from(heartbeatRuns)).toHaveLength(1);
    expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
  });
});

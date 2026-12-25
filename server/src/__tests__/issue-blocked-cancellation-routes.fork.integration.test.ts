import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  companies,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issueRelations,
  issueThreadInteractions,
  issueTreeHolds,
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
    await db.delete(issueTreeHolds);
    await db.delete(issueRecoveryActions);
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

  it("keeps what the stopped run had recorded", async () => {
    const f = await seedBlockedTask();
    await db.update(issues).set({ executionRunId: f.runId }).where(eq(issues.id, f.blockedIssueId));
    await db.update(heartbeatRuns).set({ resultJson: { partial: "kept" } }).where(eq(heartbeatRuns.id, f.runId));
    const [before] = await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1,
      eventType: "tool.execution.completed", payload: { tool: "read_file", output: "kept" } }).returning();
    const res = await request(appFor(agentActor(f.companyId, f.agentId, f.runId)))
      .patch(`/api/issues/${f.blockedIssueId}`).send({ status: "cancelled" });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({ resultJson: { partial: "kept" } });
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId));
    expect(events.find((event) => event.id === before!.id)).toEqual(before);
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

  /** Another agent of the company with a running run. */
  async function anotherAgent(companyId: string, taskId: string, values: Partial<typeof agents.$inferInsert> = {}) {
    const agentId = randomUUID(), runId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Another agent", role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {}, ...values });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "manual", status: "running",
      startedAt: new Date(), contextSnapshot: { issueId: taskId } });
    return agentActor(companyId, agentId, runId);
  }

  async function expectUntouched(f: Awaited<ReturnType<typeof seedBlockedTask>>, now: Partial<typeof issues.$inferSelect> = {}) {
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.blockedIssueId));
    expect(issue).toMatchObject({ status: "blocked", cancelledAt: null, assigneeAgentId: f.agentId, assigneeUserId: null, ...now });
    const [interaction] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, f.interactionId));
    expect(interaction?.status).toBe("pending");
    expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
  }

  it("lets the assignee's manager cancel the blocked task in one call", async () => {
    const f = await seedBlockedTask();
    const manager = await anotherAgent(f.companyId, f.blockedIssueId, { name: "Lead", role: "manager" });
    await db.update(agents).set({ reportsTo: manager.agentId }).where(eq(agents.id, f.agentId));
    const res = await request(appFor(manager)).patch(`/api/issues/${f.blockedIssueId}`).send({ status: "cancelled" });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    expect(res.body).toMatchObject({ id: f.blockedIssueId, status: "cancelled", assigneeAgentId: f.agentId });
    expect((await db.select().from(issues).where(eq(issues.id, f.blockerIssueId)))[0]?.status).toBe("todo");
    expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
  });

  it("asks who may change the task as for a task without an open blocker", async () => {
    // Every agent that sees a task may change it, with an open blocker or without one.
    const f = await seedBlockedTask();
    const colleague = await anotherAgent(f.companyId, f.blockedIssueId);
    const cancel = (id: string) => request(appFor(colleague)).patch(`/api/issues/${id}`).send({ status: "cancelled" });
    await db.insert(issues).values({ companyId: f.companyId, id: randomUUID(), title: "Not blocked", status: "todo", priority: "medium",
      assigneeAgentId: f.agentId, issueNumber: 3, identifier: "FREE-3" });
    const [free] = await db.select().from(issues).where(eq(issues.identifier, "FREE-3"));
    expect((await cancel(free!.id)).status, "without a blocker").toBe(200);
    // A task that the agent may not see stays closed to it.
    await db.update(issues).set({ visibility: "private" }).where(eq(issues.id, f.blockedIssueId));
    const refused = await cancel(f.blockedIssueId);
    expect([403, 404], JSON.stringify(refused.body)).toContain(refused.status);
    await expectUntouched(f);
    await db.update(issues).set({ visibility: "open" }).where(eq(issues.id, f.blockedIssueId));
    expect((await cancel(f.blockedIssueId)).status, "with a blocker").toBe(200);
  });

  it("refuses a low-trust agent, a paused task and a recovery hold", async () => {
    const f = await seedBlockedTask();
    const cancel = () => request(appFor(agentActor(f.companyId, f.agentId, f.runId)))
      .patch(`/api/issues/${f.blockedIssueId}`).send({ status: "cancelled" });

    await db.update(agents).set({ permissions: { trustPreset: "low_trust_review", authorizationPolicy: {
      trustBoundary: { mode: "low_trust_review", companyId: f.companyId, rootIssueId: f.blockedIssueId } } } }).where(eq(agents.id, f.agentId));
    const lowTrust = await cancel();
    expect(lowTrust.status, "low trust").toBe(403);
    expect(lowTrust.body.error).toBe("Low-trust actors cannot use this control-plane surface");
    await expectUntouched(f);
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, f.agentId));

    const [pause] = await db.insert(issueTreeHolds).values({ companyId: f.companyId, rootIssueId: f.blockedIssueId, mode: "pause",
      status: "active", reason: "A person paused this", createdByActorType: "user", createdByUserId: "board" }).returning();
    const paused = await cancel();
    expect(paused.status, "paused").toBe(409);
    expect(paused.body.error).toBe("Issue follow-up blocked by active subtree pause hold");
    await expectUntouched(f);
    await db.delete(issueTreeHolds).where(eq(issueTreeHolds.id, pause!.id));

    const [hold] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.blockedIssueId,
      kind: "active_run_watchdog", cause: "legacy_execution_requires_reconciliation", fingerprint: f.runId, status: "active",
      nextAction: "Inspect the source run.", evidence: { runId: f.runId } }).returning();
    const held = await cancel();
    expect(held.status, "recovery hold").toBe(409);
    expect(held.body).toMatchObject({ details: { recoveryActionId: hold!.id } });
    await expectUntouched(f);
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));

    expect((await cancel()).status, "nothing holds it").toBe(200);
  });

  it("refuses a cancellation that names a new assignee in the same call", async () => {
    const f = await seedBlockedTask();
    const manager = await anotherAgent(f.companyId, f.blockedIssueId, { name: "Lead", role: "manager" });
    await db.update(agents).set({ reportsTo: manager.agentId }).where(eq(agents.id, f.agentId));
    for (const actor of [manager, agentActor(f.companyId, f.agentId, f.runId)]) {
      for (const body of [{ assigneeAgentId: manager.agentId }, { assigneeAgentId: null }]) {
        const res = await request(appFor(actor)).patch(`/api/issues/${f.blockedIssueId}`).send({ status: "cancelled", ...body });
        expect(res.status, JSON.stringify([body, res.body])).toBe(409);
        expect(res.body.error).toBe("Issue follow-up blocked by unresolved blockers");
        await expectUntouched(f);
      }
    }
    const same = await request(appFor(manager)).patch(`/api/issues/${f.blockedIssueId}`).send({ status: "cancelled", assigneeAgentId: f.agentId });
    expect(same.status, JSON.stringify(same.body)).toBe(200);
  });

  it.each([["another agent", "blocked"], ["another agent", "todo"], ["a person", "blocked"], ["a person", "todo"]] as const)(
    "refuses the cancellation when the task gets another assignee while it is being decided: %s, then %s", async (who, status) => {
    const f = await seedBlockedTask();
    const now = { status, ...who === "a person" ? { assigneeAgentId: null, assigneeUserId: "board" }
      : { assigneeAgentId: (await anotherAgent(f.companyId, f.blockedIssueId)).agentId } };
    let sent!: Promise<request.Response>;
    await db.transaction(async (tx) => {
      await tx.update(issues).set(now).where(eq(issues.id, f.blockedIssueId));
      sent = request(appFor(agentActor(f.companyId, f.agentId, f.runId))).patch(`/api/issues/${f.blockedIssueId}`)
        .send({ status: "cancelled" }).then((res) => res);
      await vi.waitFor(async () => {
        const waiting = await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
          where wait_event_type = 'Lock' and datname = current_database()`);
        expect(waiting[0]!.n).toBeGreaterThan(0);
      }, { timeout: 20_000 });
    });
    const res = await sent;
    expect(res.status, JSON.stringify(res.body)).toBe(409);
    expect(res.body.error).toBe("Issue got another assignee before it could be cancelled");
    await expectUntouched(f, now);
  }, 40_000);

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

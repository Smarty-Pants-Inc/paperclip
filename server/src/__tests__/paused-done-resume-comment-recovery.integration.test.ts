import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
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
  issueComments,
  issueRecoveryActions,
  issues,
} from "@paperclipai/db";
import type { AgentLifecycleState } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a resumed done task of a paused agent", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let app: ReturnType<typeof express>;

  beforeAll(async () => {
    closeProcessRunAdmission();
    database = await startEmbeddedPostgresTestDatabase("paused-done-resume-comment-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", source: "local_implicit", userId: "board" };
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seedAgent(companyId: string, opts: {
    status: string;
    lifecycleState?: AgentLifecycleState;
    lifecycleHolds?: string[];
    reportsTo?: string | null;
    name?: string;
  }) {
    const id = randomUUID();
    await db.insert(agents).values({
      id,
      companyId,
      name: opts.name ?? "Builder",
      role: "engineer",
      status: opts.status,
      lifecycleState: opts.lifecycleState ?? (opts.status === "paused" ? "paused" : "ready"),
      lifecycleHolds: opts.lifecycleHolds ?? [],
      pauseReason: opts.lifecycleHolds?.[0] ?? null,
      pausedAt: opts.status === "paused" ? new Date() : null,
      reportsTo: opts.reportsTo ?? null,
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {},
    });
    return id;
  }

  async function seedCompany() {
    const companyId = randomUUID();
    const userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({
      id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Resume comment fixture",
      issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner",
    });
    return { companyId, userId };
  }

  async function seedDoneTask(opts: {
    companyId: string;
    userId: string;
    agentId: string;
    withRun?: boolean;
  }) {
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId: opts.companyId,
      title: "Finished task",
      status: "done",
      assigneeAgentId: opts.agentId,
      responsibleUserId: opts.userId,
      issueNumber: 1,
    });
    if (opts.withRun !== false) {
      const runId = randomUUID();
      const finishedAt = new Date(Date.now() - 120_000);
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId: opts.companyId,
        agentId: opts.agentId,
        status: "succeeded",
        runtimeMode: "native",
        invocationSource: "automation",
        issueId,
        nativeIssueId: issueId,
        responsibleUserId: opts.userId,
        contextSnapshot: { issueId, taskId: issueId },
        createdAt: new Date(finishedAt.getTime() - 60_000),
        startedAt: new Date(finishedAt.getTime() - 50_000),
        finishedAt,
        resultJson: { stopReason: "completed" },
      });
    }
    return issueId;
  }

  async function postResumeComment(issueId: string, body = "Resume this task.") {
    return request(app)
      .post(`/api/issues/${issueId}/comments`)
      .send({ body, resume: true });
  }

  it("keeps a paused agent's reopened done task todo with no card", async () => {
    const { companyId, userId } = await seedCompany();
    const agentId = await seedAgent(companyId, {
      status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"],
    });
    const issueId = await seedDoneTask({ companyId, userId, agentId });

    const response = await postResumeComment(issueId);
    expect(response.status, JSON.stringify(response.body)).toBe(201);

    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });

    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue).toMatchObject({ status: "todo", assigneeAgentId: agentId });
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    expect(actions, "no recovery hold or card exists for a intentionally paused agent's task").toEqual([]);
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(comments.map((comment) => comment.body)).toEqual(["Resume this task."]);
  }, 60_000);

  for (const spelling of ["lowercase", "uppercase"] as const) {
    it(`keeps a paused agent's resumed task todo when the pass runs between the status write and the reopen row (${spelling} resume path id)`, async () => {
      const { companyId, userId } = await seedCompany();
      const agentId = await seedAgent(companyId, {
        status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"],
      });
      const issueId = await seedDoneTask({ companyId, userId, agentId });
      const pathId = spelling === "uppercase" ? issueId.toUpperCase() : issueId;

      const gateKey = 923780 + Math.floor(Math.random() * 1000);
      await db.execute(sql.raw(`create or replace function paused_resume_pass_gate() returns trigger language plpgsql as $$ begin
        if new.entity_id = '${issueId}' and new.action = 'issue.updated' and new.details->>'reopened' = 'true' then
          perform pg_advisory_xact_lock(${gateKey});
        end if; return new; end $$`));
      await db.execute(sql.raw(`create trigger paused_resume_pass_gate before insert on activity_log for each row execute function paused_resume_pass_gate()`));
      const reserved = await db.$client.reserve();
      let gateHeld = true;
      let responsePromise: Promise<{ status: number; body: unknown }> | null = null;
      await reserved`select pg_advisory_lock(${gateKey})`;
      try {
        responsePromise = postResumeComment(pathId);
        await expect.poll(async () => {
          const waiting = await db.execute(sql`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype = 'advisory' and objid = ${gateKey} and not granted`);
          return waiting.length;
        }, { timeout: 10_000 }).toBeGreaterThan(0);

        // The status write has committed, and the reopen row is still waiting.
        const [afterStatusWrite] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect(afterStatusWrite?.status).toBe("todo");

        await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
        const [afterSweep] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect(afterSweep?.status, "the pass does not re-block a resumed paused task before its reopen row commits").toBe("todo");
        const holdsAfterSweep = await db.select().from(issueRecoveryActions).where(and(
          eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
        expect(holdsAfterSweep).toEqual([]);

        await reserved`select pg_advisory_unlock(${gateKey})`;
        gateHeld = false;
        const response = await responsePromise;
        expect(response.status, JSON.stringify(response.body)).toBe(201);
        await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
        await heartbeat.drainActiveRunExecutions();

        const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect(issue?.status).toBe("todo");
        const holds = await db.select().from(issueRecoveryActions).where(and(
          eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
        expect(holds).toEqual([]);
      } finally {
        if (gateHeld) {
          await reserved`select pg_advisory_unlock(${gateKey})`.catch(() => {});
          gateHeld = false;
        }
        if (responsePromise) await responsePromise.catch(() => {});
        reserved.release();
        await db.execute(sql.raw(`drop trigger if exists paused_resume_pass_gate on activity_log`)).catch(() => {});
        await db.execute(sql.raw(`drop function if exists paused_resume_pass_gate()`)).catch(() => {});
      }
    }, 90_000);
  }

  it("post-write comment revalidation never cancels a hold written after its snapshot", async () => {
    const { companyId, userId } = await seedCompany();
    const managerId = await seedAgent(companyId, {
      status: "terminated", lifecycleState: "terminated", name: "Terminated manager",
    });
    const agentId = await seedAgent(companyId, { status: "idle", reportsTo: managerId });
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Reopened stranded task",
      status: "done",
      assigneeAgentId: agentId,
      responsibleUserId: userId,
      issueNumber: 1,
    });

    const gateKey = 913780 + Math.floor(Math.random() * 1000);
    await db.execute(sql.raw(`create or replace function paused_resume_comment_gate() returns trigger language plpgsql as $$ begin
      if new.entity_id = '${issueId}' and new.action = 'issue.updated' and new.details->>'reopened' = 'true' then
        perform pg_advisory_xact_lock(${gateKey});
      end if; return new; end $$`));
    await db.execute(sql.raw(`create trigger paused_resume_comment_gate before insert on activity_log for each row execute function paused_resume_comment_gate()`));
    const reserved = await db.$client.reserve();
    let gateHeld = true;
    await reserved`select pg_advisory_lock(${gateKey})`;
    try {
      const responsePromise = postResumeComment(issueId).then((response) => response);
      await expect.poll(async () => {
        const waiting = await db.execute(sql`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype = 'advisory' and objid = ${gateKey} and not granted`);
        return waiting.length;
      }, { timeout: 10_000 }).toBeGreaterThan(0);

      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
      const [afterSweep] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(afterSweep?.status).toBe("blocked");
      const holdsAfterSweep = await db.select().from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
      expect(holdsAfterSweep).toHaveLength(1);
      expect(holdsAfterSweep[0]).toMatchObject({ status: "active", ownerType: "board" });

      await reserved`select pg_advisory_unlock(${gateKey})`;
      gateHeld = false;
      const response = await responsePromise;
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      await heartbeat.drainActiveRunExecutions();

      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      expect(issue?.status).toBe("blocked");
      const activeHolds = await db.select().from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.companyId, companyId),
        eq(issueRecoveryActions.sourceIssueId, issueId),
        sql`${issueRecoveryActions.status} in ('active', 'escalated')`));
      expect(activeHolds, "the block keeps the hold written after the route snapshot").toHaveLength(1);
    } finally {
      if (gateHeld) await reserved`select pg_advisory_unlock(${gateKey})`.catch(() => {});
      reserved.release();
      await db.execute(sql.raw(`drop trigger if exists paused_resume_comment_gate on activity_log`)).catch(() => {});
      await db.execute(sql.raw(`drop function if exists paused_resume_comment_gate()`)).catch(() => {});
    }
  }, 60_000);

  it("control: a non-paused agent's reopened done task behaves as today", async () => {
    const { companyId, userId } = await seedCompany();
    const agentId = await seedAgent(companyId, { status: "idle" });
    const issueId = await seedDoneTask({ companyId, userId, agentId });

    const response = await postResumeComment(issueId);
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.drainActiveRunExecutions();

    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue?.status).not.toBe("blocked");
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(actions).toEqual([]);
    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
    const wakes = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)));
    expect(runs.length + wakes.length, "the remaining work was started today").toBeGreaterThan(1);
  }, 60_000);

  it("control: a genuinely stranded task (agent unpaused, no run) still gets its hold", async () => {
    const { companyId, userId } = await seedCompany();
    const managerId = await seedAgent(companyId, {
      status: "terminated", lifecycleState: "terminated", name: "Terminated manager",
    });
    const agentId = await seedAgent(companyId, { status: "idle", reportsTo: managerId });
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Stranded task",
      status: "todo",
      assigneeAgentId: agentId,
      responsibleUserId: userId,
      issueNumber: 1,
    });

    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });

    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue?.status).toBe("blocked");
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    expect(actions).toHaveLength(1);
    expect(actions[0]).toMatchObject({ status: "active", ownerType: "board" });
  }, 60_000);

  it("control: a paused agent's reopen without resume intent leaves the pass blocking as before", async () => {
    const { companyId, userId } = await seedCompany();
    const agentId = await seedAgent(companyId, {
      status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"],
    });
    const issueId = await seedDoneTask({ companyId, userId, agentId });

    const response = await request(app)
      .post(`/api/issues/${issueId}/comments`)
      .send({ body: "Reopen without resuming.", reopen: true });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });

    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue?.status).toBe("blocked");
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    expect(actions).toHaveLength(1);
    expect(actions[0]).toMatchObject({ ownerType: "board" });
  }, 60_000);

  it("control: a person-paused agent's resume still releases the wait", async () => {
    const { companyId, userId } = await seedCompany();
    const agentId = await seedAgent(companyId, {
      status: "paused", lifecycleState: "paused", lifecycleHolds: ["manual"],
    });
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "New task for a paused agent",
      status: "todo",
      assigneeAgentId: agentId,
      responsibleUserId: userId,
      issueNumber: 1,
    });
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    const [waiting] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(waiting?.status).toBe("todo");
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);

    await db.update(agents).set({
      status: "idle", lifecycleState: "ready", lifecycleHolds: [], pauseReason: null, pausedAt: null,
    }).where(eq(agents.id, agentId));
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.drainActiveRunExecutions();

    const [resumed] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(resumed?.status).not.toBe("blocked");
    const wakes = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId)));
    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
    expect(runs.length + wakes.length, "the resumed agent's task starts once").toBeGreaterThan(0);
  }, 60_000);
});

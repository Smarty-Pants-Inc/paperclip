// test-budget:allow-standalone-db: fork-only real-Postgres case of a queued restart (doc/fork/do-not-copy.md, rule 3).
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, isNotNull, ne } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRelations, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { shareWork } from "./helpers/shared-work.fork.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { INTERACTION_DELIVERY_DENIED } from "../services/agent-interaction-delivery.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";

// Fork: a failed run's task waited for another task. That one is done, so the server queues the restart, but the agent has no
// place for it yet. A person who sets the task to Blocked now decides last: nothing starts, and what they wrote stays.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported).each([["one server", "false"], ["shared work", "true"]])("a person's Blocked on a task whose restart is queued (%s)", (_name, shared) => {
  const PERSON = "queued-restart-person";
  let db!: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let endSharing: (() => Promise<void>) | undefined;
  afterEach(async () => { await endSharing?.(); endSharing = undefined; });
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
    database = await startEmbeddedPostgresTestDatabase("queued-restart-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@queued-restart.example.invalid", createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => {
    vi.unstubAllEnvs();
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  /** The agent's only place is taken, and the restart of its failed run waits in the queue. */
  async function queuedRestart(errorCode: string) {
    const companyId = randomUUID(), workerId = randomUUID(), issueId = randomUUID(), awaitedId = randomUUID(), otherId = randomUUID(), runId = randomUUID(), otherRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Queued restart", issuePrefix: `Q${companyId.replaceAll("-", "").slice(0, 7)}`,
      requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON, defaultResponsibleUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: workerId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "codex_local",
      adapterConfig: { command: "/nonexistent/made-up-agent" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } }, permissions: {} });
    const task = { companyId, createdByUserId: PERSON, responsibleUserId: PERSON, originKind: "manual" };
    await db.insert(issues).values([
      { ...task, id: awaitedId, title: "The task it waits for", status: "in_progress" },
      { ...task, id: otherId, title: "Another task of the agent", status: "in_progress", assigneeAgentId: workerId },
      { ...task, id: issueId, title: "Write the summary", status: "blocked", assigneeAgentId: workerId, blockedTransitionAt: new Date(Date.now() - 120_000), statusVersion: 5 }]);
    await db.insert(issueRelations).values({ companyId, issueId: awaitedId, relatedIssueId: issueId, type: "blocks" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "assignment", triggerDetail: "system", status: "running",
      runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex", startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db), app = express();
    await heartbeat.cancelRun(runId, "The controller stopped", { errorCode, suppressImmediateRecovery: true });
    await db.insert(heartbeatRuns).values({ id: otherRunId, companyId, agentId: workerId, status: "running", startedAt: new Date(), issueId: otherId,
      contextSnapshot: { issueId: otherId, taskId: otherId } });
    await settleUnrecoverableExecutions(db, new Date());
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const page = {
      change: (id: string, body: object) => request(app).patch(`/api/issues/${id}`).send(body).expect(200),
      write: async (body: string) => (await request(app).post(`/api/issues/${issueId}/comments`).send({ body }).expect(201)).body.id as string,
    };
    const later = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId), ne(heartbeatRuns.id, otherRunId)))
      .orderBy(heartbeatRuns.createdAt);
    await page.change(awaitedId, { status: "done" });
    await expect.poll(async () => {
      await settleUnrecoverableExecutions(db, new Date());
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      return (await later()).map(run => run.status);
    }, { timeout: 20_000, interval: 100 }).toEqual(["queued"]);
    const freePlace = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, otherRunId));
      await db.update(issues).set({ status: "done", completedAt: new Date(), checkoutRunId: null, executionRunId: null }).where(eq(issues.id, otherId));
      // With shared work the server's own workers take the queue.
      if (shared === "true") endSharing = await shareWork(db, database.connectionString, heartbeat);
      for (let pass = 0; pass < 3; pass++) {
        await heartbeat.resumeQueuedRuns();
        await expect.poll(async () => (await later()).some(run => run.status === "queued"), { timeout: 30_000, interval: 50 }).toBe(false);
        await heartbeat.drainActiveRunExecutions();
        await settleUnrecoverableExecutions(db, new Date(Date.now() + pass * 65 * 60_000));
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        await heartbeat.reconcileResolvedDependencyWakes();
      }
    };
    const read = async () => (await db.select({ status: issues.status, unblockDescriptor: issues.unblockDescriptor }).from(issues).where(eq(issues.id, issueId)))[0]!;
    const started = () => db.select({ id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId),
      ne(heartbeatRuns.id, otherRunId), isNotNull(heartbeatRuns.startedAt)));
    return { companyId, issueId, runId, page, later, freePlace, read, started };
  }
  const blocked = { status: "blocked", unblockDescriptor: { owner: { userId: PERSON }, action: "Wait for the bank." } };

  const failures = [["was cut off", "native_session_interrupted"], ["crashed", "native_provider_process_crashed"], ["was refused its delivery", INTERACTION_DELIVERY_DENIED]] as const;
  it.each(failures)("does not ask for a second start by the Blocked itself, nor by a sweep: the failed run %s", async (_, code) => {
    const f = await queuedRestart(code);
    const asked = async () => (await f.later()).map(run => [run.status, run.contextSnapshot?.wakeReason]);
    const restart = await asked();
    await f.page.change(f.issueId, blocked);
    // The page has its answer before the wakes of this change are asked for. The sweep asks for the same wake once more.
    for (let look = 0; look < 5; look++) {
      await heartbeatService(db).reconcileResolvedDependencyWakes();
      expect(await asked()).toEqual(restart);
    }
    expect(await f.read()).toEqual(blocked);
  }, 90_000);

  it.each(failures)("starts when nobody decides anything: the failed run %s", async (_, code) => {
    const f = await queuedRestart(code);
    await f.freePlace();
    expect((await f.started()).length).toBeGreaterThan(0);
  }, 90_000);

  it.each(failures)("starts with a message that a person writes after the Blocked: the failed run %s", async (_, code) => {
    const f = await queuedRestart(code);
    await f.page.change(f.issueId, blocked);
    const commentId = await f.page.write("The bank has answered, please go on.");
    await expect.poll(async () => (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .some(wake => JSON.stringify(wake.payload).includes(commentId)), { timeout: 20_000 }).toBe(true);
    await f.freePlace();
    const started = await f.started();
    expect(started.some(run => JSON.stringify(run.context).includes(commentId))).toBe(true);
  }, 90_000);
});

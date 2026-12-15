import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresWakeQueueAdapter, type WakeQueuePostgresAdapterDeps } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";

// A person's message to an agent waits behind that agent's live run (a saved
// receipt). While it waits, the agent's on-demand wakes are turned off (wakeOnDemand false). When the live run ends,
// the release drain must not start a run for that agent: ordinary admission would refuse the same request. The
// message stays saved and runs once the agent's wakes are on again.
// Real PostgreSQL, the production wake admission, release drain and saved-receipt passes. Run admission is closed so
// queued runs stay visible instead of being dispatched to a provider.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a saved message for an agent whose on-demand wakes are turned off", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("wake-on-demand-off-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  // Host lookups the drain needs only after it decides to promote (the task's responsible person).
  const hostDeps = (userId: string): WakeQueuePostgresAdapterDeps => ({
    resolveResponsibleUserId: async () => userId,
    getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
    resolveSessionBeforeForWakeup: async () => null,
  });
  /** The finished run's release, through the production wake-queue adapter and drain. */
  const release = (f: { companyId: string; liveRunId: string; userId: string }) => createReleaseIssueExecution({
    issueLock: createPostgresWakeQueueAdapter(db, hostDeps(f.userId)),
    recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
  })({ companyId: f.companyId, runId: f.liveRunId, now: new Date(), suppressImmediateRecovery: true });

  const setWakeOnDemand = (agentId: string, on: boolean) => db.update(agents)
    .set({ runtimeConfig: { heartbeat: { wakeOnDemand: on, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), liveRunId = randomUUID();
    const userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Wakes off", issuePrefix: `W${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "running",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the report", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId });
    const startedAt = new Date(Date.now() - 60_000);
    await db.insert(heartbeatRuns).values({ id: liveRunId, companyId, agentId, status: "running", runtimeMode: "legacy",
      invocationSource: "assignment", issueId, contextSnapshot: { issueId }, responsibleUserId: userId, createdAt: startedAt, startedAt });
    await db.update(issues).set({ executionRunId: liveRunId, executionLockedAt: startedAt, checkoutRunId: liveRunId })
      .where(eq(issues.id, issueId));
    return { companyId, agentId, issueId, liveRunId, userId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  const agentRuns = (f: Fixture) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    eq(heartbeatRuns.agentId, f.agentId), sql`${heartbeatRuns.id} <> ${f.liveRunId}`));
  const agentWakes = (f: Fixture) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
    eq(agentWakeupRequests.agentId, f.agentId)));

  it("the release drain keeps the message saved while the agent's wakes are off, and it runs once they are on again", async () => {
    const f = await seed();
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Add the totals table.", createdAt: new Date() });
    await heartbeat.wakeup(f.agentId, {
      source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] },
    });
    expect((await agentWakes(f)).map(wake => wake.status), "the message waits behind the live run").toEqual(["deferred_issue_execution"]);

    // The person turns the agent's on-demand wakes off; then the live run ends and releases the task.
    await setWakeOnDemand(f.agentId, false);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.liveRunId));
    const released = await release(f);
    for (let i = 0; i < 2; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });

    const whileOff = { runs: (await agentRuns(f)).map(run => run.status),
      wakes: (await agentWakes(f)).map(wake => ({ status: wake.status, reason: wake.reason })) };
    console.info("wakes off after release", JSON.stringify({ outcome: released.outcome.kind, ...whileOff }));
    expect(whileOff.runs, "no run for an agent whose on-demand wakes are off").toEqual([]);
    expect(whileOff.wakes.map(wake => wake.status), "the message stays saved").toEqual(["deferred_issue_execution"]);

    // Wakes on again: the saved message runs once.
    await setWakeOnDemand(f.agentId, true);
    for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const runs = await agentRuns(f);
    expect(runs, "the message runs once after the wakes are on again").toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds ?? [runs[0]!.contextSnapshot?.wakeCommentId]).toContain(messageId);
  }, 60_000);
});

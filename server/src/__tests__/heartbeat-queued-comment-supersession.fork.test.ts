import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentRuntimeState,
  agentWakeupRequests,
  agents,
  applyPendingMigrations,
  authUsers,
  companies,
  companyMemberships,
  completionContracts,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { eq, inArray } from "drizzle-orm";
import { withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_INGRESS_QUEUE_DB_TEST_DATABASE_URL");
const support = externalDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();

// A queued comment's Send whose run was parked and requeued because the environment settings changed during
// setup keeps its claimed wake. The claim retry must read that wake's comments, so live comments restart the
// same run; only comments that were really deleted discard it.
describe.skipIf(!support.supported)("claimQueuedRun after a configuration supersession requeue (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let cleanupDb: (() => Promise<void>) | undefined;
  const createdCompanyIds: string[] = [];
  const createdUserIds: string[] = [];

  beforeAll(async () => {
    if (externalDatabaseUrl) {
      await applyPendingMigrations(externalDatabaseUrl);
      db = createDb(externalDatabaseUrl);
    } else {
      const started = await startEmbeddedPostgresTestDatabase("paperclip-queued-supersession-");
      cleanupDb = started.cleanup;
      db = createDb(started.connectionString);
    }
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    if (createdCompanyIds.length > 0 && db) {
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(inArray(issues.companyId, createdCompanyIds));
      await db.delete(heartbeatRunEvents).where(inArray(heartbeatRunEvents.companyId, createdCompanyIds));
      await db.delete(activityLog).where(inArray(activityLog.companyId, createdCompanyIds));
      await db.delete(issueComments).where(inArray(issueComments.companyId, createdCompanyIds));
      await db.delete(heartbeatRuns).where(inArray(heartbeatRuns.companyId, createdCompanyIds));
      await db.delete(agentWakeupRequests).where(inArray(agentWakeupRequests.companyId, createdCompanyIds));
      await db.delete(agentRuntimeState).where(inArray(agentRuntimeState.companyId, createdCompanyIds));
      await db.delete(completionContracts).where(inArray(completionContracts.companyId, createdCompanyIds));
      await db.delete(issues).where(inArray(issues.companyId, createdCompanyIds));
      await db.delete(agents).where(inArray(agents.companyId, createdCompanyIds));
      await db.delete(companyMemberships).where(inArray(companyMemberships.companyId, createdCompanyIds));
      await db.delete(companies).where(inArray(companies.id, createdCompanyIds));
    }
    if (createdUserIds.length > 0 && db) {
      await db.delete(authUsers).where(inArray(authUsers.id, createdUserIds));
    }
    if (cleanupDb) await cleanupDb();
  });

  async function seedCommentWakeFixture(opts: {
    deletedComment?: boolean;
    runnerProfileJson?: Record<string, unknown> | null;
    extraContextOnlyCommentId?: string;
  } = {}) {
    // The state requeueConfigurationSupersession leaves: the claimed wake, and the queued run marked ready.
    const companyId = randomUUID();
    createdCompanyIds.push(companyId);
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const wakeupRequestId = randomUUID();
    const commentId = randomUUID();
    const userId = `user-${randomUUID()}`;
    createdUserIds.push(userId);

    await db.insert(authUsers).values({
      id: userId,
      name: "T2 Queue User",
      email: `${userId}@example.com`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: "T2 Queue Co",
      issuePrefix: `T2Q${companyId.slice(0, 4).toUpperCase()}`,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "owner",
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "T2 Queue Agent",
      role: "engineer",
      status: "idle",
      lifecycleState: "ready",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "T2 follow-up task",
      status: "todo",
      assigneeAgentId: agentId,
      visibility: "private",
      createdByUserId: userId,
      responsibleUserId: userId,
    });
    await db.insert(issueComments).values({
      id: commentId,
      companyId,
      issueId,
      authorUserId: userId,
      authorType: "user",
      origin: "comment",
      clientRequestId: `req-${commentId}`,
      body: "follow up turn 2",
      deletedAt: opts.deletedComment ? new Date() : null,
    });
    await db.insert(agentWakeupRequests).values({
      id: wakeupRequestId,
      companyId,
      agentId,
      source: "on_demand",
      triggerDetail: "manual",
      reason: "issue_commented",
      status: "claimed",
      claimedAt: new Date(),
      requestedByActorType: "user",
      requestedByActorId: userId,
      payload: withQueuedCommentIdsInWakePayload({ issueId, commentId }, [commentId]),
    });
    const contextCommentIds = opts.extraContextOnlyCommentId
      ? [commentId, opts.extraContextOnlyCommentId]
      : [commentId];
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      issueId,
      wakeupRequestId,
      status: "queued",
      invocationSource: "on_demand",
      triggerDetail: "manual",
      responsibleUserId: userId,
      runtimeMode: "native",
      runnerProfileJson: opts.runnerProfileJson ?? null,
      resultJson: { configurationSupersession: { state: "ready" } },
      contextSnapshot: {
        issueId,
        wakeCommentId: commentId,
        wakeCommentIds: contextCommentIds,
        wakeReason: "issue_commented",
      },
    });
    await db
      .update(agentWakeupRequests)
      .set({ runId })
      .where(eq(agentWakeupRequests.id, wakeupRequestId));
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return { companyId, agentId, issueId, runId, wakeupRequestId, commentId, userId, run: run! };
  }

  it("restarts the requeued run with its live queued comment and discards only a deleted one", async () => {
    const live = await seedCommentWakeFixture();
    const deleted = await seedCommentWakeFixture({ deletedComment: true });
    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id) =>
      db.select().from(agents).where(eq(agents.id, id)).then((rows) => rows[0] ?? null));
    const queue = createHeartbeatQueue(db, deps);

    const restarted = await queue.claimQueuedRun(live.run);
    const [liveRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, live.runId));
    expect(liveRun?.errorCode).not.toBe("queued_comment_discarded");
    expect(liveRun?.status).not.toBe("cancelled");
    expect(restarted?.id).toBe(live.runId);
    expect(restarted?.status).toBe("running");
    const [liveWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, live.wakeupRequestId));
    expect(liveWake?.status).not.toBe("cancelled");

    // Control: a comment that was really discarded still cancels its Send.
    expect(await queue.claimQueuedRun(deleted.run)).toBeNull();
    const [deletedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, deleted.runId));
    expect(deletedRun?.status).toBe("cancelled");
    expect(deletedRun?.errorCode).toBe("queued_comment_discarded");
  });
});

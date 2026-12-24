// Fork: a run that waits for something shared (a workspace, an AI account, another Runner) can stay planned past its time. The task then
// reads as working, and nobody is offered a Retry that couldn't help. The reasons were collected while the server's files loaded, and
// opened through this module first some were not there yet: such a task read as failed. Keep this import the first.
import * as dispatch from "../modules/run-dispatch/index.js";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a task whose run waits for something shared", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("held-task-wait-reasons-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  it("reads as working on its page, also long after the planned time, for every reason", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), hour = 60 * 60_000;
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Waiting", issuePrefix: "WAIT", defaultDecisionOwnerUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    const app = express().use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false, memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    }).use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1])).use(errorHandler);
    /** What the task's page is given while its run has been planned for an hour ago. */
    const shown = async (scheduledRetryReason: string) => {
      const [task] = await db.insert(issues).values({ companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId }).returning();
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task!.id, status: "scheduled_retry", scheduledRetryReason, scheduledRetryAttempt: 1,
        scheduledRetryAt: new Date(Date.now() - hour), createdAt: new Date(Date.now() - 2 * hour), contextSnapshot: { issueId: task!.id, taskId: task!.id } });
      const response = await request(app).get(`/api/issues/${task!.id}`);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      const { state, canRetry } = response.body.interruption ?? {};
      return [scheduledRetryReason, state, canRetry];
    };
    const reasons = [dispatch.WORKSPACE_BUSY_RETRY_REASON, dispatch.AI_CONNECTION_BUSY_RETRY_REASON, dispatch.AI_CONNECTION_POOL_WAIT_RETRY_REASON,
      dispatch.PROVIDER_LIMIT_WAIT_RETRY_REASON, dispatch.RUNNER_REVISION_WAIT_RETRY_REASON, dispatch.STORAGE_UNAVAILABLE_WAIT_RETRY_REASON,
      dispatch.AGENT_DIRECTORY_BUSY_RETRY_REASON, dispatch.RUNTIME_UPDATE_WAIT_RETRY_REASON];
    const seen = [];
    for (const reason of reasons) seen.push(await shown(reason));
    expect(seen).toEqual(reasons.map(reason => [reason, "working", false]));
    // A failure's own retry that is this late is no such wait.
    expect((await shown("transient_failure"))[1]).not.toBe("working");
  }, 120_000);
});

import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issues, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { heartbeatService } from "../services/heartbeat.js";

// Each case writes just the requested turn and its wait. The real scheduler
// and promotion gate own the deadlines. No executor or clock is replaced.
describe("task resource checks", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const companyId = randomUUID(), user = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("task-resource-");
    db = createDb(pg.connectionString);
    await db.insert(authUsers).values({ id: user, name: user, email: user + "@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Waiting", issuePrefix: "WT", defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalId: user, principalType: "user", membershipRole: "operator", status: "active" });
    await db.insert(agents).values({ companyId, id: agentId, name: "Writer", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" } });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  it.each([
    ["ai_connection_busy", 104_000], ["ai_connection_pool_wait", 122_000], ["storage_unavailable_wait", 60_000],
    ["runner_revision_wait", 60_000], ["runtime_update_wait", 120_000], ["agent_directory_busy", 10_000],
  ] as const)("checks %s in a minute for direct input only", async (reason, delay) => {
    for (const person of [true, false]) {
      const t = await waiting(reason, delay, person);
      const retry = await t.read();
      expect(retry.scheduledRetryAt!.getTime() - t.now.getTime()).toBe(person ? Math.min(60_000, delay) : delay);
    }
  });


  async function waiting(reason: string, delayMs: number, person = true, context: Record<string, unknown> = {}) {
    const issueId = randomUUID(), id = randomUUID(), wake = randomUUID(), commentId = randomUUID(), now = new Date();
    await db.insert(issues).values({ id: issueId, companyId, title: "Waiting", status: "in_progress", responsibleUserId: user, assigneeAgentId: agentId });
    await db.insert(issueComments).values({ id: commentId, issueId, companyId, authorUserId: user,
      ...(person ? {} : { authorAgentId: agentId, authorType: "agent" as const }), body: "Check" });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, id: wake, requestedByActorType: "user", requestedByActorId: user,
      reason: "issue_commented", payload: { issueId, commentId, mutation: "comment" }, source: "automation", status: "cancelled", finishedAt: now });
    const kind = reason === "workspace_busy" ? "workspace_wait" : reason === "agent_directory_busy" ? "agent_directory_wait"
      : reason.startsWith("ai_connection") ? "ai_connection_wait" : "bootstrap";
    const errorCode = reason === "ai_connection_pool_wait" ? "ai_connection_pool_exhausted" : reason === "runtime_update_wait"
      ? "workspace_runtime_updating" : reason === "runner_revision_wait" ? "runner_revision_mismatch"
      : reason === "storage_unavailable_wait" ? "storage_unavailable" : reason;
    await db.insert(heartbeatRuns).values({ companyId, agentId, id, issueId, scopeKind: "issue", invocationSource: "automation", wakeupRequestId: wake,
      responsibleUserId: user, status: kind === "bootstrap" ? "failed" : "cancelled", startedAt: now, finishedAt: now, errorCode,
      resultJson: { executionRecovery: { kind, providerWorkStarted: false }, ...(kind === "bootstrap" ? {} : {
        cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
          reason: "Waiting for the resource", recordedAt: now.toISOString() } }) },
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: commentId, ...context } });
    await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, issueId));
    const result = await heartbeatService(db).scheduleBoundedRetry(id, { now, retryReason: reason, wakeReason: reason + "_retry",
      delayMs, maxAttempts: 3, preserveWakeContext: true });
    expect(result.outcome, JSON.stringify(result)).toBe("scheduled");
    const read = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, id)))[0]!;
    return { read, now };
  }

  it("keeps the ordinary backoff for a comment presented on a user's behalf", async () => {
    const t = await waiting("workspace_busy", 97_000, false);
    expect((await t.read()).scheduledRetryAt!.getTime() - t.now.getTime()).toBe(97_000);
  });

  it("checks a still occupied folder every minute without starting a second run", async () => {
    const holderRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ companyId, agentId, id: holderRunId, status: "running", invocationSource: "automation", startedAt: new Date() });
    const t = await waiting("workspace_busy", 97_000, true, { workspaceBusyWait: {
      key: "project:" + randomUUID(), holderRunId, waitingSince: new Date().toISOString(),
      issueExecutionWorkspaceId: null, issueProjectWorkspaceId: null,
    } });
    const retry = await t.read();
    const due = retry.scheduledRetryAt!;
    expect.soft(due.getTime() - t.now.getTime()).toBe(60_000);
    await createRunDispatch(db).promoteScheduledRetry({ companyId, runId: retry.id, now: due });
    const later = await t.read();
    expect(later).toMatchObject({ id: retry.id, status: "scheduled_retry" });
    expect(later.scheduledRetryAt!.getTime() - due.getTime()).toBe(60_000);
  });
});

import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, asc } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issues, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { WORKSPACE_RUNTIME_UPDATING_RETRY } from "../services/workspace-provider-failure.js";
import { agentDirectoryBusyRetryDelayMs, AGENT_DIRECTORY_BUSY_MAX_DEFERRALS } from "../services/heartbeat/agent-directory-busy.js";

describe("duration and early release of resource waits", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db, token: string, app: express.Express;
  const companyId = randomUUID(), user = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("reader-waits-"); db = createDb(pg.connectionString);
    await db.insert(authUsers).values({ id: user, name: user, email: user + "@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Waiting", issuePrefix: "WQ", defaultResponsibleUserId: user });
    await db.insert(companyMemberships).values({ companyId, principalId: user, principalType: "user", membershipRole: "operator", status: "active" });
    await db.insert(agents).values({ companyId, id: agentId, name: "Writer", status: "idle", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
    app = express(); app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1])); app.use(errorHandler);
    token = (await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: user, name: "W" })).token;
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await heartbeatService(db).drainActiveRunExecutions(); await db?.$client.end(); await pg?.cleanup(); });

  async function waiting(person: boolean, errorCode: string, kind: string, now: Date) {
    const issueId = randomUUID(), id = randomUUID(), wake = randomUUID(), commentId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Waiting", status: "in_progress", responsibleUserId: user, assigneeAgentId: agentId });
    await db.insert(issueComments).values({ id: commentId, issueId, companyId, authorUserId: person ? user : null, ...(person ? {} : { authorAgentId: agentId, authorType: "agent" as const }), body: "Check" });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, id: wake, requestedByActorType: person ? "user" : "agent", requestedByActorId: person ? user : agentId,
      reason: "issue_commented", payload: { issueId, commentId, mutation: "comment" }, source: "automation", status: "cancelled", finishedAt: now });
    await db.insert(heartbeatRuns).values({ companyId, agentId, id, issueId, scopeKind: "issue", invocationSource: "automation", wakeupRequestId: wake, responsibleUserId: user,
      status: kind === "bootstrap" ? "failed" : "cancelled", startedAt: now, finishedAt: now, errorCode, resultJson: result(kind, now), contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: commentId } });
    await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, issueId));
    return { id, issueId };
  }
  const result = (kind: string, now: Date) => ({ executionRecovery: { kind, providerWorkStarted: false }, ...(kind === "bootstrap" ? {} : {
    cancellation: { source: "control_plane", expected: true, initiator: { type: "system" }, reason: "Waiting", recordedAt: now.toISOString() } }) });

  /** The resource stays away. Every planned try comes, meets it again and plans the next one, until HQ gives up. */
  async function untilGivenUp(person: boolean, errorCode: string, kind: string, opts: () => Record<string, unknown>) {
    const start = new Date(); let now = start, tries = 0;
    let { id, issueId }: { id: string; issueId: string } = await waiting(person, errorCode, kind, now);
    const gaps: number[] = [];
    for (;;) {
      const planned = await heartbeatService(db).scheduleBoundedRetry(id, { ...opts(), now } as never);
      if (planned.outcome !== "scheduled") return { gaveUp: planned.outcome, tries, minutes: Math.round((now.getTime() - start.getTime()) / 6_000) / 10, first: gaps[0]! / 1000 };
      const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, id));
      gaps.push(next!.scheduledRetryAt!.getTime() - now.getTime());
      now = next!.scheduledRetryAt!; tries++; id = next!.id;
      await db.update(heartbeatRuns).set({ status: kind === "bootstrap" ? "failed" : "cancelled", startedAt: now, finishedAt: now, errorCode, resultJson: result(kind, now) }).where(eq(heartbeatRuns.id, id));
      await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, issueId));
      if (tries > 60) return { gaveUp: "never", tries, minutes: 0, first: 0 };
    }
  }
  it("a person's message is tried at least as long as an agent's while the computer updates", async () => {
    const opts = () => ({ ...WORKSPACE_RUNTIME_UPDATING_RETRY });
    const agent = await untilGivenUp(false, "workspace_runtime_updating", "bootstrap", opts), person = await untilGivenUp(true, "workspace_runtime_updating", "bootstrap", opts);
    console.info("computer update: agent", JSON.stringify(agent), "person", JSON.stringify(person));
    expect(person.minutes).toBeGreaterThanOrEqual(agent.minutes);
  }, 120_000);
  it("a person's message doesn't wait longer than an agent's for the agent's files", async () => {
    const opts = () => ({ retryReason: "agent_directory_busy", wakeReason: "agent_directory_busy_retry", maxAttempts: AGENT_DIRECTORY_BUSY_MAX_DEFERRALS, delayMs: agentDirectoryBusyRetryDelayMs(), preserveWakeContext: true });
    const agent = await untilGivenUp(false, "agent_directory_busy", "agent_directory_wait", opts), person = await untilGivenUp(true, "agent_directory_busy", "agent_directory_wait", opts);
    console.info("agent's files: agent", JSON.stringify(agent), "person", JSON.stringify(person));
    expect(person.first).toBeLessThanOrEqual(15);
  }, 120_000);

  it.each([["todo", "ai_connection_pool_wait"], ["in_review", "ai_connection_pool_wait"], ["in_progress", "ai_connection_pool_wait"], ["todo", "ai_connection_busy"], ["todo", "workspace_busy"]])(
    "a message on a task in %s that waits for %s is tried within a minute", async (status, reason) => {
      const [task] = await db.insert(issues).values({ companyId, title: "Pool", status, assigneeAgentId: agentId, responsibleUserId: user }).returning();
      const later = new Date(Date.now() + 3 * 3_600_000);
      const [retry] = await db.insert(heartbeatRuns).values({ companyId, agentId, responsibleUserId: user, invocationSource: "automation", issueId: task!.id, scopeKind: "issue", status: "scheduled_retry",
        contextSnapshot: { issueId: task!.id, scheduledRetryAt: later.toISOString() }, scheduledRetryReason: reason, scheduledRetryAttempt: 1, scheduledRetryAt: later }).returning();
      await db.update(issues).set({ executionRunId: retry!.id }).where(eq(issues.id, task!.id));
      await request(app).post(`/api/issues/${task!.id}/comments`).set("Authorization", "Bearer " + token).send({ body: "Please go on" }).expect(201);
      await expect.poll(async () => {
        const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retry!.id));
        return saved?.status === "scheduled_retry" ? saved.scheduledRetryAt!.getTime() : 0;
      },
        { timeout: 5_000 }).toBeLessThan(later.getTime());
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, task!.id)).orderBy(asc(heartbeatRuns.createdAt));
      const waits = runs.filter(r => r.status === "scheduled_retry").map(r => Math.round((r.scheduledRetryAt!.getTime() - Date.now()) / 60_000));
      console.info(status, reason, JSON.stringify(runs.map(r => r.status)), "still waits, minutes", JSON.stringify(waits));
      expect(waits.filter(m => m > 1)).toEqual([]);
    }, 30_000);
});

import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { documentService } from "../services/documents.js";
import { documentAnnotationService } from "../services/document-annotations.js";
import { PROVIDER_LIMIT_WAIT_RETRY_REASON } from "../modules/run-dispatch/index.js";

// `quotaQuestionHolderRunId` ties a person's annotation question to the quota retry that held the task when the
// question was saved. Only the server sets it, under the task lock. A wake sent by a board user or an agent through
// either wake route must not carry it into the saved wake; the annotation route's own value must still be saved.
// Real PostgreSQL and the real routes. Run admission is closed, so an admitted run stays queued.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("the server owns a wake's quota question holder", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("quota-question-holder-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  /** A Gemini task whose execution run is a parked quota retry holding a person's input. */
  async function seed(optedIn = true) {
    const companyId = randomUUID(), agentId = randomUUID(), fallbackId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(companies).values({ id: companyId, name: "Holder", issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId });
    await db.insert(authUsers).values({ id: userId, name: userId, email: `${userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "admin" });
    await db.insert(agents).values({ id: fallbackId, companyId, name: "Fallback", status: "idle" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Gemini", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-4-neon-high" },
      runtimeConfig: optedIn ? { quotaFallbackAgentId: fallbackId } : {} });
    const [task] = await db.insert(issues).values({ companyId, title: "Held", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId }).returning();
    const [holder] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task!.id, status: "scheduled_retry",
      invocationSource: "automation", triggerDetail: "system", responsibleUserId: userId,
      scheduledRetryReason: PROVIDER_LIMIT_WAIT_RETRY_REASON, scheduledRetryAttempt: 1, resultJson: { quotaInputHeld: true },
      contextSnapshot: { issueId: task!.id, taskId: task!.id } }).returning();
    await db.update(issues).set({ executionRunId: holder!.id, executionLockedAt: new Date() }).where(eq(issues.id, task!.id));
    const app = (actor: Express.Request["actor"]) => {
      const result = express();
      result.use(express.json());
      result.use((req, _res, next) => { req.actor = actor; next(); });
      result.use("/api", agentRoutes(db));
      result.use("/api", issueRoutes(db, {} as never));
      result.use(errorHandler);
      return result;
    };
    const board = app({ type: "board", userId, companyIds: [companyId], memberships: [{ companyId, membershipRole: "admin", status: "active" }],
      isInstanceAdmin: false, source: "session" } as Express.Request["actor"]);
    const self = app({ type: "agent", agentId, companyId, source: "agent_key" } as Express.Request["actor"]);
    return { companyId, agentId, userId, task: task!, holder: holder!, board, self };
  }

  const wakesFor = (companyId: string, issueId: string) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));

  it("drops a holder sent by a board user or an agent through either wake route", async () => {
    const f = await seed();
    const payload = { issueId: f.task.id, taskId: f.task.id, mutation: "annotation_reaction", quotaQuestionHolderRunId: f.holder.id };
    for (const [app, path] of [[f.board, "wakeup"], [f.board, "heartbeat/invoke"], [f.self, "wakeup"], [f.self, "heartbeat/invoke"]] as const) {
      const res = await request(app).post(`/api/agents/${f.agentId}/${path}`).send({ reason: "client wake", payload });
      expect([200, 202], `${path}: ${JSON.stringify(res.body)}`).toContain(res.status);
    }
    const wakes = await wakesFor(f.companyId, f.task.id);
    // The board user's wake is saved behind the holder; the agent's wakes join it. Each keeps its own row.
    expect(wakes.map(wake => wake.requestedByActorType).sort()).toEqual(["agent", "agent", "user"]);
    expect(wakes.find(wake => wake.requestedByActorType === "user")!.status).toBe("deferred_issue_execution");
    expect(wakes.map(wake => wake.payload?.quotaQuestionHolderRunId ?? null)).toEqual(wakes.map(() => null));
  });

  it("control: an agent without the setting saves the same wake through both routes, apart from a client-sent holder", async () => {
    const f = await seed(false);
    const sent = { issueId: f.task.id, taskId: f.task.id, mutation: "annotation_reaction", note: "kept" };
    const routes = [[f.board, "wakeup"], [f.board, "heartbeat/invoke"], [f.self, "wakeup"], [f.self, "heartbeat/invoke"]] as const;
    for (const holder of [false, true]) {
      for (const [app, path] of routes) {
        const payload = holder ? { ...sent, quotaQuestionHolderRunId: f.holder.id } : sent;
        const res = await request(app).post(`/api/agents/${f.agentId}/${path}`).send({ reason: `client wake ${holder}`, payload });
        expect([200, 202], `${path}: ${JSON.stringify(res.body)}`).toContain(res.status);
      }
    }
    const wakes = await wakesFor(f.companyId, f.task.id);
    // Every caller key except the holder is saved as sent, with and without a holder in the request.
    const callerKeys = (payload: Record<string, unknown> | null) =>
      Object.fromEntries(Object.keys(sent).map(key => [key, payload?.[key]]));
    for (const wake of wakes) expect(callerKeys(wake.payload)).toEqual(sent);
    expect(wakes.map(wake => wake.payload?.quotaQuestionHolderRunId ?? null)).toEqual(wakes.map(() => null));
  });

  it("still saves the annotation route's own holder with a person's question", async () => {
    const f = await seed();
    const { document } = await documentService(db).upsertIssueDocument({ issueId: f.task.id, key: "plan", title: "Plan",
      format: "markdown", body: "Alpha selected text omega" });
    const thread = await documentAnnotationService(db).createThread(f.task.id, "plan", {
      baseRevisionId: document.latestRevisionId, baseRevisionNumber: document.latestRevisionNumber,
      selector: { quote: { exact: "selected text", prefix: "Alpha ", suffix: " omega" },
        position: { normalizedStart: 6, normalizedEnd: 19, markdownStart: 6, markdownEnd: 19 } },
      body: "Review selected text",
    } as never, { actorType: "agent", agentId: f.agentId, actorId: f.agentId } as never);
    const res = await request(f.board).put(
      `/api/issues/${f.task.id}/documents/plan/annotations/${thread.id}/comments/${thread.comments[0]!.id}/reactions/question`);
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    const questions = (await wakesFor(f.companyId, f.task.id)).filter(wake => wake.payload?.annotationReaction === "question");
    expect(questions).toHaveLength(1);
    expect(questions[0]!.payload?.quotaQuestionHolderRunId).toBe(f.holder.id);
  });
});

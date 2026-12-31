import { randomUUID as id } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  agents, agentWakeupRequests as wakes, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns as runs,
  issues, issueThreadInteractions, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

// An API process and a separate controller (cross-process work on both). An answer given while a later run of the task is live was never steered into that run: the run finished
// "DONE NONE" and a new run acted on the answer after it. The first wrong line was the answer exclusion in
// automatic-comment-steering.ts (`split ||`), and the same exclusion sits in the head selection, the answer
// disposition and the saved-answer delivery. The person's answer goes through the real route, which saves it behind the
// live run; the controller's steering then reads the head. The Runner send is not reached: it needs a real Runner.
let database: EmbeddedPostgresTestDatabase;
let db: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("answer-steering-split-");
  db = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});
afterEach(() => vi.unstubAllEnvs());

/** A task whose live native run (turn accepted, opening submitted before the answer) owns it, and a card the person
 * answered while that run was live: its saved answer waits as the card's deferred wake. */
async function answeredWhileLive(word: string) {
  const companyId = id(), issueId = id(), agentId = id(), userId = id(), runId = id(), turnId = id();
  const runnerInstanceId = id(), nativeSessionId = id();
  const asked = new Date(Date.now() - 120_000), started = new Date(Date.now() - 60_000);
  await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: asked, updatedAt: asked });
  await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "running", adapterType: "process" });
  await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
  const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: asked, finishedAt: asked }).returning();
  const [live] = await db.insert(runs).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running", runtimeMode: "native",
    runnerInstanceId, nativeSessionId, responsibleUserId: userId, createdAt: started, startedAt: started,
    contextSnapshot: { issueId } }).returning();
  const [task] = await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId)).returning();
  const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId, kind: "ask_user_questions",
    status: "pending", sourceRunId: asking.id, createdAt: asked,
    payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [{ id: "a", label: word }, { id: "b", label: "Other" }] }] } }).returning();
  let seq = 0;
  const append = async (eventType: string, prpEvent: Record<string, unknown>) => {
    await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
      nativeSource: { sourceInstanceId: runnerInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
  };
  await append("turn.submitted", { sourceKind: "runner", runId, normalizedSessionId: nativeSessionId, turnId,
    payload: { text: '{"schema":"paperclip.native-model-envelope.v3","task":"opening"}' } });
  await append("turn.accepted", { turnId, payload: {} });
  // The opening and the turn began before the person answered.
  await db.update(heartbeatRunEvents).set({ createdAt: started }).where(eq(heartbeatRunEvents.runId, runId));
  // The person answers the card through the real route while the run is live.
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", userId, source: "local_implicit", isInstanceAdmin: true };
    next();
  });
  app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), `answer-steering-${companyId}`)))));
  app.use(errorHandler);
  const response = await request(app).post(`/api/issues/${issueId}/interactions/${card.id}/respond`)
    .send({ answers: [{ questionId: "q", optionIds: ["a"] }] });
  expect(response.status, JSON.stringify(response.body)).toBe(200);
  const [wake] = await db.select().from(wakes).where(and(eq(wakes.companyId, companyId), eq(wakes.idempotencyKey, `question-response:${card.id}`)));
  return { companyId, issueId, agentId, userId, run: live, task, card, wake: wake! };
}

describe("an answer given through the route while a later run of the task is live", () => {
  it("is the head the live run steers, with the API and controller split", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await answeredWhileLive("PEAR");
    expect(f.wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await findAutomaticSteeringHead(db, f.task, f.run, true)).toEqual({
      queueId: f.wake.id, commentId: f.card.id, answeredByUserId: f.userId });
  });
});

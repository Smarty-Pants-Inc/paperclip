// Fork-only. A native run raises a card on its own task, and the server restarts before the run's ending is saved.
// Restart recovery cannot prove how the session ended, so it fails the run and leaves a board-owned hold. The card
// the run saved shows that its turn had already reached its wait. The person must see the card, not a problem with a
// Retry, and their answer must wake the agent.
// Real database, the fallback decision the server's recovery passes take for the hold, and the real routes a person's Inbox and task page read
// (GET /api/companies/:id/attention, GET /api/issues/:id) and answer through (POST .../interactions/:id/respond).
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions,
  issueThreadInteractions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a run cut off by a restart after it raised its own card", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("restart-cut-own-card-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Principal", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Restart card", issuePrefix: "RCC",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chief of staff", role: "general", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 90_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, issue_thread_interactions,
      activity_log, agent_wakeup_requests, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  function app() {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false, source: "session" };
      next();
    });
    server.use("/api", issueRoutes(db, {} as any));
    server.use("/api", attentionRoutes(db));
    server.use(errorHandler);
    return server;
  }

  /**
   * What restart recovery leaves when it cannot prove how a native session ended (as a real server leaves it after a
   * hard restart): the run failed native_session_interrupted with its coordinator terminal, the task blocked by that
   * failure, and a board-owned ambiguous-state hold. `card` says which run raised the pending card on the task.
   */
  async function cutRun(card: "this_run" | "earlier_run" | "none") {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Finish-line card for the principal", status: "blocked",
      assigneeAgentId: agentId, responsibleUserId: userId, statusVersion: 4, blockedTransitionAt: finishedAt });
    const [earlier] = card === "earlier_run" ? await db.insert(heartbeatRuns).values({ companyId, agentId, issueId,
      invocationSource: "assignment", runtimeMode: "native", nativeIssueId: issueId, status: "succeeded",
      startedAt: new Date(finishedAt.getTime() - 30 * 60_000), finishedAt: new Date(finishedAt.getTime() - 20 * 60_000),
      createdAt: new Date(finishedAt.getTime() - 31 * 60_000), responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" } }).returning() : [];
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", errorCode: "native_session_interrupted",
      error: "The server restarted and the native session could not be recovered.", nativePhase: "terminal_failure",
      startedAt: new Date(finishedAt.getTime() - 5 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 6 * 60_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", recoveryState: "blocked",
      failureCode: "native_session_interrupted", leaseOwner: null });
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_session_interrupted",
      fingerprint: `native-session:${runId}`, maxAttempts: 3, createdAt: finishedAt,
      nextAction: "Inspect the original provider failure and explicitly resolve the ambiguous session state; do not open a replacement provider session.",
      evidence: { runId, recoveryMode: "ambiguous_state", recoveryDisposition: "native_session_interrupted",
        sourceFailureCode: "native_session_interrupted", nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    const [interaction] = card === "none" ? [] : await db.insert(issueThreadInteractions).values({ companyId, issueId,
      kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee",
      sourceRunId: card === "this_run" ? runId : earlier!.id, createdByAgentId: agentId, addresseeUserId: userId,
      title: "The finish line", summary: "Which finish line?",
      payload: { version: 1, title: "The finish line", questions: [{ id: "finish", prompt: "Which finish line?", selectionMode: "single",
        required: true, options: [{ id: "a", label: "A second song" }, { id: "b", label: "The lesson layout" }] }] } as any,
      createdAt: new Date(finishedAt.getTime() - 3 * 60_000) }).returning();
    return { issueId, runId, holdId: hold!.id, cardId: interaction?.id ?? null };
  }

  async function personView(issueId: string) {
    const server = app();
    const feed = await request(server).get(`/api/companies/${companyId}/attention`).expect(200);
    const items = (feed.body.items ?? []) as Array<{ sourceKind: string; relatedIssue?: { id: string } | null;
      subject: { metadata?: Record<string, unknown> } }>;
    const forTask = items.filter(item => (item.relatedIssue?.id ?? item.subject.metadata?.sourceIssueId ?? item.subject.metadata?.issueId) === issueId);
    const task = await request(server).get(`/api/issues/${issueId}`).expect(200);
    return { kinds: forTask.map(item => item.sourceKind).sort(), interruption: task.body.interruption as { state: string; canRetry: boolean } | null };
  }

  it("shows the person the run's own card, not a recovery problem with a Retry, and the answer wakes the agent", async () => {
    const cut = await cutRun("this_run");
    const decided = await ensureFreshContinuation(db, { companyId, runId: cut.runId, trigger: "held_recovery" });

    // What the person sees: only the card in the Inbox, and no Retry on the task.
    const view = await personView(cut.issueId);
    expect(view.kinds).toEqual(["issue_thread_interaction"]);
    expect(view.interruption?.canRetry ?? false).toBe(false);
    // The Blocked status this failure set is released: the task waits on its card, as one whose run ended does.
    const [task] = await db.select().from(issues).where(eq(issues.id, cut.issueId));
    expect(task!.status).toBe("in_progress");
    expect(decided).toEqual({ kind: "settled_into_own_card", interactionId: cut.cardId });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "resolved", ownerType: "system", outcome: "owner_completed", resolutionNote: "settled_into_own_card" });
    expect(hold!.evidence.settledIntoOwnCard).toMatchObject({ sourceRunId: cut.runId, interactionId: cut.cardId });

    // The person answers, as from the Inbox; the answer reaches the agent as a wake that is not parked behind a hold.
    await request(app()).post(`/api/issues/${cut.issueId}/interactions/${cut.cardId}/respond`)
      .send({ answers: [{ questionId: "finish", optionIds: ["a"] }] }).expect(200);
    const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${cut.issueId}`));
    expect(wakes.length).toBeGreaterThan(0);
    expect(wakes.map(wake => wake.status)).not.toContain("deferred_issue_execution");
  }, 90_000);

  it("keeps today's hold when the pending card came from an earlier run", async () => {
    const cut = await cutRun("earlier_run");
    expect(await ensureFreshContinuation(db, { companyId, runId: cut.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "question_pending" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    expect(hold!.evidence.settledIntoOwnCard).toBeUndefined();
  }, 90_000);

  it("still continues a cut run with no card in a fresh run", async () => {
    const cut = await cutRun("none");
    expect(await ensureFreshContinuation(db, { companyId, runId: cut.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "resolved", resolutionNote: "continued_fresh_from_last_saved" });
  }, 90_000);
});

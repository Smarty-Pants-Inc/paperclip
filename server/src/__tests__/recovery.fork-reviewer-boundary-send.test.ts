// test-budget:allow-standalone-db: fork-only caught RED; the owning suite (issue-recovery-actions.test.ts) is an upstream file that fork cases may not extend
// Fork-only: a review stage blocked because its low-trust reviewer has no boundary. A person sets the boundary and
// chooses Send for review. The route restores in_review, keeps the recovery action open until the reviewer's stage
// wake is admitted, then resolves it. The refusal, the block and every wake run through the production executor,
// recovery and routes on embedded Postgres; the task drain only holds new runs from starting where a case says so. The stranded check that the restore's own commit hints can run in between; it
// must not block the stage again on the refusal the person just answered.
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express, { type Request } from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, projects,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { REVIEWER_NEEDS_BOUNDARY_NEXT_ACTION } from "../services/recovery/stranded-notice.js";
import { startTaskDrain, stopTaskDrain } from "../services/task-admission.js";
import { reviewerBoundaryRecoveryAction } from "../../../ui/src/lib/reviewer-boundary-recovery.ts";
import { logger } from "../middleware/logger.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { isMissingLowTrustBoundaryFailure } from "../services/trust-preset-resolver.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("Send for review on a reviewer-needs-a-boundary stage", () => {
  let fixtureDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const boardUser = "boundary-board-user";

  beforeAll(async () => {
    fixtureDb = await startEmbeddedPostgresTestDatabase("reviewer-boundary-send-");
    db = createDb(fixtureDb.connectionString);
    heartbeat = heartbeatService(db);
    await db.insert(authUsers).values({ id: boardUser, name: "Board", email: "board@example.test",
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  // Admission is held so a queued reviewer run is never executed here; wakes and runs are still written.
  const releases: string[] = [];
  afterEach(async () => {
    stopTaskDrain();
    await heartbeat.drainActiveRunExecutions();
    for (const release of releases.splice(0)) await fs.rm(release, { force: true });
  });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await fixtureDb?.cleanup(); });

  function app(actor: Request["actor"], opts: Parameters<typeof issueRoutes>[2] = {}) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = actor; next(); });
    server.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1], opts));
    server.use(errorHandler);
    return server;
  }

  async function blockedForBoundary() {
    const companyId = randomUUID(), projectId = randomUUID();
    const prefix = `B${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Boundary review", issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: boardUser });
    await db.insert(projects).values({ id: projectId, companyId, name: "Reviewed work" });
    const adapterConfig = { command: process.execPath, args: ["-e", ""], cwd: process.cwd() };
    const [worker] = await db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig }).returning();
    const [reviewer] = await db.insert(agents).values({ companyId, name: "Reviewer", role: "qa", status: "idle",
      adapterType: "process", adapterConfig, permissions: { trustPreset: "low_trust_review" } }).returning();
    await db.insert(companyMemberships).values([
      { companyId, principalId: boardUser, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: worker!.id, principalType: "agent", status: "active", membershipRole: "member" },
      { companyId, principalId: reviewer!.id, principalType: "agent", status: "active", membershipRole: "member" },
    ]);
    const [issue] = await db.insert(issues).values({ companyId, projectId, title: "Reviewed task", status: "in_progress",
      assigneeAgentId: worker!.id, issueNumber: 1, identifier: `${prefix}-1` }).returning();
    const board = { type: "board", userId: boardUser, companyIds: [companyId], isInstanceAdmin: true,
      source: "local_implicit" } as Request["actor"];
    const stageId = randomUUID();
    const handed = await request(app(board)).patch(`/api/issues/${issue!.id}`).send({ status: "in_review",
      executionPolicy: { stages: [{ id: stageId, type: "review", participants: [{ type: "agent", agentId: reviewer!.id }] }] } });
    expect(handed.status, JSON.stringify(handed.body)).toBe(200);
    // The stage's review wake runs, the reviewer's low-trust preset refuses it
    // at setup, and release recovery blocks the stage with the boundary action.
    const blocked = await waitForBoundaryBlock({ issueId: issue!.id, reviewerId: reviewer!.id, stageId });
    return { companyId, projectId, reviewer: reviewer!, issueId: issue!.id, stageId, board, ...blocked };
  }

  /** Waits until the reviewer's latest run is a boundary refusal and the stage is blocked on an open boundary action. */
  async function waitForBoundaryBlock(input: { issueId: string; reviewerId: string; stageId: string; after?: string }) {
    let found: { refusal: typeof heartbeatRuns.$inferSelect; action: typeof issueRecoveryActions.$inferSelect } | null = null;
    await vi.waitFor(async () => {
      const [issue] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, input.issueId));
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, input.reviewerId));
      const refusal = runs.filter(run => isMissingLowTrustBoundaryFailure(run) && run.id !== input.after)
        .sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())[0];
      const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, input.issueId),
        eq(issueRecoveryActions.status, "active")));
      expect(issue?.status).toBe("blocked");
      expect(refusal).toBeTruthy();
      expect(action).toMatchObject({ fingerprint: expect.stringMatching(`:missing_low_trust_boundary:${input.stageId}$`),
        evidence: expect.objectContaining({ latestRunId: refusal!.id }) });
      expect(runs.filter(run => ["queued", "running"].includes(run.status))).toEqual([]);
      found = { refusal: refusal!, action: action! };
    }, { timeout: 30_000 });
    return found!;
  }

  async function setBoundary(reviewerId: string, projectId: string) {
    await db.update(agents).set({ permissions: { trustPreset: "low_trust_review",
      authorizationPolicy: { trustBoundary: { mode: "low_trust_review", projectIds: [projectId] } } } })
      .where(eq(agents.id, reviewerId));
  }

  type Fixture = Awaited<ReturnType<typeof blockedForBoundary>>;
  type Wake = NonNullable<Parameters<typeof issueRoutes>[2]>["recoveryActionEnqueueWakeup"];
  const realWake: Wake = (agentId, opts) => heartbeat.wakeup(agentId, opts);
  const sweep = (f: { companyId: string; issueId: string }) => heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId,
    issueId: f.issueId, skipExternalConversationSettlement: true, skipRelatedRecovery: true });
  const send = (f: Fixture, wake: Wake, actionId = f.action.id) => request(app(f.board, { recoveryActionEnqueueWakeup: wake }))
    .post(`/api/issues/${f.issueId}/recovery-actions/resolve`)
    .send({ actionId, outcome: "restored", sourceIssueStatus: "in_review" });
  const boundaryActions = (issueId: string) => db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.cause, "execution_review_participant_recovery")));
  const boundaryNotices = async (issueId: string) => (await db.select({ body: issueComments.body }).from(issueComments)
    .where(eq(issueComments.issueId, issueId))).filter(row => row.body.includes(REVIEWER_NEEDS_BOUNDARY_NEXT_ACTION));
  const sendWakes = (f: Fixture, actionId = f.action.id) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `review-stage-restored:${actionId}`)));
  const reviewerRuns = async (f: Fixture) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.reviewer.id)))
    .filter(run => run.id !== f.refusal.id);
  /** issue.updated (the restore) and issue.recovery_action_resolved entries recorded by Send for review. */
  const sendActivity = async (f: Fixture) => {
    const rows = await db.select().from(activityLog).where(eq(activityLog.entityId, f.issueId));
    const restores = rows.filter(row => row.action === "issue.updated"
      && (row.details as Record<string, unknown> | null)?.source === "recovery_action_resolution").length;
    return { restores, resolutions: rows.filter(row => row.action === "issue.recovery_action_resolved").length };
  };
  /** The task page's read of the task, as the boundary card predicate sees it. */
  const cardAction = async (f: Fixture) => {
    const page = await request(app(f.board)).get(`/api/issues/${f.issueId}`);
    expect(page.status, JSON.stringify(page.body)).toBe(200);
    return reviewerBoundaryRecoveryAction(page.body);
  };
  /** The task page's queue once the comment's wake is saved (it is queued after the comment response). */
  const queuedComment = async (f: Fixture, commentId: string) => {
    await vi.waitFor(async () => expect((await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.agentId, f.reviewer.id))).some(row => (row.payload as Record<string, unknown> | null)?.commentId === commentId))
      .toBe(true), { timeout: 10_000 });
    const queue = await request(app(f.board)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect(queue.body.queueId, JSON.stringify(queue.body)).toBeTruthy();
    return queue.body as { queueId: string; revision: string };
  };
  it("keeps the stage in review with one reviewer run when the stranded check runs before the reviewer wake", async () => {
    const f = await blockedForBoundary();
    startTaskDrain();
    await setBoundary(f.reviewer.id, f.projectId);
    let atWake: { escalated: number; status: string | undefined } | null = null;
    // The stranded check that the restore's own commit hints lands before the
    // route's reviewer wake (seen 90 ms after the click).
    const response = await send(f, async (agentId, opts) => {
      const swept = await sweep(f);
      const [issue] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId));
      atWake = { escalated: swept.escalated, status: issue?.status };
      return heartbeat.wakeup(agentId, opts);
    });
    expect(response.status, JSON.stringify(response.body)).toBe(200);

    expect(atWake).toEqual({ escalated: 0, status: "in_review" });
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewer.id });
    expect(await boundaryActions(f.issueId)).toEqual([
      expect.objectContaining({ id: f.action.id, status: "resolved", outcome: "restored" }),
    ]);
    expect(await boundaryNotices(f.issueId)).toHaveLength(1);
    const [wake, ...extra] = await sendWakes(f);
    expect(extra).toEqual([]);
    expect(wake).toMatchObject({ agentId: f.reviewer.id, reason: "execution_review_requested", status: "queued" });
    expect((wake!.payload as { executionStage?: { stageId?: string } }).executionStage?.stageId).toBe(f.stageId);
    expect((await reviewerRuns(f)).map(run => run.id)).toEqual([wake!.runId]);
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 1 });
    // The next pass leaves the queued review alone.
    expect((await sweep(f)).escalated).toBe(0);
    expect((await reviewerRuns(f)).map(run => run.id)).toEqual([wake!.runId]);
  });

  it("blocks again when the reviewer refuses the Send's wake, with the remedy offered for the same stage", async () => {
    const f = await blockedForBoundary();
    // No boundary is set: the Send's own wake runs and the reviewer refuses it at setup again.
    expect((await send(f, realWake)).status).toBe(200);
    const [wake] = await sendWakes(f);
    expect(wake?.runId).toBeTruthy();
    const again = await waitForBoundaryBlock({ issueId: f.issueId, reviewerId: f.reviewer.id, stageId: f.stageId, after: f.refusal.id });
    expect(again.refusal.id).toBe(wake!.runId);
    // The page offers Send for review on that action, and it asks the reviewer.
    expect(await cardAction(f)).toMatchObject({ id: again.action.id });
    startTaskDrain();
    await setBoundary(f.reviewer.id, f.projectId);
    expect((await send(f, realWake, again.action.id)).status).toBe(200);
    const live = (await sendWakes(f, again.action.id)).filter(row => row.runId !== wake!.runId);
    expect(live).toEqual([expect.objectContaining({ status: "queued" })]);
    expect((await reviewerRuns(f)).map(run => run.id).sort()).toEqual([wake!.runId, live[0]!.runId].sort());
  }, 60_000);

  it("keeps the recovery open and offered when the reviewer wake is not queued, and a later Send asks once", async () => {
    const f = await blockedForBoundary();
    startTaskDrain();
    await setBoundary(f.reviewer.id, f.projectId);
    // The reviewer is paused, so admission refuses the Send's wake: nothing is queued.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.reviewer.id));
    const refused = await send(f, realWake);
    expect(refused.status).toBe(409);
    expect(refused.body.details).toMatchObject({ code: "recovery_review_participant_dispatch_not_queued", recoveryActionId: f.action.id });
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue?.status).toBe("in_review");
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "active" })]);
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 0 });
    expect((await sweep(f)).escalated).toBe(0);
    expect(await cardAction(f)).toMatchObject({ id: f.action.id });
    expect(await reviewerRuns(f)).toEqual([]);

    // Resumed, Send again: one wake asks the reviewer.
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.reviewer.id));
    expect((await send(f, realWake)).status).toBe(200);
    expect((await sendWakes(f)).filter(wake => wake.status !== "skipped").map(wake => wake.status)).toEqual(["queued"]);
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved", outcome: "restored" })]);
    expect(await cardAction(f)).toBeNull();
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 1 });
  });

  it("asks the reviewer once for two Send for review clicks at the same time", async () => {
    const f = await blockedForBoundary();
    startTaskDrain();
    await setBoundary(f.reviewer.id, f.projectId);
    const responses = await Promise.all([send(f, realWake), send(f, realWake)]);
    expect(responses.map(response => response.status)).toEqual([200, 200]);
    expect((await sendWakes(f)).filter(row => row.status !== "skipped")).toHaveLength(1);
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved" })]);
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 1 });
  });

  /**
   * A real turn of the reviewer on this task: a local process that holds the
   * task's execution until the case ends it. It runs under a standard preset,
   * so its setup does not stop at the low-trust checks.
   */
  async function liveReviewerTurn(f: Fixture) {
    const started = path.join(os.tmpdir(), `review-turn-started-${randomUUID()}`);
    const release = path.join(os.tmpdir(), `review-turn-release-${randomUUID()}`);
    releases.push(started, release);
    await db.update(agents).set({ permissions: {}, adapterConfig: { command: process.execPath, cwd: process.cwd(),
      args: ["-e", "const fs = require('fs'); fs.writeFileSync(process.argv[2], ''); "
        + "const t = setInterval(() => { if (fs.existsSync(process.argv[1])) clearInterval(t); }, 20);", release, started] } })
      .where(eq(agents.id, f.reviewer.id));
    const turn = await heartbeat.wakeup(f.reviewer.id, { source: "on_demand", triggerDetail: "manual", reason: "task_retry",
      payload: { issueId: f.issueId }, requestedByActorType: "user", requestedByActorId: boardUser,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "task_retry" } });
    await vi.waitFor(async () => expect(await fs.access(started).then(() => true, () => false)).toBe(true), { timeout: 20_000 });
    expect(await executionRunId(f)).toBe(turn!.id);
    return { turn: turn!, end: () => fs.writeFile(release, "") };
  }
  const executionRunId = async (f: Fixture) =>
    (await db.select({ executionRunId: issues.executionRunId }).from(issues).where(eq(issues.id, f.issueId)))[0]?.executionRunId;
  const comment = async (f: Fixture, actor: Request["actor"], body: string) => {
    const posted = await request(app(actor)).post(`/api/issues/${f.issueId}/comments`).send({ body });
    expect(posted.status, JSON.stringify(posted.body)).toBeLessThan(300);
    return posted.body.id as string;
  };
  const discard = async (f: Fixture, commentId: string, queue: { queueId: string; revision: string }) => {
    const discarded = await request(app(f.board)).delete(`/api/issues/${f.issueId}/queued-comments/${commentId}`)
      .send({ queueId: queue.queueId, revision: queue.revision });
    expect(discarded.status, JSON.stringify(discarded.body)).toBeLessThan(300);
  };
  /** The Send's wake once the reviewer's turn ended and it became a run. */
  const promotedAsk = async (f: Fixture) => {
    await vi.waitFor(async () => expect((await sendWakes(f))[0]?.runId).toBeTruthy(), { timeout: 20_000 });
    const [ask] = await sendWakes(f);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ask!.runId!));
    return { ask: ask!, run: run! };
  };
  const forTheStage = (f: Fixture) => expect.objectContaining({ recoveryActionId: f.action.id,
    executionStage: expect.objectContaining({ stageId: f.stageId }) });

  it("keeps the review ask when a person's comment joins it behind the reviewer's turn and is then discarded, and asks the reviewer once", async () => {
    const f = await blockedForBoundary();
    const live = await liveReviewerTurn(f);
    try {
      // Later runs are held from starting; the boundary is set for the review.
      startTaskDrain();
      await setBoundary(f.reviewer.id, f.projectId);

      // Send for review while that turn runs: its wake waits behind the turn.
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      expect(ask).toMatchObject({ status: "deferred_issue_execution", runId: null });

      // A person's comment joins the waiting ask: the task's queue is the ask.
      const commentId = await comment(f, f.board, "One more thing to check.");
      const queue = await queuedComment(f, commentId);
      expect(queue.queueId).toBe(ask!.id);
      await discard(f, commentId, queue);

      // The discard took only the comment: the ask still waits behind the turn.
      const [kept, ...others] = await sendWakes(f);
      expect(others).toEqual([]);
      expect(kept).toMatchObject({ id: ask!.id, status: "deferred_issue_execution", runId: null });
      expect(JSON.stringify(kept!.payload)).not.toContain(commentId);
      expect((await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, live.turn.id)))[0])
        .toEqual({ status: "running" });

      // When the turn ends, the review ask becomes exactly one reviewer run for the stage.
      await live.end();
      const promoted = await promotedAsk(f);
      expect((await reviewerRuns(f)).filter(run => run.id !== live.turn.id).map(run => run.id)).toEqual([promoted.run.id]);
      expect(promoted.run).toMatchObject({ status: "queued", contextSnapshot: forTheStage(f) });
    } finally {
      await live.end();
    }
  }, 60_000);

  it("keeps the queued review run when a comment that joined the ask is discarded after the ask became that run", async () => {
    const f = await blockedForBoundary();
    const live = await liveReviewerTurn(f);
    try {
      startTaskDrain();
      await setBoundary(f.reviewer.id, f.projectId);
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      const commentId = await comment(f, f.board, "One more thing to check.");
      expect((await queuedComment(f, commentId)).queueId).toBe(ask!.id);

      // The turn ends: the ask, carrying the comment, becomes the queued review run.
      await live.end();
      const promoted = await promotedAsk(f);
      expect(queuedCommentIdsFromRunContext(promoted.run.contextSnapshot)).toEqual([commentId]);
      expect(await executionRunId(f)).toBe(promoted.run.id);
      const queue = await request(app(f.board)).get(`/api/issues/${f.issueId}/queued-comments`);
      expect(queue.body, JSON.stringify(queue.body)).toMatchObject({ queueId: ask!.id, state: "queued",
        entries: [expect.objectContaining({ comment: expect.objectContaining({ id: commentId }) })] });
      await discard(f, commentId, queue.body);

      // The review run stays queued for the stage and keeps the task, without the comment.
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, promoted.run.id));
      expect(run).toMatchObject({ status: "queued", contextSnapshot: forTheStage(f) });
      expect(queuedCommentIdsFromRunContext(run!.contextSnapshot)).toEqual([]);
      expect(await sendWakes(f)).toEqual([expect.objectContaining({ id: ask!.id, status: "queued", runId: promoted.run.id })]);
      expect(await executionRunId(f)).toBe(promoted.run.id);
      expect((await reviewerRuns(f)).filter(row => row.id !== live.turn.id).map(row => row.id)).toEqual([promoted.run.id]);
    } finally {
      await live.end();
    }
  }, 60_000);

  it("blocks again at once on the same stage when the ask a comment joined is refused, so the card and Send stay offered", async () => {
    const f = await blockedForBoundary();
    const live = await liveReviewerTurn(f);
    try {
      // Low trust again with no boundary: the reviewer's next run on this task is refused at setup.
      await db.update(agents).set({ permissions: { trustPreset: "low_trust_review" } }).where(eq(agents.id, f.reviewer.id));
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      expect(ask).toMatchObject({ status: "deferred_issue_execution" });
      const commentId = await comment(f, f.board, "One more thing to check.");
      expect((await queuedComment(f, commentId)).queueId).toBe(ask!.id);

      // The ask, with the comment, runs after the turn and is refused at setup. Its
      // release blocks the stage again on that refusal, as for the Send's own wake:
      // the comment joining it changed its latest wake reason, not what it asks.
      await live.end();
      const { run: refusedRun } = await promotedAsk(f);
      const again = await waitForBoundaryBlock({ issueId: f.issueId, reviewerId: f.reviewer.id, stageId: f.stageId, after: f.refusal.id });
      const [refused] = await sendWakes(f);
      expect(again.refusal.id).toBe(refusedRun.id);
      expect(refused!.runId).toBe(refusedRun.id);
      expect(again.refusal.contextSnapshot).toEqual(forTheStage(f));
      expect(queuedCommentIdsFromRunContext(again.refusal.contextSnapshot)).toEqual([commentId]);
      // The comment has no run of its own: the reviewer ran the turn, then the ask.
      expect((await reviewerRuns(f)).map(run => run.id).sort()).toEqual([live.turn.id, refused!.runId].sort());
      expect(await cardAction(f)).toMatchObject({ id: again.action.id });
    } finally {
      await live.end();
    }
  }, 60_000);

  it("blocks again at once on the same stage when a comment joins the queued review run and the reviewer refuses it", async () => {
    const f = await blockedForBoundary();
    // No boundary is set. Runs are held from starting until the comment has joined the queued review run.
    startTaskDrain();
    expect((await send(f, realWake)).status).toBe(200);
    const [ask] = await sendWakes(f);
    expect(ask).toMatchObject({ status: "queued" });
    const commentId = await comment(f, f.board, "One more thing to check.");
    await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, ask!.runId!)))[0]?.contextSnapshot)).toEqual([commentId]), { timeout: 10_000 });

    // The review run starts with the comment and is refused at setup: its release blocks the stage again.
    stopTaskDrain();
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.reviewer.id);
    const again = await waitForBoundaryBlock({ issueId: f.issueId, reviewerId: f.reviewer.id, stageId: f.stageId, after: f.refusal.id });
    expect(again.refusal.id).toBe(ask!.runId);
    expect(again.refusal.contextSnapshot).toEqual(forTheStage(f));
    expect(queuedCommentIdsFromRunContext(again.refusal.contextSnapshot)).toEqual([commentId]);
    expect((await reviewerRuns(f)).map(run => run.id)).toEqual([ask!.runId]);
    expect(await cardAction(f)).toMatchObject({ id: again.action.id });
  }, 60_000);

  it("keeps the review ask when a comment is deleted before its wake has joined the ask", async () => {
    const f = await blockedForBoundary();
    const live = await liveReviewerTurn(f);
    let releaseAsk: (() => void) | undefined;
    try {
      startTaskDrain();
      await setBoundary(f.reviewer.id, f.projectId);
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      expect(ask).toMatchObject({ status: "deferred_issue_execution" });

      // Another writer holds the ask's row, so the comment's wake (queued after the comment
      // is saved) waits to join the ask while the person deletes the comment.
      const lockWaiters = async () => (await db.execute(sql`select pid from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock'`)).length;
      let held!: () => void;
      const holding = new Promise<void>(resolve => { held = resolve; });
      const writer = db.transaction(async tx => {
        await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, ask!.id)).for("update");
        held();
        await new Promise<void>(resolve => { releaseAsk = resolve; });
      });
      await holding;
      const commentId = await comment(f, f.board, "Never mind.");
      await vi.waitFor(async () => expect(await lockWaiters()).toBeGreaterThanOrEqual(1), { timeout: 10_000 });
      let deleteSettled = false;
      const deleting = request(app(f.board)).delete(`/api/issues/${f.issueId}/comments/${commentId}`)
        .then(response => { deleteSettled = true; return response; });
      await vi.waitFor(async () => expect(deleteSettled || await lockWaiters() >= 2).toBe(true), { timeout: 10_000 });
      releaseAsk!();
      await writer;
      expect((await deleting).status).toBeLessThan(300);
      // The comment's wake joined the ask after the comment was deleted.
      await vi.waitFor(async () => expect(JSON.stringify((await sendWakes(f))[0]?.payload)).toContain(commentId), { timeout: 10_000 });
      expect((await db.select({ deletedAt: issueComments.deletedAt }).from(issueComments)
        .where(eq(issueComments.id, commentId)))[0]?.deletedAt ?? "deleted").toBeTruthy();

      // When the turn ends, the ask still becomes the one reviewer run for the stage, without the comment.
      await live.end();
      await vi.waitFor(async () => expect((await sendWakes(f))[0]?.status).not.toBe("deferred_issue_execution"), { timeout: 20_000 });
      expect((await sendWakes(f))[0]).toMatchObject({ id: ask!.id, status: "queued", error: null });
      const promoted = await promotedAsk(f);
      expect(promoted.run).toMatchObject({ status: "queued", contextSnapshot: forTheStage(f) });
      expect(queuedCommentIdsFromRunContext(promoted.run.contextSnapshot)).toEqual([]);
      expect((await reviewerRuns(f)).filter(run => run.id !== live.turn.id).map(run => run.id)).toEqual([promoted.run.id]);
    } finally {
      releaseAsk?.();
      await live.end();
    }
  }, 60_000);

  it("starts the queued review run after every comment that joined it was discarded, even when the reviewer takes no agent comments", async () => {
    const f = await blockedForBoundary();
    const live = await liveReviewerTurn(f);
    try {
      startTaskDrain();
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      const first = await comment(f, f.board, "One more thing to check.");
      expect((await queuedComment(f, first)).queueId).toBe(ask!.id);
      // The turn ends: the ask becomes the queued review run. A second comment joins that run.
      await live.end();
      const promoted = await promotedAsk(f);
      const second = await comment(f, f.board, "And the totals.");
      await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, promoted.run.id)))[0]?.contextSnapshot)).toEqual([first, second]), { timeout: 10_000 });
      // The person discards both.
      for (const commentId of [first, second]) {
        const queue = await request(app(f.board)).get(`/api/issues/${f.issueId}/queued-comments`);
        expect(queue.body, JSON.stringify(queue.body)).toMatchObject({ queueId: ask!.id, state: "queued" });
        await discard(f, commentId, queue.body);
      }
      // The reviewer takes no comments from agents; the review run then starts.
      await db.update(agents).set({ permissions: { interactions: { canReceiveCommentsFromAgents: false } } }).where(eq(agents.id, f.reviewer.id));
      stopTaskDrain();
      await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.reviewer.id);
      await vi.waitFor(async () => expect(["queued", "running"]).not.toContain((await db.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, promoted.run.id)))[0]?.status), { timeout: 20_000 });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, promoted.run.id));
      // The discarded comments are not agent input: the review run is not refused for them, and it runs.
      expect({ status: run!.status, errorCode: run!.errorCode }).toEqual({ status: "succeeded", errorCode: null });
      expect(run!.contextSnapshot).toEqual(forTheStage(f));
    } finally {
      await live.end();
    }
  }, 60_000);

  it("runs the queued review without an agent's comment that joined it once the reviewer takes no agent comments", async () => {
    const f = await blockedForBoundary();
    const [worker] = await db.select().from(agents).where(and(eq(agents.companyId, f.companyId), eq(agents.name, "Worker")));
    const live = await liveReviewerTurn(f);
    try {
      startTaskDrain();
      expect((await send(f, realWake)).status).toBe(200);
      await live.end();
      const promoted = await promotedAsk(f);
      // The worker's comment from its turn on the task joins the queued review run.
      const [workerTurn] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: worker!.id, status: "succeeded",
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId } }).returning();
      const agentComment = await comment(f, { type: "agent", source: "agent_key", agentId: worker!.id, companyId: f.companyId,
        runId: workerTurn!.id }, "Ready for your review.");
      await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, promoted.run.id)))[0]?.contextSnapshot)).toEqual([agentComment]), { timeout: 10_000 });
      // The reviewer stops taking comments from agents before the review run starts.
      await db.update(agents).set({ permissions: { interactions: { canReceiveCommentsFromAgents: false } } }).where(eq(agents.id, f.reviewer.id));
      stopTaskDrain();
      await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.reviewer.id);
      await vi.waitFor(async () => expect(["queued", "running"]).not.toContain((await db.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, promoted.run.id)))[0]?.status), { timeout: 20_000 });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, promoted.run.id));
      // Only the comment is refused: the review runs for the stage without it.
      expect({ status: run!.status, errorCode: run!.errorCode }).toEqual({ status: "succeeded", errorCode: null });
      expect(run!.contextSnapshot).toEqual(forTheStage(f));
      expect(queuedCommentIdsFromRunContext(run!.contextSnapshot)).toEqual([]);
    } finally {
      await live.end();
    }
  }, 60_000);

  it("asks a reviewer who ended the review silently for its comment without sending the delivered comment again", async () => {
    const f = await blockedForBoundary();
    // The reviewer stays on the standard preset its turn runs under, so the ask really runs to the end.
    const live = await liveReviewerTurn(f);
    try {
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      const commentId = await comment(f, f.board, "Please also check the totals.");
      expect((await queuedComment(f, commentId)).queueId).toBe(ask!.id);
      await live.end();
      // The review run delivers the comment and ends without a comment or a verdict.
      await vi.waitFor(async () => expect((await promotedAsk(f)).run.status).toBe("succeeded"), { timeout: 30_000 });
      const { run } = await promotedAsk(f);
      expect(queuedCommentIdsFromRunContext(run.contextSnapshot)).toEqual([commentId]);
      // The reviewer is asked again for its comment on the stage; the comment it already received is not new input.
      await vi.waitFor(async () => expect((await reviewerRuns(f)).filter(row => row.contextSnapshot?.missingIssueCommentForRunId === run.id))
        .toHaveLength(1), { timeout: 20_000 });
      const [successor] = (await reviewerRuns(f)).filter(row => row.contextSnapshot?.missingIssueCommentForRunId === run.id);
      expect(successor!.contextSnapshot).toMatchObject({ retryReason: "missing_issue_comment",
        executionStage: expect.objectContaining({ stageId: f.stageId }) });
      expect(queuedCommentIdsFromRunContext(successor!.contextSnapshot)).toEqual([]);
      expect(successor!.contextSnapshot).not.toHaveProperty("commentId");
    } finally {
      await live.end();
    }
  }, 60_000);

  it("answers a person's comment that joined the held review ask when the task is paused before the ask is released", async () => {
    const f = await blockedForBoundary();
    // The reviewer stays on the standard preset its turn runs under, so the reply really runs.
    const live = await liveReviewerTurn(f);
    try {
      // Send for review while the reviewer's turn runs: the ask waits behind it, and a person's comment joins it.
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      expect(ask).toMatchObject({ status: "deferred_issue_execution", runId: null });
      const commentId = await comment(f, f.board, "Before you review: are the totals right?");
      expect((await queuedComment(f, commentId)).queueId).toBe(ask!.id);
      // The person pauses the task; then the reviewer's turn ends and the ask is released.
      await issueTreeControlService(db).createHold(f.companyId, f.issueId, { mode: "pause",
        actor: { actorType: "user", actorId: boardUser, userId: boardUser } });
      await live.end();
      await vi.waitFor(async () => expect((await sendWakes(f))[0]?.status).not.toBe("deferred_issue_execution"), { timeout: 20_000 });
      await vi.waitFor(async () => expect((await reviewerRuns(f)).filter(run => ["queued", "running"].includes(run.status)))
        .toEqual([]), { timeout: 20_000 });
      await heartbeat.drainActiveRunExecutions();
      // The comment is answered while the task is paused, as a reply that cannot settle the review.
      const delivered = (await reviewerRuns(f)).filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(commentId));
      expect(delivered.map(run => run.status)).toEqual(["succeeded"]);
      expect(delivered[0]!.contextSnapshot).toMatchObject({ wakeReason: "issue_commented", source: "issue.comment" });
      for (const key of ["executionStage", "recoveryActionId", "stageAttemptId", "refusedRunId"]) {
        expect(delivered[0]!.contextSnapshot).not.toHaveProperty(key);
      }
    } finally {
      await live.end();
    }
  }, 60_000);

  it("lists the first comment that joins the queued review ask, so the person can discard it", async () => {
    const f = await blockedForBoundary();
    // The reviewer is idle: Send for review queues the ask as its run, held from starting.
    startTaskDrain();
    await setBoundary(f.reviewer.id, f.projectId);
    expect((await send(f, realWake)).status).toBe(200);
    const [ask] = await sendWakes(f);
    expect(ask).toMatchObject({ status: "queued" });
    expect(ask!.runId).toBeTruthy();
    // A person's first comment joins the queued review run.
    const commentId = await comment(f, f.board, "Please also check the totals.");
    await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, ask!.runId!)))[0]?.contextSnapshot)).toEqual([commentId]), { timeout: 10_000 });
    // The task page's queue lists it under the ask, so it can be discarded before the review starts.
    const queue = await request(app(f.board)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect(queue.body, JSON.stringify(queue.body)).toMatchObject({ queueId: ask!.id, state: "queued",
      entries: [expect.objectContaining({ comment: expect.objectContaining({ id: commentId }) })] });
    await discard(f, commentId, queue.body);
    // Discarding it keeps the review run for the stage, without the comment.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ask!.runId!));
    expect(run).toMatchObject({ status: "queued", contextSnapshot: forTheStage(f) });
    expect(queuedCommentIdsFromRunContext(run!.contextSnapshot)).toEqual([]);
    expect(await sendWakes(f)).toEqual([expect.objectContaining({ id: ask!.id, status: "queued", runId: ask!.runId })]);
  }, 60_000);

  it("delivers a second person's comment that joins the ask in the review run, leaving nothing to ask again", async () => {
    const f = await blockedForBoundary();
    const secondUser = `second-board-user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: secondUser, name: "Second", email: `${secondUser}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalId: secondUser, principalType: "user",
      status: "active", membershipRole: "member" });
    const second = { type: "board", userId: secondUser, companyIds: [f.companyId], isInstanceAdmin: false,
      source: "session" } as Request["actor"];
    // The reviewer stays on the standard preset its turn runs under, so the ask really runs to the end.
    const live = await liveReviewerTurn(f);
    try {
      expect((await send(f, realWake)).status).toBe(200);
      const [ask] = await sendWakes(f);
      const commentId = await comment(f, second, "Please also check the totals.");
      expect((await queuedComment(f, commentId)).queueId).toBe(ask!.id);

      await live.end();
      await vi.waitFor(async () => expect((await promotedAsk(f)).run.status).toBe("succeeded"), { timeout: 30_000 });
      const { run } = await promotedAsk(f);
      expect(run.contextSnapshot).toEqual(forTheStage(f));
      expect(queuedCommentIdsFromRunContext(run.contextSnapshot)).toEqual([commentId]);
      // The review run delivered the comment, and no other wake holds it to ask the reviewer again.
      expect(await deliveredQueuedCommentIds(db, { companyId: f.companyId, issueId: f.issueId, agentId: f.reviewer.id,
        commentIds: [commentId] })).toEqual(new Set([commentId]));
      const holding = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.reviewer.id)))
        .filter(wake => wake.id !== run.wakeupRequestId && ["deferred_issue_execution", "queued", "claimed"].includes(wake.status)
          && JSON.stringify(wake.payload).includes(commentId));
      expect(holding).toEqual([]);
    } finally {
      await live.end();
    }
  }, 60_000);
  it("logs ids and an error class, never the error text, when the reviewer wake cannot be queued", async () => {
    const f = await blockedForBoundary();
    startTaskDrain();
    await setBoundary(f.reviewer.id, f.projectId);
    const privateText = "private review request text";
    const warn = vi.spyOn(logger, "warn");
    try {
      // A failed insert's message and cause carry the wake's parameters.
      const response = await send(f, async () => {
        throw new Error(`insert into agent_wakeup_requests failed: params [${privateText}]`, {
          cause: new Error(`duplicate value: ${privateText}`) });
      });
      expect(response.status, JSON.stringify(response.body)).toBe(409);
      const logged = warn.mock.calls.filter(call => JSON.stringify(call).includes(f.action.id));
      expect(logged).toEqual([[expect.objectContaining({ issueId: f.issueId, agentId: f.reviewer.id, recoveryActionId: f.action.id,
        errorName: "Error" }), "failed to wake the reviewer after a review stage was restored"]]);
      expect(JSON.stringify(warn.mock.calls)).not.toContain(privateText);
    } finally {
      warn.mockRestore();
    }
  });
});

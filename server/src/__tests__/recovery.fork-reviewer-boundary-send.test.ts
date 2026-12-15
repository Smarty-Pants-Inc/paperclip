// test-budget:allow-standalone-db: fork-only caught RED; the owning suite (issue-recovery-actions.test.ts) is an upstream file that fork cases may not extend
// Fork-only: a review stage blocked because its low-trust reviewer has no boundary. A person sets the boundary and
// chooses Send for review. The route restores in_review, keeps the recovery action open until the reviewer's stage
// wake is admitted, then resolves it. The refusal, the block and every wake run through the production executor,
// recovery and routes on embedded Postgres; the task drain only holds new runs from starting where a case says so. The stranded check that the restore's own commit hints can run in between; it
// must not block the stage again on the refusal the person just answered.
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import express, { type Request } from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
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
import { isMissingLowTrustBoundaryFailure } from "../services/trust-preset-resolver.js";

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

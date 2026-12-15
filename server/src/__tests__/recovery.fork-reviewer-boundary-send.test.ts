// test-budget:allow-standalone-db: fork-only caught RED; the owning suite (issue-recovery-actions.test.ts) is an upstream file that fork cases may not extend
// Fork-only: a review stage blocked because its low-trust reviewer has no boundary. A person sets the boundary and
// chooses Send for review. The resolve route restores in_review in one transaction and queues the reviewer's stage
// wake after it commits. The stranded check that the restore's own commit hints can run in between; it must not
// block the stage again on the refusal the person just answered.
import { randomUUID } from "node:crypto";
import express, { type Request } from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issueRecoveryActions, issues, projects,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryService } from "../services/recovery/service.js";
import { buildExecutionReviewParticipantBoundaryNoticeSeed, REVIEWER_NEEDS_BOUNDARY_NEXT_ACTION } from "../services/recovery/stranded-notice.js";
import { MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL } from "../services/trust-preset-resolver.js";
import { startTaskDrain, stopTaskDrain } from "../services/task-admission.js";
import { reviewerBoundaryRecoveryAction } from "../../../ui/src/lib/reviewer-boundary-recovery.ts";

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
  afterEach(async () => { stopTaskDrain(); await heartbeat.drainActiveRunExecutions(); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await fixtureDb?.cleanup(); });

  function app(actor: Request["actor"], opts: Parameters<typeof issueRoutes>[2] = {}) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = actor; next(); });
    server.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1], opts));
    server.use(errorHandler);
    return server;
  }

  async function refuse(input: { companyId: string; reviewerId: string; issueId: string; stageId: string }) {
    const [issue] = await db.select().from(issues).where(eq(issues.id, input.issueId));
    const state = issue!.executionState as Record<string, unknown>;
    const at = new Date();
    // As the executor saves a stage review wake refused at setup by the reviewer's low-trust preset.
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: input.companyId, agentId: input.reviewerId, issueId: input.issueId, invocationSource: "automation",
      triggerDetail: "system", status: "failed", errorCode: "setup_failed", error: MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL,
      startedAt: at, finishedAt: at, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      contextSnapshot: { issueId: input.issueId, taskId: input.issueId, wakeReason: "execution_review_requested",
        source: "issue.execution_stage", executionStage: { wakeRole: "reviewer", stageId: input.stageId, stageType: "review",
          currentParticipant: state.currentParticipant, returnAssignee: state.returnAssignee, reviewRequest: null,
          lastDecisionOutcome: null, allowedActions: ["approve", "request_changes"] } },
    }).returning();
    return run!;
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
    // Paused while the stage is handed to it, so the hand-off's own wake does not run here.
    const [reviewer] = await db.insert(agents).values({ companyId, name: "Reviewer", role: "qa", status: "paused",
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
    // The refusal leaves the reviewer in error.
    await db.update(agents).set({ status: "error" }).where(eq(agents.id, reviewer!.id));
    const refusal = await refuse({ companyId, reviewerId: reviewer!.id, issueId: issue!.id, stageId });
    // Release recovery blocks the stage at this first refusal, through the wake queue's escalation port.
    const [current] = await db.select().from(issues).where(eq(issues.id, issue!.id));
    const recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup });
    expect(await recovery.escalateStrandedAssignedIssue({ issue: current!, previousStatus: "in_review", latestRun: refusal,
      notice: buildExecutionReviewParticipantBoundaryNoticeSeed(), recoveryCause: "execution_review_participant_recovery" }))
      .toMatchObject({ status: "blocked" });
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issue!.id));
    expect(action).toMatchObject({ status: "active", fingerprint: expect.stringMatching(`:missing_low_trust_boundary:${stageId}$`) });
    return { companyId, projectId, reviewer: reviewer!, issueId: issue!.id, stageId, refusal, action: action!, board };
  }

  async function setBoundary(reviewerId: string, projectId: string) {
    await db.update(agents).set({ permissions: { trustPreset: "low_trust_review",
      authorizationPolicy: { trustBoundary: { mode: "low_trust_review", projectIds: [projectId] } } } })
      .where(eq(agents.id, reviewerId));
  }

  type Fixture = Awaited<ReturnType<typeof blockedForBoundary>>;
  type Wake = NonNullable<Parameters<typeof issueRoutes>[2]>["recoveryActionEnqueueWakeup"];
  const sweep = (f: { companyId: string; issueId: string }) => heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId,
    issueId: f.issueId, skipExternalConversationSettlement: true, skipRelatedRecovery: true });
  const send = (f: Fixture, wake: Wake) => request(app(f.board, { recoveryActionEnqueueWakeup: wake }))
    .post(`/api/issues/${f.issueId}/recovery-actions/resolve`)
    .send({ actionId: f.action.id, outcome: "restored", sourceIssueStatus: "in_review" });
  const boundaryActions = (issueId: string) => db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.cause, "execution_review_participant_recovery")));
  const boundaryNotices = async (issueId: string) => (await db.select({ body: issueComments.body }).from(issueComments)
    .where(eq(issueComments.issueId, issueId))).filter(row => row.body.includes(REVIEWER_NEEDS_BOUNDARY_NEXT_ACTION));
  const sendWakes = (f: Fixture) => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
    eq(agentWakeupRequests.idempotencyKey, `review-stage-restored:${f.action.id}`)));
  const reviewerRuns = async (f: Fixture) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.reviewer.id)))
    .filter(run => run.id !== f.refusal.id);
  /** The task page's read of the task, as the boundary card predicate sees it. */
  const cardAction = async (f: Fixture) => {
    const page = await request(app(f.board)).get(`/api/issues/${f.issueId}`);
    expect(page.status, JSON.stringify(page.body)).toBe(200);
    return reviewerBoundaryRecoveryAction(page.body);
  };

  it("keeps the stage in review with one reviewer run when the stranded check runs before the reviewer wake", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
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
    // The next pass leaves the queued review alone.
    expect((await sweep(f)).escalated).toBe(0);
    expect((await reviewerRuns(f)).map(run => run.id)).toEqual([wake!.runId]);
  });

  it("blocks again when the reviewer refuses the wake that Send for review queued", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    // No boundary is set, so the reviewer refuses the Send's own wake at setup.
    expect((await send(f, (agentId, opts) => heartbeat.wakeup(agentId, opts))).status).toBe(200);
    const [wake] = await sendWakes(f);
    expect(wake?.runId).toBeTruthy();
    const at = new Date();
    // As the executor settles that run when the trust step refuses it.
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed", error: MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL,
      startedAt: at, finishedAt: at, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } })
      .where(eq(heartbeatRuns.id, wake!.runId!));
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: at }).where(eq(agentWakeupRequests.id, wake!.id));

    expect((await sweep(f)).escalated).toBe(1);
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue?.status).toBe("blocked");
    const active = (await boundaryActions(f.issueId)).filter(action => action.status === "active");
    expect(active).toEqual([expect.objectContaining({ evidence: expect.objectContaining({ latestRunId: wake!.runId }) })]);
    expect(await boundaryNotices(f.issueId)).toHaveLength(2);
  });

  it("leaves the action open when the stage is blocked again before Send for review resolves it", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    const recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup });
    // The reviewer's run is refused and the stage blocked again after its wake
    // was queued and before the route resolves the action.
    const response = await send(f, async (agentId, opts) => {
      const run = await heartbeat.wakeup(agentId, opts);
      const at = new Date();
      const [refused] = await db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed",
        error: MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL, startedAt: at, finishedAt: at,
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } })
        .where(eq(heartbeatRuns.id, run!.id)).returning();
      const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      await recovery.escalateStrandedAssignedIssue({ issue: current!, previousStatus: "in_review", latestRun: refused!,
        notice: buildExecutionReviewParticipantBoundaryNoticeSeed(), recoveryCause: "execution_review_participant_recovery" });
      return run;
    });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue?.status).toBe("blocked");
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "active" })]);
    expect(await cardAction(f)).toMatchObject({ id: f.action.id });
  });

  it("keeps the recovery open and offered when the reviewer wake is not queued, and a later Send asks once", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    // The wake is skipped (as an issue-state guard mismatch writes it): not queued.
    const skipped = await send(f, async (agentId, opts) => {
      await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId, source: opts.source ?? "assignment",
        reason: "issue_state_guard_mismatch", status: "skipped", idempotencyKey: opts.idempotencyKey ?? null,
        payload: opts.payload ?? null, finishedAt: new Date() });
      return null;
    });
    expect(skipped.status).toBe(409);
    expect(skipped.body.details).toMatchObject({ code: "recovery_review_participant_dispatch_not_queued", recoveryActionId: f.action.id });
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue?.status).toBe("in_review");
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "active" })]);
    expect((await sweep(f)).escalated).toBe(0);
    expect(await cardAction(f)).toMatchObject({ id: f.action.id });
    expect(await reviewerRuns(f)).toEqual([]);

    // Send again: the skipped wake does not hold it back.
    expect((await send(f, (agentId, opts) => heartbeat.wakeup(agentId, opts))).status).toBe(200);
    expect((await sendWakes(f)).map(wake => wake.status).sort()).toEqual(["queued", "skipped"]);
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved", outcome: "restored" })]);
    expect(await cardAction(f)).toBeNull();
  });

  it("asks the reviewer once for two Send for review clicks at the same time", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    const wake: Wake = (agentId, opts) => heartbeat.wakeup(agentId, opts);
    const responses = await Promise.all([send(f, wake), send(f, wake)]);
    expect(responses.map(response => response.status)).toEqual([200, 200]);
    expect((await sendWakes(f)).filter(row => row.status !== "skipped")).toHaveLength(1);
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved" })]);
  });

  it("replays Send for review once a reviewer run already took the stage over", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    // Another path (a task Retry, say) already runs the reviewer on this task,
    // so the recovery sweep ends the action as restored by that run.
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.reviewer.id, issueId: f.issueId,
      invocationSource: "on_demand", triggerDetail: "manual", status: "running", startedAt: new Date(),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "task_retry" } });
    await recoveryService(db, { enqueueWakeup: heartbeat.wakeup }).reconcileActiveRecoveryActions({ companyId: f.companyId });
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved" })]);

    const response = await send(f, (agentId, opts) => heartbeat.wakeup(agentId, opts));
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await sendWakes(f)).toEqual([]);
    expect(await reviewerRuns(f)).toHaveLength(1);
  });
});

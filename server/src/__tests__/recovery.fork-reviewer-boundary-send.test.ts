// test-budget:allow-standalone-db: fork-only caught RED; the owning suite (issue-recovery-actions.test.ts) is an upstream file that fork cases may not extend
// Fork-only: a review stage blocked because its low-trust reviewer has no boundary. A person sets the boundary and
// chooses Send for review. The route restores in_review, keeps the recovery action open until the reviewer's stage
// wake is admitted, then resolves it. The stranded check that the restore's own commit hints can run in between; it
// must not block the stage again on the refusal the person just answered.
import { randomUUID } from "node:crypto";
import express, { type Request } from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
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
  /** As the executor settles a run the trust step refused. */
  const refuseRun = async (runId: string) => {
    const at = new Date();
    const [refused] = await db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed",
      error: MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL, startedAt: at, finishedAt: at,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } })
      .where(eq(heartbeatRuns.id, runId)).returning();
    return refused!;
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
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 1 });
    // The next pass leaves the queued review alone.
    expect((await sweep(f)).escalated).toBe(0);
    expect((await reviewerRuns(f)).map(run => run.id)).toEqual([wake!.runId]);
  });

  it("blocks again when the reviewer refuses the Send's wake, with the remedy offered for the same stage", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    // No boundary is set, so the reviewer refuses the Send's own wake at setup.
    expect((await send(f, realWake)).status).toBe(200);
    const [wake] = await sendWakes(f);
    expect(wake?.runId).toBeTruthy();
    await refuseRun(wake!.runId!);
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, wake!.id));

    expect((await sweep(f)).escalated).toBe(1);
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue?.status).toBe("blocked");
    const [next, ...others] = (await boundaryActions(f.issueId)).filter(action => action.status === "active");
    expect(others).toEqual([]);
    expect(next).toMatchObject({ evidence: expect.objectContaining({ latestRunId: wake!.runId }),
      fingerprint: expect.stringMatching(`:missing_low_trust_boundary:${f.stageId}$`) });
    expect(await boundaryNotices(f.issueId)).toHaveLength(2);
    // The page offers Send for review on that action, and it asks the reviewer.
    expect(await cardAction(f)).toMatchObject({ id: next!.id });
    await setBoundary(f.reviewer.id, f.projectId);
    expect((await send(f, realWake, next!.id)).status).toBe(200);
    const [second] = await sendWakes(f, next!.id);
    expect(second).toMatchObject({ status: "queued" });
    expect((await reviewerRuns(f)).map(run => run.id).sort()).toEqual([wake!.runId, second!.runId].sort());
  });

  it("leaves the action open when the stage is blocked again before Send resolves it, and the next Send starts a new run", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    const recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup });
    // The reviewer's run is refused and the stage blocked again after its wake
    // was admitted and before the route resolves the action. The wake row is
    // left queued: a receipt whose run has ended.
    let refusedRunId = "";
    const response = await send(f, async (agentId, opts) => {
      const run = await heartbeat.wakeup(agentId, opts);
      const refused = await refuseRun(run!.id);
      refusedRunId = refused.id;
      const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      await recovery.escalateStrandedAssignedIssue({ issue: current!, previousStatus: "in_review", latestRun: refused,
        notice: buildExecutionReviewParticipantBoundaryNoticeSeed(), recoveryCause: "execution_review_participant_recovery" });
      return run;
    });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(issue?.status).toBe("blocked");
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "active",
      evidence: expect.objectContaining({ latestRunId: refusedRunId }) })]);
    expect(await cardAction(f)).toMatchObject({ id: f.action.id });
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 0 });

    // The ended run's receipt does not answer the next Send: a new run asks the reviewer.
    await setBoundary(f.reviewer.id, f.projectId);
    expect((await send(f, realWake)).status).toBe(200);
    const live = (await sendWakes(f)).filter(wake => wake.runId !== refusedRunId);
    expect(live).toEqual([expect.objectContaining({ status: "queued" })]);
    expect((await reviewerRuns(f)).map(run => run.id).sort()).toEqual([refusedRunId, live[0]!.runId].sort());
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved", outcome: "restored" })]);
    expect(await sendActivity(f)).toEqual({ restores: 2, resolutions: 1 });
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
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 0 });
    expect((await sweep(f)).escalated).toBe(0);
    expect(await cardAction(f)).toMatchObject({ id: f.action.id });
    expect(await reviewerRuns(f)).toEqual([]);

    // Send again: the skipped wake does not hold it back.
    expect((await send(f, realWake)).status).toBe(200);
    expect((await sendWakes(f)).map(wake => wake.status).sort()).toEqual(["queued", "skipped"]);
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved", outcome: "restored" })]);
    expect(await cardAction(f)).toBeNull();
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 1 });
  });

  it("asks the reviewer once for two Send for review clicks at the same time", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    const responses = await Promise.all([send(f, realWake), send(f, realWake)]);
    expect(responses.map(response => response.status)).toEqual([200, 200]);
    expect((await sendWakes(f)).filter(row => row.status !== "skipped")).toHaveLength(1);
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved" })]);
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 1 });
  });

  it("replays a late second click after the first click's reviewer run has ended", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    // The second click restores first and reaches the reviewer wake only after
    // the first click asked, resolved, and its run ended.
    let releaseLate: () => void = () => {};
    const lateMayWake = new Promise<void>(resolve => { releaseLate = resolve; });
    let lateWakeReached: () => void = () => {};
    const lateAtWake = new Promise<void>(resolve => { lateWakeReached = resolve; });
    const late = send(f, async (agentId, opts) => { lateWakeReached(); await lateMayWake; return heartbeat.wakeup(agentId, opts); })
      .then(response => response);
    await lateAtWake;
    const first = await send(f, realWake);
    expect(first.status, JSON.stringify(first.body)).toBe(200);
    const [wake] = await sendWakes(f);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, wake!.runId!));
    await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, wake!.id));
    releaseLate();
    const second = await late;
    expect(second.status, JSON.stringify(second.body)).toBe(200);
    expect(second.body.recoveryAction).toMatchObject({ id: f.action.id, status: "resolved" });
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect((await sendWakes(f)).filter(row => row.status !== "skipped")).toHaveLength(1);
    expect(await sendActivity(f)).toEqual({ restores: 1, resolutions: 1 });
  });

  it("gives a reviewer that is already running a turn on the task one distinct Send wake, not a merge into that turn", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    // The reviewer is running a turn on this task (started elsewhere) and holds its execution.
    const [busy] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.reviewer.id, issueId: f.issueId,
      invocationSource: "on_demand", triggerDetail: "manual", status: "running", startedAt: new Date(),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "task_retry" } }).returning();
    await db.update(issues).set({ executionRunId: busy!.id, executionAgentNameKey: "reviewer", executionLockedAt: new Date() })
      .where(eq(issues.id, f.issueId));

    const response = await send(f, realWake);
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const [wake, ...extra] = await sendWakes(f);
    expect(extra).toEqual([]);
    expect(wake!.status).not.toBe("coalesced");
    expect(wake!.runId).not.toBe(busy!.id);
    const [running] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, busy!.id));
    expect(running!.contextSnapshot).not.toHaveProperty("recoveryActionId");
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved" })]);
  });

  it("leaves the action for a second Send when the reviewer refused the first again and the second restored it before the first resolves", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    const recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup });
    let releaseSecond: () => void = () => {};
    const secondMayWake = new Promise<void>(resolve => { releaseSecond = resolve; });
    let second: Promise<request.Response> | null = null;
    let refusedRunId = "";
    // Send A's wake is refused and the stage blocked again on the same action;
    // Send B restores it and stops before its wake; only then does A resolve.
    const first = await send(f, async (agentId, opts) => {
      const run = await heartbeat.wakeup(agentId, opts);
      const refused = await refuseRun(run!.id);
      refusedRunId = refused.id;
      await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() })
        .where(eq(agentWakeupRequests.runId, refused.id));
      const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      await recovery.escalateStrandedAssignedIssue({ issue: current!, previousStatus: "in_review", latestRun: refused,
        notice: buildExecutionReviewParticipantBoundaryNoticeSeed(), recoveryCause: "execution_review_participant_recovery" });
      await setBoundary(f.reviewer.id, f.projectId);
      let secondAtWake: () => void = () => {};
      const reached = new Promise<void>(resolve => { secondAtWake = resolve; });
      second = send(f, async (agentId2, opts2) => { secondAtWake(); await secondMayWake; return heartbeat.wakeup(agentId2, opts2); })
        .then(response => response);
      await reached;
      return run;
    });
    expect(first.status, JSON.stringify(first.body)).toBe(200);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "active",
      evidence: expect.objectContaining({ latestRunId: refusedRunId }) })]);
    releaseSecond();
    const answered = await second!;
    expect(answered.status, JSON.stringify(answered.body)).toBe(200);
    const asked = (await reviewerRuns(f)).filter(run => run.id !== refusedRunId);
    expect(asked).toEqual([expect.objectContaining({ status: "queued" })]);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved", outcome: "restored" })]);
    expect(await sendActivity(f)).toEqual({ restores: 2, resolutions: 1 });
  });

  it("counts a wake that admission saved and that was promoted before the route looked as asked", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    // Admission answers with no run (a wake saved behind the reviewer's turn),
    // and that wake has its own queued run by the time the route looks.
    const response = await send(f, async (agentId, opts) => { await heartbeat.wakeup(agentId, opts); return null; });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await reviewerRuns(f)).toHaveLength(1);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved" })]);
  });

  it("asks again for a new attempt of the same stage instead of replaying the earlier attempt's run", async () => {
    startTaskDrain();
    const f = await blockedForBoundary();
    await setBoundary(f.reviewer.id, f.projectId);
    // The stage is entered again (a new attempt) after Send A's wake was
    // admitted and before A resolves: A's run asks for the earlier attempt.
    const first = await send(f, async (agentId, opts) => {
      const run = await heartbeat.wakeup(agentId, opts);
      const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      await db.update(issues).set({ executionState: { ...(current!.executionState as Record<string, unknown>),
        currentStageAttemptId: randomUUID() } }).where(eq(issues.id, f.issueId));
      return run;
    });
    expect(first.status, JSON.stringify(first.body)).toBe(200);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "active" })]);
    const [earlier] = await reviewerRuns(f);

    const [{ executionState: entered }] = await db.select({ executionState: issues.executionState }).from(issues)
      .where(eq(issues.id, f.issueId));
    expect((await send(f, realWake)).status).toBe(200);
    // A separate ask for the new attempt, waiting behind the earlier attempt's
    // queued run, not that run answering for it.
    const asks = (await sendWakes(f)).filter(wake => wake.runId !== earlier!.id);
    expect(asks).toEqual([expect.objectContaining({ status: "deferred_issue_execution",
      payload: expect.objectContaining({ stageAttemptId: (entered as { currentStageAttemptId?: string }).currentStageAttemptId }) })]);
    expect((await reviewerRuns(f)).map(run => run.id)).toEqual([earlier!.id]);
    expect(await boundaryActions(f.issueId)).toEqual([expect.objectContaining({ id: f.action.id, status: "resolved" })]);
  });
});

import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { settleCompletedTurnCleanupHolds } from "../services/native-runtime/completed-turn-cleanup-hold-settlement.js";
import { stopQueuedRun } from "../services/person-stop-before-turn.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { buildIssueBlockersResolvedWakeIdempotencyKey, settledDependencyDecision } from "../services/issue-dependency-wakeups.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { setupDeferredReceiptSuite } from "./helpers/deferred-execution-receipt-harness.js";

describe("a dependency wake saved behind a native recovery hold", () => {
  const ctx = setupDeferredReceiptSuite();
  // Observe the exact queue handoff, without starting unrelated follow-up turns.
  beforeAll(() => closeProcessRunAdmission());
  afterAll(() => resetProcessRunAdmissionForTests());

  async function seed(options: { missing?: boolean; active?: "scheduled" | "complete"; person?: boolean; stop?: boolean; blocked?: boolean } = {}) {
    const { companyId, issue, source, agent, actorId } = await ctx.fixture();
    const { db } = ctx;
    const issueId = issue.id, runId = source.id, agentId = agent.id;
    const startedAt = new Date(Date.now() - 60_000);
    await db.update(heartbeatRuns).set({ status: "queued", errorCode: null, resultJson: null,
      createdAt: startedAt, finishedAt: null }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: options.blocked ? "blocked" : "in_progress", executionRunId: runId }).where(eq(issues.id, issueId));
    const [blocker] = await db.insert(issues).values({ companyId, title: "Completed dependency", status: "done", completedAt: new Date() }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: issueId, type: "blocks" });
    if (!options.person) {
      // The run owns the task before its release creates a hold. No hold id exists to save on this wake.
      await ctx.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
        allowRunCoalescing: false, requestedByActorType: "system", payload: { issueId, resolvedBlockerIssueId: blocker.id },
        idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blocker.id }),
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_blockers_resolved", resolvedBlockerIssueId: blocker.id } });
    }
    if (options.stop) {
      const [queued] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      // Simulate the queue claim winning the race with the board Stop. The actual Stop
      // writer must fence the starting run before it fails and leaves its hold.
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt })
        .where(eq(heartbeatRuns.id, runId));
      await stopQueuedRun(db, queued, { pressedAt: new Date().toISOString(), userId: actorId });
      const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(stopped.resultJson?.personStop).toBeDefined();
    }
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    // Use the receipt's PostgreSQL clock, not the harness's simulated timer.
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, runtimeModeResolvedAt: startedAt,
      status: options.missing ? "cancelled" : "failed", errorCode: options.missing ? "cancelled" : "adapter_failed",
      startedAt, finishedAt: sql`clock_timestamp()` }).where(eq(heartbeatRuns.id, runId));
    const cause = "native_continuation_requires_reconciliation";
    if (!options.missing) await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId,
      phase: "terminal_failure", failureCode: cause, recoveryState: "blocked" });
    const systemRecovery = options.active === "scheduled" ? { ...createSystemRecovery(runId), nextAttemptAt: Date.now() + 60_000 }
      : { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects", attempts: 1 };
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: options.active ? "active" : "resolved", ownerType: "system", returnOwnerAgentId: agentId, cause,
      fingerprint: `native-continuation:${runId}`, nextAction: "Recover the stopped run.",
      ...(!options.active ? { outcome: "restored", resolvedAt: new Date() } : {}), evidence: { runId, systemRecovery },
    }).returning();
    if (options.person) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: actorId, body: "Continue the report." }).returning();
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: actorId, status: "deferred_issue_execution", payload: { issueId, commentId: comment.id,
          _paperclipWakeContext: { issueId, wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] },
          executionWait: { reason: "execution_recovery", recoveryActionId: hold.id } } });
    }
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    if (!options.person) {
      expect(wake.payload?._paperclipWakeContext).toMatchObject({ wakeReason: "issue_blockers_resolved" });
      expect(wake.payload?.executionWait).toBeUndefined();
    }
    const pass = () => ctx.heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wake.id, onError: error => { throw error; } });
    const runs = () => db.select({ wake: heartbeatRuns.wakeupRequestId, status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId)));
    const receipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)))[0];
    return { companyId, issueId, runId, agentId, actorId, wake, hold, runs, pass, receipt };
  }

  it.each(["terminal failure", "missing finalization", "dependency only"])("promotes once after a resolved hold: %s", async scenario => {
    const f = await seed({ missing: scenario === "missing finalization", blocked: scenario === "dependency only" });
    expect(await getExecutionBlocker(ctx.db, f.companyId, f.issueId)).toBeNull();
    await Promise.all([f.pass(), f.pass()]);
    await f.pass();
    expect(await f.runs()).toMatchObject([{ wake: f.wake.id, status: "queued", context: { wakeReason: "issue_blockers_resolved" } }]);
    expect((await f.receipt()).runId).not.toBeNull();
  });

  it.each(["issue column", "taskId", "native column", "snapshot"])(
    "recovers the saved wake once after a restart cleared the execution lock: %s", async binding => {
      const { db } = ctx;
      const { companyId, issue, source, agent } = await ctx.fixture();
      const issueId = issue.id;
      const native = binding === "native column";
      await db.update(heartbeatRuns).set({ status: "queued", errorCode: null, finishedAt: null, resultJson: null,
        contextSnapshot: binding === "snapshot" ? { issueId } : binding === "taskId" ? { taskId: issueId } : null,
        issueId: binding === "issue column" ? issueId : null, nativeIssueId: native ? issueId : null,
        runtimeMode: native ? "native" : "legacy" }).where(eq(heartbeatRuns.id, source.id));
      await db.update(issues).set({ status: "blocked", executionRunId: source.id }).where(eq(issues.id, issueId));
      const [blocker] = await db.insert(issues).values({ companyId, title: "Prerequisite", status: "done", completedAt: new Date() }).returning();
      await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: issueId, type: "blocks" });
      await ctx.heartbeat.wakeup(agent.id, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
        allowRunCoalescing: false, requestedByActorType: "system", payload: { issueId, resolvedBlockerIssueId: blocker.id },
        idempotencyKey: buildIssueBlockersResolvedWakeIdempotencyKey({ dependentIssueId: issueId, resolvedBlockerIssueId: blocker.id }),
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_blockers_resolved", resolvedBlockerIssueId: blocker.id } });
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
      expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { dependencyWait: { runId: source.id } } });
      // The terminal write survived. The release did not, and the stale locks were cleared.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: sql`clock_timestamp()` }).where(eq(heartbeatRuns.id, source.id));
      if (native) await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: source.id, phase: "committed" });
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
      const recovered = heartbeatService(db);
      const onError = (error: unknown) => { throw error; };
      await recovered.resumeDeferredExecutionReceipts({ companyId, onError });
      await recovered.resumeDeferredExecutionReceipts({ companyId, requestId: wake.id, onError });
      const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
      expect(saved).toMatchObject({ status: "queued", runId: expect.any(String) });
      resetProcessRunAdmissionForTests();
      try {
        await recovered.resumeQueuedRunsForAgent(companyId, agent.id);
        await recovered.drainActiveRunExecutions();
      } finally { closeProcessRunAdmission(); }
      const delivered = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, output: heartbeatRuns.stdoutExcerpt })
        .from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wake.id));
      expect(delivered).toEqual([{ id: saved.runId, status: "succeeded", output: expect.stringContaining("receipt-proof") }]);
    }, 30_000,
  );

  it.each(["settled", "Stop", "unfinished", "live successor", "later terminal run", "other task"])(
    "checks the native owner's binding after restart: %s", async scenario => {
      const { db } = ctx;
      const f = await seed({ stop: scenario === "Stop" });
      const successorCase = ["live successor", "later terminal run", "other task"].includes(scenario);
      if (!successorCase) {
        await db.update(heartbeatRuns).set({ contextSnapshot: null }).where(eq(heartbeatRuns.id, f.runId));
      }
      if (scenario === "unfinished") await db.update(nativeRunFinalizations).set({ phase: "retryable_failure" })
        .where(eq(nativeRunFinalizations.runId, f.runId));
      if (successorCase) {
        const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Other task" }).returning();
        const own = scenario !== "other task";
        const [successor] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
          issueId: own ? f.issueId : other.id, contextSnapshot: null,
          ...(scenario === "later terminal run" ? { status: "succeeded", finishedAt: new Date() } : { status: "queued" }),
        }).returning();
        if (!own) await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId } })
          .where(eq(heartbeatRuns.id, successor.id));
      }
      await f.pass();
      await f.pass();
      const turns = (await f.runs()).filter(run => run.wake === f.wake.id);
      if (scenario === "settled" || scenario === "other task") {
        expect(turns).toMatchObject([{ status: "queued", context: { wakeReason: "issue_blockers_resolved" } }]);
      } else {
        expect(turns).toEqual([]);
        expect(await f.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      }
    },
  );

  it.each(["scheduled", "complete"] as const)("keeps an active reconciliation hold in charge when its file save is %s", async active => {
    const f = await seed({ active });
    expect((await getExecutionBlocker(ctx.db, f.companyId, f.issueId))?.recoveryActionId).toBe(f.hold.id);
    await f.pass();
    expect(await f.runs()).toEqual([]);
    expect(await f.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it.each(["Stop", "different run", "ambiguous history", "earlier receipt", "unfinished", "cleanup"])("keeps a wake parked: %s", async reason => {
    const f = await seed({ stop: reason === "Stop" });
    if (reason === "different run" || reason === "ambiguous history") {
      const [other] = await ctx.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
        contextSnapshot: { issueId: f.issueId }, runtimeMode: "native", nativeIssueId: f.issueId, status: "failed",
        createdAt: new Date(f.wake.requestedAt.getTime() - (reason === "ambiguous history" ? 120_000 : 30_000)),
        finishedAt: sql`clock_timestamp()` }).returning();
      await ctx.db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: other.id, phase: "terminal_failure" });
      if (reason === "ambiguous history") await ctx.db.update(agentWakeupRequests)
        .set({ payload: sql`${agentWakeupRequests.payload} - 'dependencyWait'` }).where(eq(agentWakeupRequests.id, f.wake.id));
      else await ctx.db.update(issueRecoveryActions).set({ evidence: { runId: other.id } }).where(eq(issueRecoveryActions.id, f.hold.id));
    }
    if (reason === "earlier receipt") await ctx.db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.id, f.wake.id));
    if (reason === "unfinished") await ctx.db.update(nativeRunFinalizations).set({ phase: "retryable_failure" }).where(eq(nativeRunFinalizations.runId, f.runId));
    if (reason === "cleanup") await ctx.db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId,
      heartbeatRunId: f.runId, provider: "local", status: "active" });
    const before = await f.runs();
    await f.pass();
    expect(await f.runs()).toEqual(before);
    expect(await f.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it("releases older unstamped input with one possible source", async () => {
    const f = await seed();
    await ctx.db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} - 'dependencyWait'` })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    await f.pass();
    expect(await f.runs()).toMatchObject([{ wake: f.wake.id, status: "queued" }]);
  });

  it.each(["version", "not owned", "legacy block", "recovery dependency"])("checks the current block before release: %s", async change => {
    const f = await seed({ blocked: change === "version" || change === "not owned" });
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(f.wake.payload?.dependencyWait).toEqual({ runId: f.runId, statusVersion: task.statusVersion, lastStatusDecisionId: task.lastStatusDecisionId });
    if (change === "version") await issueService(ctx.db).update(f.issueId, { status: "blocked", actorUserId: f.actorId });
    if (change === "legacy block") {
      await ctx.db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} - 'dependencyWait'` })
        .where(eq(agentWakeupRequests.id, f.wake.id));
      await ctx.db.update(issues).set({ status: "blocked", blockedTransitionAt: sql`clock_timestamp()` }).where(eq(issues.id, f.issueId));
    }
    if (change === "not owned" || change === "recovery dependency") {
      const [blocked] = await ctx.db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId)).returning();
      await ctx.db.update(issueRecoveryActions).set({ evidence: { ...f.hold.evidence,
        nativeFailureBlock: { runId: f.runId, statusVersion: blocked.statusVersion },
        completedTurnCleanupSettlement: { runId: f.runId, blockedStatus: change === "not owned" ? "not_owned" : "dependency_wait" },
      } }).where(eq(issueRecoveryActions.id, f.hold.id));
    }
    await f.pass();
    if (change === "recovery dependency") expect(await f.runs()).toMatchObject([{ wake: f.wake.id, status: "queued" }]);
    else {
      expect(await f.runs()).toEqual([]);
      expect(await f.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    }
  });

  it.each(["stamped", "legacy", "sibling"])("keeps the board's same-status recovery decision: %s", async scenario => {
    const f = await seed({ blocked: true, active: "complete" });
    const { db } = ctx;
    if (scenario === "legacy") await db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} - 'dependencyWait'` })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    if (scenario === "sibling") await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", cause: f.hold.cause, fingerprint: `restored:${f.runId}`, status: "resolved", outcome: "restored",
      resolvedAt: new Date(), ownerType: "system", nextAction: "Files saved.", evidence: { runId: f.runId } });
    await db.update(issueRecoveryActions).set({ ownerType: "board", evidence: scenario === "sibling"
      ? { sourceRunId: f.runId } : { runId: f.runId } }).where(eq(issueRecoveryActions.id, f.hold.id));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: f.actorId }; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const result = await request(app).post(`/api/issues/${f.issueId}/recovery-actions/resolve`).send({ actionId: f.hold.id,
      outcome: "blocked", sourceIssueStatus: "blocked", resolutionNote: "Wait for board sign-off." }).expect(200);
    expect(result.body.recoveryAction).toMatchObject({ status: "resolved", outcome: "blocked", resolutionNote: "Wait for board sign-off." });
    expect(result.body.issue.status).toBe("blocked");
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    await f.pass();
    await f.pass();
    expect(await f.runs()).toEqual([]);
    expect(await f.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  const descriptor = { owner: "board" as const, action: "Wait for board sign-off" };
  it("does not undo a board block that cleanup settlement deliberately kept", async () => {
    const f = await seed();
    const { db } = ctx;
    const { companyId, issueId, runId } = f;
    await db.update(heartbeatRuns).set({ errorCode: "native_session_cleanup_quarantined", runnerProfileJson: {
      sessionCheckpoint: { identity: { runId }, activeTurnId: null, terminal: { turnTerminalState: "completed" } },
    } }).where(eq(heartbeatRuns.id, runId));
    const [blocked] = await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date() }).where(eq(issues.id, issueId)).returning();
    await db.update(issueRecoveryActions).set({ cause: "native_session_cleanup_quarantined", outcome: "blocked", ownerType: "board",
      evidence: { runId, nativeFailureBlock: { runId, statusVersion: blocked.statusVersion },
        automaticRecovery: { runId, policy: "preserve_without_replay_v1", replay: "blocked", actionOutcome: "unknown" } },
    }).where(eq(issueRecoveryActions.id, f.hold.id));
    await issueService(db).update(issueId, { status: "blocked", unblockDescriptor: descriptor, actorUserId: f.actorId });
    await settleCompletedTurnCleanupHolds(db, { companyId, issueId, runId, recordId: runId, owner: { kind: "none" }, updatedAt: null },
      { now: new Date(), proof: { verdict: "gone", reason: "controller_stopped" } });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.hold.id));
    expect(hold.evidence.completedTurnCleanupSettlement).toMatchObject({ blockedStatus: "not_owned" });
    await f.pass();
    expect(await f.runs()).toEqual([]);
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]).toMatchObject({ status: "blocked", unblockDescriptor: descriptor });
  });

  it.each(["before claim", "before checkout", "before dispatch", "unchanged", "redispatch", "reblocked on redispatch", "lost checkout"])("checks the task decision: %s", async point => {
    const f = await seed({ blocked: true });
    await f.pass();
    expect(await f.runs()).toHaveLength(1);
    const block = () => issueService(ctx.db).update(f.issueId, { status: "blocked", unblockDescriptor: descriptor, actorUserId: f.actorId });
    if (point === "before claim") await block();
    const heartbeat = heartbeatService(ctx.db, {
      beforeRunAttempt: async id => {
        if (point === "before checkout") await block();
        if (!point.includes("redispatch") && point !== "lost checkout") return;
        // A worker can yield the run after it has already checked out the task.
        const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
        const state = settledDependencyDecision(run)!;
        const first = await issueService(ctx.db).checkout(f.issueId, f.agentId, [state.status], id,
          { companyId: f.companyId, continuationState: state });
        expect(first).toMatchObject({ status: "in_progress", statusVersion: state.statusVersion + 1, checkoutRunId: id, executionRunId: id });
        if (point === "reblocked on redispatch") await block();
        if (point === "lost checkout") await ctx.db.update(issues).set({ checkoutRunId: null }).where(eq(issues.id, f.issueId));
      },
      beforeResolvedInteractionContinuationDispatchCheck: async () => { if (point === "before dispatch") await block(); },
    });
    resetProcessRunAdmissionForTests();
    try {
      await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await heartbeat.drainActiveRunExecutions();
    } finally { closeProcessRunAdmission(); }
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const turns = (await f.runs()).filter(r => r.wake === f.wake.id);
    if (point === "unchanged" || point === "redispatch") expect(turns.map(r => r.status)).toEqual(["succeeded"]);
    else if (point === "lost checkout") expect(turns.map(r => r.status)).toEqual(["cancelled"]);
    else {
      expect.soft(task).toMatchObject({ status: "blocked", unblockDescriptor: descriptor });
      expect(turns.map(r => r.status)).toEqual(["cancelled"]);
    }
  });

  it.each(["done", "cancelled"])("does not start a task closed as %s", async status => {
    const f = await seed();
    await ctx.db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    await f.pass();
    expect(await f.runs()).toEqual([]);
  });

  it("leaves a person's saved comment to the resolved-hold resumer", async () => {
    const f = await seed({ person: true });
    await f.pass();
    await f.pass();
    expect(await f.runs()).toMatchObject([{ context: { wakeCommentId: f.wake.payload?.commentId } }]);
    expect((await f.receipt()).status).not.toBe("deferred_issue_execution");
  });
});

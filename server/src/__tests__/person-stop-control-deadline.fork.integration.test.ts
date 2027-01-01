// Ours (fork). A person's run-only Stop that nobody acknowledged until the 60 s control deadline ended the run. Nobody knows what the
// start did, so the task goes to Blocked with a card, and nothing starts by itself, also not what somebody wrote in the meantime.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { claimNativeRestartRecoveries, currentNativeControllerIdentity } from "../services/native-runtime/native-restart-recovery.js";
import { registerNativeRunnerCheckpoint } from "../services/native-runtime/native-runner-checkpoint.js";
import { isClaimedNativeStopRecovery } from "../services/native-runtime/native-cancellation-request.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { remotePreparedWorkspace } from "./helpers/native-restart.js";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, environments,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "../services/execution-control-deadline.js";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";

type StopCase = {
  actor: "user" | "agent" | "system";
  events?: Array<{ eventType: string; runnerSourced?: boolean }>;
  /** Changes to the saved Stop record. */
  intent?: Record<string, unknown>;
  result?: Record<string, unknown>;
  audited?: boolean;
};

describeAttentionEmbeddedPostgres("a person's unacknowledged Stop when the control deadline ends the run", () => {
  const h = createAttentionServiceHarness();

  async function seed(options: StopCase, now = new Date()) {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany(`S${randomUUID().slice(0, 5).toUpperCase()}`);
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } })
      .where(eq(agents.id, workerId));
    const presser = randomUUID(), manager = randomUUID();
    for (const [id, name] of [[presser, "Presser"], [manager, "Manager"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    const startedAt = new Date(now.getTime() - 10_000);
    const issueId = await h.insertIssue({ companyId, createdAt: startedAt, identifier: `STP-${randomUUID().slice(0, 6)}`, title: "Stopped task",
      status: "in_progress", assigneeAgentId: workerId, responsibleUserId: presser });
    const runId = randomUUID(), intentAuditId = randomUUID();
    const actor = options.actor;
    const cancelledBy = actor === "user" ? { cancelledByActorType: "user", cancelledByUserId: presser }
      : actor === "agent" ? { cancelledByActorType: "agent", cancelledByAgentId: manager } : {};
    const cancellation = actor === "user" ? requestedRunCancellation(cancelledBy, "Cancelled by a user")
      : actor === "agent" ? requestedRunCancellation(cancelledBy, "Cancelled by a manager")
      : { source: "control_plane" as const, expected: true, initiator: { type: "system" as const }, reason: "Cancelled", recordedAt: startedAt.toISOString() };
    const resultJson = {
      ...cancelledBy,
      cancellation: { ...cancellation, recordedAt: startedAt.toISOString() },
      startupCancellation: { requestedAt: startedAt.toISOString(), errorCode: "cancelled", beforeNativeSelection: false },
      executionCancellation: { state: "requested", requestedAt: startedAt.toISOString() },
      nativeCancellation: {
        schema: "paperclip.native-cancellation.v1", intentId: `native-cancellation:${randomUUID()}`, intentAuditId,
        companyId, runId, issueId, scope: "run", reasonCode: "cancellation_run_only", effects: ["release_run_resources"],
        dispatchState: "pending", dispatched: false, decisionId: null, recordedAt: startedAt.toISOString(),
        ...options.intent,
      },
      ...options.result,
    };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", errorCode: null, error: null,
      createdAt: startedAt, startedAt, finishedAt: null, responsibleUserId: presser, runnerInstanceId: randomUUID(),
      nextEventSeq: (options.events?.length ?? 0) + 1, contextSnapshot: { issueId }, resultJson,
      executionControlDeadlineAt: new Date(now.getTime() - 1_000) });
    if (options.audited !== false) await db.insert(activityLog).values({ id: intentAuditId, companyId, runId, agentId: workerId,
      actorType: "system", actorId: "native-session-cancellation", action: "native.cancellation_intent_recorded",
      entityType: "heartbeat_run", entityId: runId, details: { scope: "run", reasonCode: "cancellation_run_only" } });
    if (options.events?.length) {
      await db.insert(heartbeatRunEvents).values(options.events.map((event, index) => ({
        companyId, runId, agentId: workerId, seq: index + 1, stream: "system", level: "info",
        eventType: event.eventType,
        ...(event.runnerSourced ? { sourceEventId: `source:${runId}:${index}` } : {}),
      })));
    }
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 1, controllerGeneration: 1 });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, workerId, presser, manager, issueId, runId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function snapshot(f: Fixture) {
    const { db } = h;
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const cards = (await attentionService(db).list(f.companyId, { userId: f.presser, view: "mine" })).items
      .filter(item => item.subject.id === f.issueId);
    return {
      runStatus: run?.status,
      errorCode: run?.errorCode,
      status: issue?.status,
      activeHolds: holds.filter(row => ["active", "escalated"].includes(row.status))
        .map(row => ({ status: row.status, ownerType: row.ownerType, cause: row.cause })),
      holds: holds.map(row => ({ status: row.status, outcome: row.outcome, ownerType: row.ownerType, cause: row.cause })),
      cards: cards.map(item => ({ sourceKind: item.sourceKind, audience: item.audience })),
    };
  }

  // Startup failed after Stop. No local PID, no deadline, just the same run's due retry.
  async function stoppedRetry() {
    const { db } = h;
    const f = await seed({ actor: "user" });
    const ofRun = eq(heartbeatRuns.id, f.runId), ofOwner = eq(nativeRunFinalizations.runId, f.runId);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "native_start_failed", error: "Start failed", executionControlDeadlineAt: null }).where(ofRun);
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", nextAttemptAt: new Date() }).where(ofOwner);
    const owner = async () => (await db.select().from(nativeRunFinalizations).where(ofOwner))[0]!;
    const run = async () => (await db.select().from(heartbeatRuns).where(ofRun))[0]!;
    const holder = async () => (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.executionRunId;
    const retry = async (now = new Date()) => {
      expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "successor", runIds: [f.runId], now })).toEqual([]);
      await reconcileAbandonedExecutionControl(db, now);
    };
    return { ...f, ofRun, ofOwner, owner, run, holder, retry };
  }

  it("a local stopped retry releases the task once with one block and one card", async () => {
    const f = await stoppedRetry();
    const { resultJson, error, errorCode, finishedAt } = await f.run();
    await f.retry();
    await f.retry();
    expect(await f.holder()).toBeNull();
    expect(await f.run()).toMatchObject({ resultJson, error, errorCode, finishedAt });
    expect((await f.run()).resultJson).toEqual(resultJson);
    await settleUnrecoverableExecutions(h.db, new Date());
    expect(await snapshot(f)).toMatchObject({ status: "blocked",
      holds: [{ status: "resolved", outcome: "blocked", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: f.presser } }] });
  });

  it("restart records the stopped retry decision once even if the deadline worker has not run", async () => {
    const f = await stoppedRetry();
    const restart = () => claimNativeRestartRecoveries({ db: h.db, restartKind: "hard", runIds: [f.runId] });
    const [first] = await restart();
    expect(first).toMatchObject({ kind: "blocked", reason: "native_retry_stopped" });
    expect(first).not.toHaveProperty("transitionUnchanged", true);
    expect(await restart()).toMatchObject([{ kind: "blocked", transitionUnchanged: true }]);
    await reconcileAbandonedExecutionControl(h.db);
    expect((await f.owner()).recoveryHistory).toMatchObject([{ disposition: "blocked", reason: "native_retry_stopped" }]);
    expect(await f.holder()).toBeNull();
  });

  it.each(["pending Stop", "missing audit", "issue Stop", "undispatched acknowledgement"] as const)(
    "ordinary retry leaves a saved remote Runner for its %s", async variant => {
    const { db } = h;
    const f = await stoppedRetry();
    const { companyId, issueId, runId } = f;
    const sessionId = randomUUID(), controller = await currentNativeControllerIdentity();
    const stateDirectory = await mkdtemp(join(tmpdir(), "saved-runner-"));
    const authority = new DurablePrpControlPlane({ stateDirectory, expectedRunnerVersion: "fixture",
      expectedRunnerDigest: `sha256:${"a".repeat(64)}`, identity: { runnerInstanceId: (await f.run()).runnerInstanceId!,
        environmentLeaseId: "lease", runId, normalizedSessionId: sessionId, turnId: `turn-${runId}`, itemId: `item-${runId}` } });
    try {
      const workspace = remotePreparedWorkspace();
      const result = (await f.run()).resultJson!;
      const stop = result.nativeCancellation as Record<string, unknown>;
      const change = variant === "missing audit" ? { intentAuditId: randomUUID() }
        : variant === "issue Stop" ? { scope: "issue" }
        : variant === "undispatched acknowledgement" ? { dispatchState: "acknowledged" } : {};
      await db.update(heartbeatRuns).set({ nativeSessionId: sessionId,
        resultJson: { ...result, nativeCancellation: { ...stop, ...change } }, runnerProfileJson: {
        nativeWorkspaceSync: workspace, sessionCheckpoint: {
          identity: { companyId, issueId, runId, agentId: f.workerId, sessionId }, providerSessionId: "saved-session" },
      } }).where(f.ofRun);
      await db.update(nativeRunFinalizations).set({ controllerBootId: controller.bootId, leaseOwner: "earlier",
        leaseExpiresAt: new Date(Date.now() + 60_000) }).where(f.ofOwner);
      await registerNativeRunnerCheckpoint({ db, binding: { companyId, issueId, runId }, bootId: controller.bootId, authority });
      await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(f.ofOwner);

      await f.retry();
      expect(await f.holder()).toBe(runId);
      expect(await f.owner()).toMatchObject({ phase: "retryable_failure", controlDeadlineAt: null });
      const restart = () => claimNativeRestartRecoveries({ db, controller: { ...controller, bootId: randomUUID() },
        restartKind: "hard", runIds: [runId] });
      const [claim] = await restart();
      if (variant !== "pending Stop") {
        expect(claim).toMatchObject({ kind: "awaiting_evidence", runId });
        // An older server may already have armed the deadline without remote proof.
        await db.update(nativeRunFinalizations).set({ controlDeadlineAt: new Date() }).where(f.ofOwner);
        await reconcileAbandonedExecutionControl(db);
        expect(await f.holder()).toBe(runId);
        expect(await f.owner()).toMatchObject({ phase: "retryable_failure", controlDeadlineAt: null });
        const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
        const lease = { id: workspace.leaseId, companyId, issueId, heartbeatRunId: runId, environmentId: environment!.id,
          provider: "sandbox-test", providerLeaseId: workspace.providerLeaseId };
        await db.insert(environmentLeases).values({ ...lease, status: "released", releasedAt: new Date(), cleanupStatus: "success",
          metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
        expect(await restart()).toMatchObject([{ kind: "blocked", reason: "native_retry_stopped" }]);
        await reconcileAbandonedExecutionControl(db);
        expect(await f.holder()).toBeNull();
        return;
      }
      expect(claim).toMatchObject({ kind: "reattach_remote_runner", runId });
      const owner = await f.owner();
      expect(isClaimedNativeStopRecovery(await f.run(), owner, owner.leaseOwner!)).toBe(true);
    } finally {
      await authority.stop();
      await rm(stateDirectory, { recursive: true, force: true });
    }
  });

  it.each(["retry", "deadline", "restart"])("a fast %s worker cannot end a stopped retry leased in PostgreSQL", async path => {
    const { db } = h;
    const f = await stoppedRetry();
    const now = new Date(Date.now() + 120_000);
    await db.update(nativeRunFinalizations).set({ leaseOwner: "another-controller",
      leaseExpiresAt: sql`clock_timestamp() + interval '1 minute'`,
      controlDeadlineAt: path === "deadline" ? new Date() : null }).where(f.ofOwner);
    if (path === "restart") {
      await claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [f.runId], now });
    } else if (path === "retry") {
      await f.retry(now);
    } else {
      await reconcileAbandonedExecutionControl(db, now);
    }
    expect(await f.holder()).toBe(f.runId);
    expect(await f.owner()).toMatchObject({ phase: "retryable_failure", leaseOwner: "another-controller" });
    if (path === "retry") expect((await f.owner()).controlDeadlineAt).toBeNull();
  });

  async function runCase(options: StopCase) {
    const f = await seed(options);
    await reconcileAbandonedExecutionControl(h.db);
    const afterDeadline = await snapshot(f);
    await settleUnrecoverableExecutions(h.db, new Date());
    const settled = await snapshot(f);
    return { fixture: f, afterDeadline, settled };
  }

  it("sets the task to Blocked with a card when the control deadline ends it", async () => {
    const { fixture, afterDeadline, settled } = await runCase({ actor: "user" });
    expect(afterDeadline).toMatchObject({ runStatus: "failed", errorCode: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED, status: "in_progress", cards: [],
      activeHolds: [{ status: "active", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }] });
    expect(settled).toMatchObject({ runStatus: "failed", status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: fixture.presser } }] });
  }, 60_000);

  // The card is the person's: nothing goes on before they have decided, and what waits stays saved.
  it.each([
    ["nobody", "at all"], ["the person who pressed Stop", "between two presses of Stop"], ["the person who pressed Stop", "after the last Stop"],
    ["the person who pressed Stop", "after the deadline"], ["another person", "after the last Stop"], ["another person", "after the deadline"],
  ] as const)("starts nothing by itself when %s wrote %s", async (who, when) => {
    closeProcessRunAdmission();
    try {
      const { db } = h, heartbeat = heartbeatService(db), f = await seed({ actor: "user" }), at = (secondsAgo: number) => new Date(Date.now() - secondsAgo * 1_000);
      const presses = [10, 4].map(secondsAgo => ({ pressId: randomUUID(), userId: f.presser, requestId: null, pressedAt: at(secondsAgo).toISOString(), target: "startup", attemptId: null }));
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({
        personStop: { requestedAt: presses[0]!.pressedAt, userId: f.presser }, personStopPresses: presses })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      const person = who === "another person" ? f.manager : f.presser;
      const write = async () => {
        const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: person,
          body: "Only April, please.", createdAt: at(when === "between two presses of Stop" ? 7 : 1) }).returning();
        await heartbeat.wakeup(f.workerId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
          requestedByActorId: person, payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented", commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment" } });
      };
      if (who !== "nobody" && when !== "after the deadline") await write();
      await reconcileAbandonedExecutionControl(db);
      if (when === "after the deadline") await write();
      for (let pass = 0; pass < 3; pass++) {
        await settleUnrecoverableExecutions(db, new Date());
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, onError: error => { throw error; } });
        await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueId });
      }
      expect(await snapshot(f)).toMatchObject({ status: "blocked", activeHolds: [], cards: [{ sourceKind: "blocker_attention" }] });
      expect(await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), ne(heartbeatRuns.id, f.runId)))).toEqual([]);
      const wakes = (await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).map(wake => wake.status);
      expect(wakes).toEqual(who === "nobody" ? [] : ["deferred_issue_execution"]);
    } finally { resetProcessRunAdmissionForTests(); }
  }, 60_000);

  const held = (userId: string) => ({
    runStatus: "failed", errorCode: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED,
    status: "blocked", activeHolds: [],
    holds: [{ status: "resolved", outcome: "blocked", ownerType: "board", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
    cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId } }],
  });

  it("does not restart stopped work when nobody writes after the deadline", async () => {
    const { db } = h;
    // Let the real assigned-work sweep see a failure past its settling window.
    const deadline = new Date(Date.now() - 11 * 60_000);
    const f = await seed({ actor: "user" }, deadline);
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] } })
      .where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.workerId)));
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId: f.companyId, agentId: f.workerId, requestedByActorType: "user", requestedByActorId: f.presser,
      source: "assignment", triggerDetail: "system", reason: "issue_assigned", status: "claimed", runId: f.runId,
      payload: { issueId: f.issueId }, requestedAt: new Date(deadline.getTime() - 10_000),
    }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id, contextSnapshot: { issueId: f.issueId,
      taskId: f.issueId, wakeReason: "issue_assigned" }, runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    await reconcileAbandonedExecutionControl(db, deadline);
    // The lost controller would normally close the original request.
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: deadline }).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, wake!.id)));
    await settleUnrecoverableExecutions(db, new Date());
    const heartbeat = heartbeatService(db);
    const scope = { companyId: f.companyId, issueId: f.issueId };
    await heartbeat.reconcileStrandedAssignedIssues(scope);
    await heartbeat.checkAssignedWorkInvariant(scope);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.workerId), ne(heartbeatRuns.id, f.runId)))).toEqual([]);
    expect(await snapshot(f)).toMatchObject(held(f.presser));
  }, 60_000);

  it.each([
    ["before", null], ["before", "pending_cleanup"], ["after", null], ["after", "active"], ["after", "pending_cleanup"],
  ] as const)("keeps a message written %s the deadline with lease %s", async (when, lease) => {
    const { db } = h, f = await seed({ actor: "user" });
    if (lease) {
      const [environment] = await db.insert(environments).values({ name: `sandbox-${f.runId}`, driver: "sandbox" }).returning();
      await db.insert(environmentLeases).values({
        companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId, environmentId: environment!.id,
        provider: "sandbox-test", providerLeaseId: `box-${f.runId}`, status: lease,
        releasedAt: lease === "active" ? null : new Date(), cleanupStatus: lease === "active" ? null : "failed",
      });
    }
    closeProcessRunAdmission();
    try {
      const { companyId, issueId, workerId, presser, runId } = f;
      const heartbeat = heartbeatService(db);
      if (when === "after") await reconcileAbandonedExecutionControl(db);
      const [comment] = await db.insert(issueComments).values({
        companyId, issueId, authorType: "user", authorUserId: presser, body: "Check the revision.",
      }).returning();
      const commentId = comment!.id;
      await heartbeat.wakeup(workerId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: presser, payload: { issueId, commentId, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeReason: "issue_commented", source: "issue.comment" } });
      const receipts = () => db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status,
        runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, workerId)));
      const [saved] = await receipts();
      expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { commentId } });
      if (when === "before") await reconcileAbandonedExecutionControl(db);
      for (let pass = 0; pass < 2; pass++) {
        await settleUnrecoverableExecutions(db, new Date());
        await heartbeat.resumeDeferredExecutionReceipts({ companyId, onError: error => { throw error; } });
      }
      expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, workerId), ne(heartbeatRuns.id, runId)))).toEqual([]);
      expect(await receipts()).toMatchObject([{ id: saved!.id, status: "deferred_issue_execution", runId: null, payload: { commentId } }]);
      expect(await snapshot(f)).toMatchObject(held(presser));
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 60_000);

  const providerWorkEvents = [
    "harness.ready", "session.started", "session.resumed", "session.updated", "turn.started",
    "provider.event", "provider.rpc_result", "turn.accepted", "turn.submitted", "turn.completed",
    "turn.failed", "turn.cancelled", "turn.interrupted", "tool.execution.started",
    "tool.execution.completed", "item.started", "item.completed", "adapter.invoke",
  ] as const;
  it.each(providerWorkEvents)("keeps the hold and card when %s shows provider work", async eventType => {
    const { fixture, afterDeadline, settled } = await runCase({ actor: "user", events: [{ eventType }] });
    expect(afterDeadline).toMatchObject({
      status: "in_progress", cards: [],
      activeHolds: [{ status: "active", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
    });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: fixture.presser } }],
    });
  }, 60_000);

  it("keeps the hold and card when a runner-sourced event shows runner work", async () => {
    const { fixture, settled } = await runCase({ actor: "user",
      events: [{ eventType: "workspace.ready", runnerSourced: true }] });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: fixture.presser } }],
    });
  }, 60_000);

  it.each<[string, Partial<StopCase>]>([
    ["has no state", { intent: { dispatchState: null } }],
    ["has a state this server does not know", { intent: { dispatchState: "unknown" } }],
    ["names no effect", { intent: { effects: [] } }],
    ["has no audit record", { audited: false }],
    ["has an acknowledgement although it is still pending", { intent: { acknowledgementAuditId: randomUUID() } }],
    ["interrupted the run for a message sent at once", { result: { startupCancellation: {
      requestedAt: new Date().toISOString(), errorCode: "operator_interrupted", beforeNativeSelection: false } } }],
    ["interrupted the run for a queued message", { result: { queuedCommentInterruptQueueId: randomUUID() } }],
    ["names another person than its cancellation", { result: { cancellation: { source: "operator", expected: true,
      initiator: { type: "user", id: randomUUID() }, reason: "Cancelled by a user", recordedAt: new Date().toISOString() } } }],
  ])("keeps the hold when the saved Stop %s", async (_what, change) => {
    const { settled } = await runCase({ actor: "user", ...change });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board", cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
    });
  }, 60_000);

  it("keeps today's handling for an agent Stop", async () => {
    const { fixture, settled } = await runCase({ actor: "agent" });
    expect(settled).toMatchObject({
      status: "blocked", activeHolds: [],
      holds: [{ status: "resolved", outcome: "blocked", ownerType: "board",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
      cards: [{ sourceKind: "blocker_attention", audience: { kind: "user", userId: fixture.presser } }],
    });
  }, 60_000);

  it("keeps today's handling for a system Stop", async () => {
    const { settled } = await runCase({ actor: "system" });
    expect(settled).toMatchObject({
      status: "in_progress", activeHolds: [], cards: [],
      holds: [{ status: "resolved", outcome: "restored", ownerType: "system",
        cause: EXECUTION_FINALIZATION_DEADLINE_EXCEEDED }],
    });
  }, 60_000);
});

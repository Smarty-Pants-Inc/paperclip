import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import * as schema from "@paperclipai/db/schema/index";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, approvals, companies, companyMemberships, completionContracts, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns,
  issueApprovals, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { hasCommittedNativeResponseWakeWait } from "../services/native-runtime/native-response-wake-wait.js";
import { hasCommittedNativeBoardResponseWait, readNativeBoardResponseWaitOrigin } from "../services/native-runtime/native-board-response-wait.js";
import { requeueNativePreDispatchInput, takeParkedInputIntoOpening } from "../services/native-runtime/native-predispatch-input.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { nativeEnvironmentSettlementWork } from "../services/native-runtime/native-environment-settlement-work.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { reserveRunBudget } from "../services/budget-reservations.js";
import { issueApprovalService } from "../services/issue-approvals.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { legacyExecutionNeedsReconciliationWithEvidence } from "../services/legacy-execution-recovery.js";
import { BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS } from "../services/heartbeat/retries.js";
import { recoveryService } from "../services/recovery/service.js";
import { automaticFollowUpPacing } from "../services/recovery/automatic-follow-up-pacing.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { environmentService, toEnvironmentLease } from "../services/environments.js";
import { selectHeartbeatRuntime } from "../services/heartbeat/runtime-selection.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { resolveHeartbeatNativeRuntimeMode } from "../services/native-runtime/runtime-mode.js";
import { issueService } from "../services/issues.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";

describe("a stranded task waiting for a shared workspace", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const app = express();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("stranded-workspace-wait-");
    db = createDb(temporary.connectionString);
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board" }; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
  }, 30_000);
  // The process pacing window is shared by services on this DB, not by independent scenarios.
  beforeEach(() => automaticFollowUpPacing(db).clear());
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seed(scenario: "live" | "no retry" | "earlier row" | "own stale" | "other stale" | "not stale" | "secret" | "retry" | "spent" | "refused" | "stopped") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const holderId = randomUUID(), retryId = randomUUID();
    const holderIssueId = scenario === "other stale" ? randomUUID() : issueId;
    const checkAt = ["retry", "spent", "refused", "stopped"].includes(scenario) ? null : new Date(Date.now() + 60 * 60_000);
    await db.insert(companies).values({ id: companyId, name: "Shared workspace", defaultResponsibleUserId: "board", issuePrefix: `SW${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, adapterConfig: scenario === "refused" ? { provider: "openai_dot" } : {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check progress", status: "in_progress", assigneeAgentId: agentId,
      monitorNextCheckAt: checkAt, executionPolicy: checkAt ? { mode: "normal", commentRequired: true, stages: [],
        monitor: { nextCheckAt: checkAt.toISOString(), notes: "check" } } : null });
    if (holderIssueId !== issueId) await db.insert(issues).values({ id: holderIssueId, companyId, title: "Other task", status: "done" });
    const at = (time: string) => new Date(`2026-12-17T${time}Z`);
    const run = { companyId, agentId, runtimeMode: "native", invocationSource: "automation", scopeKind: "issue" as const };
    await db.insert(heartbeatRuns).values({ ...run, id: holderId, issueId: holderIssueId, nativeIssueId: holderIssueId,
      contextSnapshot: { issueId: holderIssueId }, status: "succeeded", createdAt: at("05:42:31"), startedAt: at("05:42:32"),
      finishedAt: at("06:55:30"), resultJson: { stopReason: "completed" } });
    if (scenario !== "no retry") {
      const configurationIncomplete = scenario === "secret" ? { reason: "secret_binding_missing", missingBindings: [
        { bindingType: "user_secret_ref", consumerType: "agent", envKey: "REPORTING_API_KEY", configPath: "env.REPORTING_API_KEY", errorCode: "user_secret_missing" }] }
        : { reason: "shared_realization_unsupported", issueId,
          ...(scenario === "not stale" ? {} : { holderStale: true, holderRunId: holderId }) };
      const later = !checkAt || ["own stale", "not stale", "secret"].includes(scenario);
      await db.insert(heartbeatRuns).values({ ...run, id: retryId, issueId, nativeIssueId: issueId, status: "failed",
        scheduledRetryReason: "workspace_busy", contextSnapshot: { issueId, retryReason: "workspace_busy",
          ...(scenario === "spent" ? { executionRetryAccounting: { version: 1, failureRetries: BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS,
            maxTurnContinuations: 0 } } : {}) },
        createdAt: at(scenario === "earlier row" ? "05:42:30" : "05:43:30"), startedAt: at("06:54:20"),
        finishedAt: at(later ? "06:55:31" : "06:54:21"), errorCode: "configuration_incomplete", resultJson: { configurationIncomplete,
          ...(scenario === "stopped" ? { personStop: { userId: "board", requestedAt: at("06:55:31").toISOString() } } : {}) } });
    }
    return { companyId, agentId, issueId, holderId, retryId, checkAt };
  }

  async function sweep(scenario: Parameters<typeof seed>[0]) {
    const { companyId, issueId, holderId, retryId, checkAt } = await seed(scenario);
    let selected: string | null = null;
    const heartbeat = heartbeatService(db);
    if (checkAt) {
      await recoveryService(db, { enqueueWakeup: heartbeat.wakeup, afterStrandedLatestRunRead: async ({ runId }) => { selected = runId; } })
        .reconcileStrandedAssignedIssues({ companyId, issueId });
    } else {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    }
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return { issue, actions, selected, holderId, retryId, checkAt };
  }

  it("keeps the board's promoted Retry now when a check is saved before a slot opens", async () => {
    const f = await seed("retry");
    const slot = await occupyAgent(f);
    await heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(retry.status).toBe("scheduled_retry");
    const promoted = await request(app).post(`/api/issues/${f.issueId}/scheduled-retry/retry-now`).send({}).expect(200);
    expect(promoted.body).toMatchObject({ outcome: "promoted", scheduledRetry: { runId: retry.id } });
    await saveBoardCheck(f);
    const starts: string[] = [];
    const worker = recordStarts(starts);
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, slot));
    await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await worker.drainActiveRunExecutions();
    // The scheduler scans all due checks in this test database.
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
    expect(starts).toEqual([retry.id]);
  });

  it("executes the queued retry that absorbs Check now before the monitor is consumed", async () => {
    const { f, retry } = await queuedWorkspace(false, undefined, "assignee");
    await db.update(issues).set({ executionRunId: retry.id, executionAgentNameKey: "worker" }).where(eq(issues.id, f.issueId));
    await saveBoardCheck(f);
    const starts: string[] = [];
    const worker = recordStarts(starts);
    expect(await worker.triggerIssueMonitor(f.issueId, { actorType: "user", actorId: "board" })).toMatchObject({ outcome: "triggered" });
    await worker.drainActiveRunExecutions();
    expect(await db.select({ at: issues.monitorNextCheckAt }).from(issues).where(eq(issues.id, f.issueId))).toEqual([{ at: null }]);
    expect(await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), sql`${agentWakeupRequests.idempotencyKey} like 'issue-monitor:%'`)))
      .toEqual([{ status: "coalesced", runId: retry.id }]);
    expect(starts).toEqual([retry.id]);
  });

  function recordStarts(starts: string[]) {
    return heartbeatService(db, { beforeRunAttempt: async id => {
      starts.push(id);
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
    } });
  }

  it("keeps a saved check deliverable across restart after the native lease release", async () => {
    const { f, gate, run, input } = await selectedWorkspace(false, undefined, "assignee");
    const budget = await reserveRunBudget(db, f.companyId, run.id, null);
    await saveBoardCheck(f);
    const dispatch = await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running", enforceContinuationOwnership: false,
      reservationId: budget.id, dispatch: async () => {} });
    if (dispatch.dispatched) {
      await dispatch.resultPromise;
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, run.id));
    }
    await heartbeatService(db).releaseEnvironmentLeasesForRun({ ...f, runId: run.id, status: dispatch.dispatched ? "succeeded" : "cancelled" });
    expect(await db.select({ released: environmentLeases.releasedAt }).from(environmentLeases)
      .where(eq(environmentLeases.heartbeatRunId, run.id))).toMatchObject([{ released: expect.any(Date) }]);
    // The previous controller never wrote startupPreparationSettledAt.
    const restarted = createDb(temporary.connectionString);
    try {
      expect(await claimNativeRestartRecoveries({ db: restarted, restartKind: "hard", runIds: [run.id] })).toEqual([]);
      const worker = nativeEnvironmentSettlementWork(restarted, async () => { throw new Error("Lease already released"); });
      for (const entry of await worker.load({ ...f, runId: run.id })) await worker.check(entry);
      await occupyAgent(f);
      const heartbeat = heartbeatService(restarted);
      const [task] = await restarted.select().from(issues).where(eq(issues.id, f.issueId));
      expect(task.monitorNextCheckAt).toBeTruthy();
      expect.soft((await heartbeat.tickIssueMonitors(task.monitorNextCheckAt!)).triggered).toBe(1);
      expect(await restarted.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.issueId, f.issueId), eq(heartbeatRuns.status, "queued")))).toHaveLength(1);
    } finally { await restarted.$client.end(); }
  });

  it.each(["scheduled", "Check now", "late cleanup", "claimed", "turn started", "untagged", "cleanup pending"] as const)(
    "delivers a saved check after native workspace selection: %s", async scenario => {
      const { f, run, work, sweep } = await withheldNativeWorkspace(false, undefined, "assignee", true);
      if (scenario === "claimed") await db.update(nativeRunFinalizations).set({ attempt: 1 }).where(eq(nativeRunFinalizations.runId, run.id));
      if (scenario === "turn started") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId,
        runId: run.id, agentId: f.agentId, eventType: "turn.started", seq: 9999 });
      if (scenario === "untagged") await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'workspaceWaitIssueId'` })
        .where(eq(heartbeatRuns.id, run.id));
      const deliver = scenario === "scheduled" || scenario === "Check now" || scenario === "late cleanup";
      await finishPreparation(f, run.id, deliver, scenario === "late cleanup" || scenario === "cleanup pending" ? scenario : "released");
      await sweep();
      expect(await work()).toEqual([]);
      const heartbeat = heartbeatService(db);
      const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(task.monitorNextCheckAt).toBeTruthy();
      if (scenario === "Check now") {
        expect(await heartbeat.triggerIssueMonitor(f.issueId, { actorType: "user", actorId: "board" })).toMatchObject({ outcome: "triggered" });
      } else {
        const due = task.monitorNextCheckAt!;
        const result = await heartbeat.tickIssueMonitors(due);
        if (!deliver) {
          expect(result.triggered).toBe(0);
          await expect(heartbeat.triggerIssueMonitor(f.issueId, { actorType: "user", actorId: "board" })).rejects.toThrow(/previous run/);
          return;
        }
        expect(result.triggered).toBe(1);
        expect((await heartbeat.tickIssueMonitors(due)).triggered).toBe(0);
      }
      expect(await work()).toMatchObject([{ agentId: f.agentId, status: "queued" }]);
    });

  it.each(["scheduled", "Check now"] as const)("keeps an inherited warm process on its original dispatch path: %s", async scenario => {
    const { f, gate, run, input } = await selectedWorkspace(false, undefined, "assignee", true);
    const budget = await reserveRunBudget(db, f.companyId, run.id, null);
    await saveBoardCheck(f);
    let calls = 0;
    const dispatch = await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running", enforceContinuationOwnership: false,
      reservationId: budget.id, dispatch: async () => { calls++; } });
    const heartbeat = heartbeatService(db);
    if (dispatch.dispatched) {
      await dispatch.resultPromise;
      expect(await db.select({ status: heartbeatRuns.status, pid: heartbeatRuns.processPid }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, run.id))).toEqual([{ status: "running", pid: 11_356 }]);
      // Stand in for successful completion after dispatch, without starting a provider.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, run.id));
      await heartbeat.releaseEnvironmentLeasesForRun({ companyId: f.companyId, agentId: f.agentId, runId: run.id, status: "succeeded" });
    } else {
      expect(dispatch).toMatchObject({ cancellation: { outcome: "cancelled", errorCode: "issue_waiting_for_response" } });
      await finishPreparation(f, run.id, false);
    }
    expect.soft(calls).toBe(1);
    await occupyAgent(f);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task.monitorNextCheckAt).toBeTruthy();
    if (scenario === "scheduled") expect((await heartbeat.tickIssueMonitors(task.monitorNextCheckAt!)).triggered).toBe(1);
    else expect(await heartbeat.triggerIssueMonitor(f.issueId, { actorType: "user", actorId: "board" })).toMatchObject({ outcome: "triggered" });
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.issueId, f.issueId), eq(heartbeatRuns.status, "queued")))).toHaveLength(1);
  });

  it.each(["monitor", "failed"] as const)("keeps ordinary fresh reviewer dispatch and escalation: %s", async scenario => {
    const { f, stages, run, sweep, gate, input } = await selectedWorkspace(false, undefined, "fresh reviewer");
    const budget = await reserveRunBudget(db, f.companyId, run.id, null);
    if (scenario === "monitor") await saveBoardCheck(f, stages);
    let calls = 0;
    const result = await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running", enforceContinuationOwnership: false,
      reservationId: budget.id, dispatch: async () => { calls++; } });
    if (result.dispatched) await result.resultPromise;
    expect(calls).toBe(1);
    if (scenario === "failed") {
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "adapter_failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure" }).where(eq(nativeRunFinalizations.runId, run.id));
    }
    await sweep();
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task.status).toBe(scenario === "failed" ? "blocked" : "in_review");
    expect(await db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toEqual(scenario === "failed" ? [{ cause: "execution_review_participant_recovery" }] : []);
  });

  async function finishPreparation(f: Awaited<ReturnType<typeof seed>>, runId: string, shouldSettle: boolean,
    cleanup: "released" | "late cleanup" | "cleanup pending" = "released") {
    const heartbeat = heartbeatService(db);
    const scope = { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runId };
    const release = () => heartbeat.releaseEnvironmentLeasesForRun({ ...scope, status: "cancelled" });
    if (cleanup === "released") await release();
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('startupPreparationSettledAt', now())` })
      .where(eq(heartbeatRuns.id, runId));
    const phase = async () => (await db.select({ phase: nativeRunFinalizations.phase }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, runId)))[0]?.phase;
    if (cleanup === "late cleanup") {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: err => errors.push(err) });
      try {
        await heartbeat.registerNativeEnvironmentSettlementWork(coordinator, () => true).ready;
        expect(await phase()).toBe("observed");
        await release(); // The real lease notification must wake the already registered worker.
        await expect.poll(phase, { timeout: 10_000 }).toBe("terminal_failure");
      } finally { await coordinator.stop(); }
      expect(errors).toEqual([]);
    } else {
      const worker = nativeEnvironmentSettlementWork(db, release);
      for (const entry of await worker.load(scope)) await worker.check(entry);
      expect(await phase()).toBe(shouldSettle ? "terminal_failure" : "observed");
    }
  }

  it.each(["live", "no retry", "earlier row"] as const)("keeps the last finisher's monitor: %s", async scenario => {
    const f = await sweep(scenario);
    expect(f.actions.map(a => [a.ownerType, a.cause, a.nextAction])).toEqual([]);
    expect(f.selected).toBe(f.holderId);
    expect(f.issue).toMatchObject({ status: "in_progress", monitorNextCheckAt: f.checkAt });
  });

  it("does not ask the board to configure a task that waited for its own stale holder", async () => {
    const f = await sweep("own stale");
    expect(f.selected).toBe(f.retryId);
    expect(f.actions).toHaveLength(0);
    expect(f.issue).toMatchObject({ status: "in_progress", monitorNextCheckAt: f.checkAt });
  });

  it("keeps one bounded system retry when the same-task holder left no monitor", async () => {
    const f = await sweep("retry");
    const retries = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(retries).toHaveLength(1);
    expect(retries[0]).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "transient_failure" });
    expect(f.actions).toHaveLength(0);
  });

  it.each(["holder read", "scheduler lock"] as const)("honors a monitor committed after the %s", async point => {
    const f = await seed("retry");
    const heartbeat = heartbeatService(db);
    const monitor = new Date(Date.now() + 60 * 60_000);
    if (point === "holder read") {
      await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, f.holderId));
    }
    let pass: Promise<unknown> | undefined;
    try {
      await db.transaction(async tx => {
        // Pause the real sweep at the agent read after it saw the live holder,
        // or at the scheduler's issue lock after all initial wait checks.
        if (point === "holder read") await tx.execute(sql`lock table agents in access exclusive mode`);
        else await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
        const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        pass = heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
        await expect.poll(async () => {
          const [waiting] = await db.execute<{ query: string }>(sql`select query from pg_stat_activity
            where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`);
          return waiting?.query;
        }, { timeout: 5_000 }).toMatch(point === "holder read" ? /lifecycle_holds.*from "agents"/i : /from issues .*for update/i);
        await tx.update(issues).set({ monitorNextCheckAt: monitor, updatedAt: new Date() }).where(eq(issues.id, f.issueId));
        await tx.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
      });
    } finally { await pass; }
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId))).toHaveLength(0);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
    const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(current).toMatchObject({ status: "in_progress", monitorNextCheckAt: monitor });
  }, 15_000);

  // The worker can queue a real successor but cannot dispatch a provider turn.
  async function occupyAgent(f: Awaited<ReturnType<typeof seed>>) {
    const [slot] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running", startedAt: new Date() })
      .returning({ id: heartbeatRuns.id });
    return slot.id;
  }

  async function atIssueLock<T>(issueId: string, start: () => Promise<T>, update: Partial<typeof issues.$inferInsert>) {
    let pass: Promise<T> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
        const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        pass = start();
        await expect.poll(async () => {
          const [waiting] = await db.execute<{ query: string }>(sql`select query from pg_stat_activity
            where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`);
          return waiting?.query;
        }, { timeout: 5_000 }).toMatch(/from "?issues"?.*for (no key )?update/is);
        await tx.update(issues).set(update).where(eq(issues.id, issueId));
      });
    } catch (error) {
      await pass;
      throw error;
    }
    return await pass!;
  }

  it.each([false, true])("checks a productive holder's monitor under the enqueue lock (monitor: %s)", async monitored => {
    const f = await seed("retry");
    await occupyAgent(f);
    await db.update(heartbeatRuns).set({ livenessState: "advanced", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
    const heartbeat = heartbeatService(db);
    const run = () => heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    const result = monitored ? await atIssueLock(f.issueId, run, { monitorNextCheckAt: new Date(Date.now() + 60_000) }) : await run();
    expect(result.continuationRequeued).toBe(monitored ? 0 : 1);
    const runs = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.holderId));
    expect(runs).toEqual(monitored ? [] : [{ status: "queued" }]);
  }, 15_000);

  it("does not add a second run after assigned work queued the same waiter's continuation", async () => {
    const f = await seed("retry");
    await occupyAgent(f);
    const heartbeat = heartbeatService(db);
    const recovery = recoveryService(db, {
      enqueueWakeup: heartbeat.wakeup,
      // Interleave the real workers after the active-path read. Forward the
      // sweep's guard to the same bounded scheduler heartbeat uses.
      scheduleRecoveryRetry: async (runId, outcome, workspaceWait) => {
        expect(runId).toBe(f.retryId);
        expect(await heartbeat.checkAssignedWorkInvariant(f)).toMatchObject({ outcome: "repaired" });
        const options = { workspaceWait, now: new Date() };
        const scheduled = await heartbeat.scheduleBoundedRetry(runId, options);
        if (outcome && "errorCode" in scheduled && scheduled.errorCode === "workspace_wait_changed") outcome.workspaceWaitChanged = true;
        return scheduled.outcome === "scheduled" ? scheduled.run : null;
      },
    });
    await recovery.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    const successors = await db.select({ status: heartbeatRuns.status, previous: sql`${heartbeatRuns.contextSnapshot}->>'previousRunId'`,
      retryOf: heartbeatRuns.retryOfRunId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"])));
    expect(successors).toEqual([{ status: "queued", previous: f.retryId, retryOf: null }]);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it("does not add a second continuation when the scheduler wins after the assigned-work claim", async () => {
    const f = await seed("retry");
    await occupyAgent(f);
    const heartbeat = heartbeatService(db);
    const recovery = recoveryService(db, {
      enqueueWakeup: async (agentId, options) => {
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
        return heartbeat.wakeup(agentId, options);
      },
    });
    await recovery.assignedWork.checkIssue(f);
    const live = await db.select({ status: heartbeatRuns.status, retryOf: heartbeatRuns.retryOfRunId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
        inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"])));
    expect(live).toEqual([{ status: "scheduled_retry", retryOf: f.retryId }]);
    const wakes = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, f.companyId));
    expect(wakes).toEqual([{ status: "queued" }]);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it("scopes the post-claim workspace reload to the assigned-work company's task", async () => {
    const f = await seed("retry");
    await occupyAgent(f);
    const reads: unknown[][] = [];
    const observed = drizzle(db.$client, { schema, logger: { logQuery(query, params) {
      if (query.includes('"conversation_session_generation"') && query.includes('"monitor_next_check_at"') &&
          query.includes('from "issues" where') && params.includes(f.issueId)) reads.push(params);
    } } }) as typeof db;
    const heartbeat = heartbeatService(db);
    const recovery = recoveryService(observed, { enqueueWakeup: heartbeat.wakeup });
    expect(await recovery.assignedWork.checkIssue(f)).toMatchObject({ outcome: "repaired" });
    expect(reads.length).toBeGreaterThan(0);
    for (const params of reads) expect(params).toContain(f.companyId);
    const runs = await db.select({ company: heartbeatRuns.companyId }).from(heartbeatRuns)
      .where(eq(sql`${heartbeatRuns.contextSnapshot}->>'previousRunId'`, f.retryId));
    expect(runs).toEqual([{ company: f.companyId }]);
  });

  it.each(["holder Stop", "waiter Stop", "monitor"] as const)("assigned-work admission rechecks a late %s", async change => {
    const f = await seed("retry");
    await occupyAgent(f);
    const heartbeat = heartbeatService(db);
    const recovery = recoveryService(db, {
      enqueueWakeup: async (agentId, options) => {
        if (change === "monitor") await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 60_000) }).where(eq(issues.id, f.issueId));
        else await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"personStop":{"userId":"board"}}'::jsonb` })
          .where(eq(heartbeatRuns.id, change === "holder Stop" ? f.holderId : f.retryId));
        return heartbeat.wakeup(agentId, options);
      },
    });
    const check = await recovery.assignedWork.checkIssue(f);
    expect(check?.outcome).toBe("enqueue_refused");
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).toHaveLength(0);
  });

  async function reviewFixture() {
    const f = await seed("retry");
    const ownerId = randomUUID();
    await db.insert(agents).values({ id: ownerId, companyId: f.companyId, name: "Owner", adapterType: "paperclip_runner", status: "idle" });
    const executionState = {
      status: "pending", currentStageId: randomUUID(), currentStageIndex: 0, currentStageType: "review",
      currentParticipant: { type: "agent", agentId: f.agentId, userId: null },
      returnAssignee: { type: "agent", agentId: ownerId, userId: null },
      reviewRequest: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null, monitor: null,
    };
    await db.update(issues).set({ status: "in_review", assigneeAgentId: ownerId, executionState }).where(eq(issues.id, f.issueId));
    return { f, ownerId, executionState };
  }

  async function linkReviewApproval(f: Awaited<ReturnType<typeof seed>>, status: string) {
    const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "hire_agent", status, payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval.id });
  }

  async function linkAfterScheduling(f: Awaited<ReturnType<typeof seed>>, status: string) {
    const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "hire_agent", status, payload: {} }).returning();
    await issueApprovalService(db).link(f.issueId, approval.id, { userId: "board" });
    return approval.id;
  }

  it.each(["backoff", "queued", "lock", "stage changed", "assignee", "new input", "clear"] as const)(
    "rechecks a workspace wait after approval cancels a preselection retry: %s", async scenario => {
      const review = scenario === "assignee" ? null : await reviewFixture();
      const f = review?.f ?? await seed("retry");
      const policy = { mode: "normal", commentRequired: true, stages: review ? [{ id: review.executionState.currentStageId,
        type: "review", approvalsNeeded: 1, participants: [{ id: randomUUID(), ...review.executionState.currentParticipant }] }] : [] };
      // Policy-only PATCH also repairs a mismatched reviewer assignment. Keep it
      // aligned so the board changes just the check, without a new assignment.
      await db.update(issues).set({ executionPolicy: policy, assigneeAgentId: f.agentId }).where(eq(issues.id, f.issueId));
      const sweep = () => heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
      await sweep();
      const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
      expect(retry).toMatchObject({ status: "scheduled_retry", runtimeMode: "legacy", runtimeModeResolvedAt: null });
      const gate = createRunDispatch(db);
      const input = { runId: retry.id, companyId: f.companyId, now: retry.scheduledRetryAt! };
      if (scenario === "queued") expect(await gate.promoteScheduledRetry(input)).toMatchObject({ outcome: "promoted" });
      const approvalId = await linkAfterScheduling(f, "pending");
      const refused = scenario === "queued" ? await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" })
        : await gate.promoteScheduledRetry(input);
      expect(refused).toMatchObject({ outcome: scenario === "queued" ? "cancelled" : "gate_suppressed", errorCode: "issue_waiting_for_response" });
      await occupyAgent(f);
      const check = new Date(Date.now() + 86_400_000);
      if (scenario === "stage changed") {
        await db.update(issues).set({ executionState: { ...review!.executionState, currentStageId: randomUUID() } }).where(eq(issues.id, f.issueId));
      } else if (scenario !== "lock" && scenario !== "clear") {
        const saved = await request(app).patch(`/api/issues/${f.issueId}`).send({ executionPolicy: { ...policy,
          monitor: { nextCheckAt: check.toISOString(), notes: "Check again tomorrow." } } });
        expect(saved.status, saved.body.error).toBe(200);
        const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
        expect(current).toMatchObject({ monitorNextCheckAt: check, monitorScheduledBy: "board",
          ...(review ? { executionState: { currentStageId: review.executionState.currentStageId } } : {}) });
      }
      await issueApprovalService(db).unlink(f.issueId, approvalId);
      if (scenario === "new input") await db.insert(issueComments).values({ companyId: f.companyId,
        issueId: f.issueId, authorType: "user", authorUserId: "board", body: "Continue now." });
      if (scenario === "lock") await atIssueLock(f.issueId, sweep, { monitorNextCheckAt: check });
      else await sweep();
      await sweep();
      if (!review) await heartbeatService(db).checkAssignedWorkInvariant(f);
      const work = await db.select({ status: heartbeatRuns.status, previous: heartbeatRuns.retryOfRunId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.issueId, f.issueId),
          inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
      expect(work).toEqual(scenario === "clear" || scenario === "new input" ? [{ status: "scheduled_retry", previous: retry.id }] : []);
      expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
    });

  it.each(["scheduler", "productive", "assigned", "late check", "late execution", "holder Stop", "clear backstop", "clear"] as const)(
    "retains the cancelled assignee's workspace evidence at readmission: %s", async scenario => {
      const f = await seed("retry");
      const heartbeat = heartbeatService(db);
      const sweep = () => heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
      await occupyAgent(f);
      if (scenario === "productive") await db.update(heartbeatRuns).set({ livenessState: "advanced", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, f.holderId));
      if (scenario === "assigned") await heartbeat.checkAssignedWorkInvariant(f);
      else await sweep();
      const work = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.issueId, f.issueId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
      const [run] = await work();
      const gate = createRunDispatch(db);
      const approvalId = await linkAfterScheduling(f, "pending");
      const cancelled = run.status === "scheduled_retry"
        ? await gate.promoteScheduledRetry({ companyId: f.companyId, runId: run.id, now: run.scheduledRetryAt! })
        : await gate.cancelStaleQueuedRun({ companyId: f.companyId, runId: run.id, expectedStatus: "queued" });
      expect(cancelled).toMatchObject({ errorCode: "issue_waiting_for_response" });
      // The backstop sees this after both the original due time and the settling grace.
      await db.update(heartbeatRuns).set({ createdAt: new Date(Date.now() - 370_000), finishedAt: new Date(Date.now() - 300_000),
        scheduledRetryAt: run.scheduledRetryAt ? new Date(Date.now() - 301_000) : null }).where(eq(heartbeatRuns.id, run.id));
      await issueApprovalService(db).unlink(f.issueId, approvalId);
      const check = () => db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 86_400_000) }).where(eq(issues.id, f.issueId));
      if (scenario === "holder Stop") await db.update(heartbeatRuns).set({ resultJson: { personStop: { userId: "board" } } })
        .where(eq(heartbeatRuns.id, f.holderId));
      else if (scenario === "scheduler" || scenario === "productive" || scenario === "assigned") await check();
      if (scenario === "late check" || scenario === "late execution" || scenario === "holder Stop" || scenario === "clear backstop") {
        const recovery = recoveryService(db, { enqueueWakeup: async (agentId, opts) => {
          if (scenario === "late check") await check();
          if (scenario === "late execution") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId,
            runId: run.id, agentId: f.agentId, eventType: "turn.started", seq: 9999 });
          return heartbeat.wakeup(agentId, opts);
        } });
        const backstop = await recovery.assignedWork.checkIssue(f);
        if (scenario === "holder Stop") expect(backstop?.verdict).toMatchObject({ kind: "ok", reason: "user_stop" });
        else if (scenario === "clear backstop") {
          expect(backstop?.outcome).toBe("repaired");
          expect(await work()).toMatchObject([{ status: "queued", contextSnapshot: { previousRunId: run.id, workspaceWaitIssueId: f.issueId } }]);
        } else expect(backstop?.outcome).toBe("enqueue_refused");
        if (scenario === "late execution") {
          expect(await work()).toHaveLength(0);
          return; // The retained turn now requires reconciliation, not Retry.
        }
      }
      await sweep();
      await sweep();
      expect((await work()).map(r => [r.status, r.retryOfRunId])).toEqual(scenario === "clear" ? [["scheduled_retry", run.id]]
        : scenario === "clear backstop" ? [["queued", null]] : []);
      expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
    });

  it.each(["backoff", "queued", "dispatch", "final handoff"] as const)("rechecks the workspace reviewer's approval at %s", async point => {
    for (const status of ["pending", "revision_requested", "approved"]) {
      const { f } = await reviewFixture();
      await heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
      const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
      expect(retry).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "transient_failure" });
      const gate = createRunDispatch(db);
      const input = { runId: retry.id, companyId: f.companyId, now: retry.scheduledRetryAt! };
      const allowed = status === "approved";
      if (point === "backoff") await linkAfterScheduling(f, status);
      const promotion = await gate.promoteScheduledRetry(input);
      if (point === "backoff" && !allowed) {
        expect.soft(promotion, status).toMatchObject({ outcome: "gate_suppressed", errorCode: "issue_waiting_for_response" });
      } else {
        expect(promotion).toMatchObject({ outcome: "promoted" });
        if (point === "queued") await linkAfterScheduling(f, status);
        const claim = await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" });
        if (point === "queued" && !allowed) {
          expect.soft(claim, status).toMatchObject({ outcome: "cancelled", errorCode: "issue_waiting_for_response" });
        } else expect(claim).toMatchObject({ outcome: "not_stale" });
        if (point === "dispatch" || point === "final handoff") {
          // The reviewer isn't the assignee and does not own executionRunId.
          await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, retry.id));
          const reservation = await reserveRunBudget(db, f.companyId, retry.id, null);
          if (point === "dispatch") await linkAfterScheduling(f, status);
          let entered = false;
          const result = await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running",
            enforceContinuationOwnership: false, reservationId: reservation.id,
            configurationFence: async (_tx, _issueId, lockIssue) => {
              if (point === "final handoff") await linkAfterScheduling(f, status);
              await lockIssue();
            }, dispatch: async () => { entered = true; } });
          expect.soft(entered, status).toBe(allowed);
          if (result.dispatched) await result.resultPromise;
          expect.soft(result, status).toMatchObject(allowed ? { dispatched: true } : {
            dispatched: false, cancellation: { outcome: "cancelled", errorCode: "issue_waiting_for_response" },
          });
        }
      }
      const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, retry.id));
      expect.soft(current.status, status).toBe(!allowed ? "cancelled" : point === "dispatch" || point === "final handoff" ? "running" : "queued");
      if (!allowed) {
        await occupyAgent(f);
        await heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
        const successors = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
          inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
        expect.soft(successors, status).toEqual([]);
        expect.soft(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId)), status).toHaveLength(0);
        await db.update(approvals).set({ status: "approved" }).where(eq(approvals.companyId, f.companyId));
        const restarted = heartbeatService(db);
        await restarted.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
        await restarted.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
        const resumed = await db.select().from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
          inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
        expect(resumed, `after approval: ${status}`).toMatchObject([{ agentId: f.agentId, status: "scheduled_retry" }]);
        const next = { ...input, runId: resumed[0].id, now: resumed[0].scheduledRetryAt! };
        expect(await gate.promoteScheduledRetry(next)).toMatchObject({ outcome: "promoted" });
        expect(await gate.cancelStaleQueuedRun({ ...next, expectedStatus: "queued" })).toMatchObject({ outcome: "not_stale" });
        await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, next.runId));
        const budget = await reserveRunBudget(db, f.companyId, next.runId, null);
        let calls = 0;
        const dispatch = () => gate.dispatchResolvedInteractionIfCurrent({ ...next, expectedStatus: "running",
          enforceContinuationOwnership: false, reservationId: budget.id, dispatch: async () => { calls++; } });
        const admitted = await dispatch();
        expect(admitted.dispatched).toBe(true);
        if (admitted.dispatched) await admitted.resultPromise;
        expect((await dispatch()).dispatched).toBe(false);
        expect(calls).toBe(1);
      }
    }
  });

  it.each(["check first", "Retry first", "no check", "Stop", "approval"] as const)(
    "keeps a person's accepted Retry on the queued workspace run: %s", async order => {
      const { f, gate, input, retry } = await queuedWorkspace(false, undefined, "assignee");
      const slot = await occupyAgent(f);
      const idempotencyKey = randomUUID();
      const click = () => request(app).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: retry.id, idempotencyKey });
      if (order !== "Retry first" && order !== "no check") await saveBoardCheck(f);
      const first = await click().expect(202);
      expect(first.body).toMatchObject({ accepted: true, requestId: expect.any(String), observedRunId: retry.id });
      if (order === "Retry first") await saveBoardCheck(f);
      if (order === "Stop") await db.update(heartbeatRuns).set({ resultJson: { personStop: { userId: "board" } } })
        .where(eq(heartbeatRuns.id, f.holderId));
      if (order === "approval") await linkAfterScheduling(f, "pending");
      const claim = await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" });
      const replay = await click().expect(202);
      expect(replay.body).toMatchObject({ accepted: true, requestId: first.body.requestId, observedRunId: retry.id });
      expect(await db.select({ id: agentWakeupRequests.id, runId: agentWakeupRequests.runId, status: agentWakeupRequests.status })
        .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.reason, "task_retry"))))
        .toEqual([{ id: first.body.requestId, runId: retry.id, status: "coalesced" }]);
      const blocked = order === "Stop" || order === "approval";
      expect.soft(claim.outcome).toBe(blocked ? "cancelled" : "not_stale");
      const starts: string[] = [];
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, slot));
      const worker = heartbeatService(db, { beforeRunAttempt: async id => {
        starts.push(id);
        await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
      } });
      await worker.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await worker.drainActiveRunExecutions();
      expect(starts).toEqual(blocked ? [] : [retry.id]);
    });

  it("keeps a deliberate Retry through scheduled promotion and same-key replay", async () => {
    const f = await seed("retry");
    await occupyAgent(f);
    await heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(retry.status).toBe("scheduled_retry");
    await saveBoardCheck(f);
    const idempotencyKey = randomUUID();
    const click = () => request(app).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: retry.id, idempotencyKey }).expect(202);
    const first = await click();
    expect(first.body).toMatchObject({ accepted: true, scheduledRetry: { outcome: "promoted" } });
    expect((await click()).body).toMatchObject({ accepted: true, requestId: first.body.requestId });
    expect(await createRunDispatch(db).cancelStaleQueuedRun({ ...f, runId: retry.id, expectedStatus: "queued" }))
      .toMatchObject({ outcome: "not_stale" });
  });

  it.each(["automatic", "another run"])("does not override the saved check for a Retry from %s", async scenario => {
    const { f, gate, input, retry } = await queuedWorkspace(false, undefined, "assignee");
    await saveBoardCheck(f);
    const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: "board",
      idempotencyKey: randomUUID(), observedRunId: retry.id, ...(scenario === "automatic" ? { initiatedBy: "restart_recovery" } : {}) });
    expect(receipt.accepted).toBe(true);
    if (scenario === "another run") await db.update(agentWakeupRequests).set({ runId: f.retryId }).where(eq(agentWakeupRequests.id, receipt.requestId!));
    expect(await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" }))
      .toMatchObject({ outcome: "cancelled", errorCode: "issue_waiting_for_response" });
  });

  it("sees the Retry that already held the issue when the queued gate took its snapshot", async () => {
    const { f, gate, input, retry } = await queuedWorkspace(false, undefined, "assignee");
    await occupyAgent(f);
    await saveBoardCheck(f);
    const idempotencyKey = randomUUID();
    const click = () => request(app).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: retry.id, idempotencyKey });
    await db.execute(sql`create function pause_workspace_retry() returns trigger language plpgsql as $$begin
      perform pg_advisory_xact_lock(285504); return new; end$$`);
    await db.execute(sql`create trigger pause_workspace_retry before insert on agent_wakeup_requests for each row
      when (new.reason = 'task_retry') execute function pause_workspace_retry()`);
    let response: Promise<number> | undefined, claim: ReturnType<typeof gate.cancelStaleQueuedRun> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(285504)`);
        response = click().then(res => res.status);
        const blocked = async (on: number | null) => (await tx.execute<{ pid: number }>(sql`select pid from pg_stat_activity
          where datname = current_database() and coalesce(${on}::int, pg_backend_pid()) = any(pg_blocking_pids(pid))`))[0]?.pid;
        await expect.poll(() => blocked(null), { timeout: 5000 }).toBeDefined();
        const owner = await blocked(null);
        claim = gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" });
        await expect.poll(() => blocked(owner!), { timeout: 5000 }).toBeDefined();
      });
      expect(await response).toBe(202);
      expect((await claim)?.outcome).toBe("not_stale");
    } finally {
      await Promise.allSettled([response, claim]);
      await db.execute(sql`drop trigger pause_workspace_retry on agent_wakeup_requests`);
      await db.execute(sql`drop function pause_workspace_retry()`);
    }
  });

  it.each(["plain", "ownership"] as const)("honors the joined Retry at the last provider gate: %s", async mode => {
    const { f, gate, input, run } = await selectedWorkspace(false, undefined, "assignee");
    await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, f.issueId));
    const budget = await reserveRunBudget(db, f.companyId, run.id, null);
    const idempotencyKey = randomUUID();
    const click = () => request(app).post(`/api/issues/${f.issueId}/retry`).send({ observedRunId: run.id, idempotencyKey }).expect(202);
    const first = await click();
    let calls = 0;
    const dispatch = await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running", enforceContinuationOwnership: mode === "ownership",
      configurationFence: async (_tx, _issue, lock) => { await saveBoardCheck(f); await lock(); },
      reservationId: budget.id, dispatch: async () => { calls++; } });
    if (dispatch.dispatched) await dispatch.resultPromise;
    expect((await click()).body).toMatchObject({ accepted: true, requestId: first.body.requestId });
    expect(calls).toBe(1);
  });

  it("keeps the queued fresh reviewer when a board check is saved and cleared before startup", async () => {
    const { f, stages, executionState, gate, input, retry, sweep } = await queuedWorkspace(false, undefined, "fresh reviewer");
    expect(retry).toMatchObject({ runtimeMode: "legacy", startedAt: null });
    await saveBoardCheck(f, stages);
    const claim = await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" });
    await request(app).patch(`/api/issues/${f.issueId}`).send({ executionPolicy: { mode: "normal", commentRequired: true, stages } }).expect(200);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task).toMatchObject({ status: "in_review", monitorNextCheckAt: null, executionState: { currentStageId: executionState.currentStageId } });
    await sweep();
    expect.soft(claim.outcome).toBe("not_stale");
    expect.soft(await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId))).toEqual([{ status: "in_review" }]);
    expect(await db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toEqual([]);
    expect(await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" })).toMatchObject({ outcome: "not_stale" });
  });

  it.each(["ordinary", "ownership", "before handoff"] as const)("does not cancel the claimed native bootstrap resume for a saved check: %s", async scenario => {
    const { f, gate, run, input } = await selectedWorkspace(false, undefined, "assignee");
    const attempt = scenario === "before handoff" ? 0 : 1;
    if (attempt) {
      const original = await reserveRunBudget(db, f.companyId, run.id, null);
      expect(await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running", enforceContinuationOwnership: false,
        reservationId: original.id, dispatch: async () => {} })).toMatchObject({ dispatched: true });
    }
    const due = new Date(Date.now() + 60_000);
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", attempt, nextAttemptAt: due,
      failureCode: "local_runtime_api_listener_unavailable", failureDetail: { recoveryMode: "bootstrap_retry", providerSessionEstablished: false } })
      .where(eq(nativeRunFinalizations.runId, run.id));
    await db.update(heartbeatRuns).set({ nativePhase: "retryable_failure" }).where(eq(heartbeatRuns.id, run.id));
    await saveBoardCheck(f);
    const [claim] = await claimNativeSessionResumptions({ db, runnerInstanceId: "sweeper", runIds: [run.id], now: due });
    expect(claim).toMatchObject({ runId: run.id, attempt });
    const budget = await reserveRunBudget(db, f.companyId, run.id, null, {}, claim.leaseOwner);
    let calls = 0;
    const result = await gate.dispatchResolvedInteractionIfCurrent({ ...input, now: due, expectedStatus: "running",
      enforceContinuationOwnership: scenario === "ownership", recoveryLeaseOwner: claim.leaseOwner, reservationId: budget.id, dispatch: async () => { calls++; } });
    if (result.dispatched) await result.resultPromise;
    const [current] = await db.select({ status: heartbeatRuns.status, phase: nativeRunFinalizations.phase, error: heartbeatRuns.errorCode })
      .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(heartbeatRuns.id, nativeRunFinalizations.runId)).where(eq(heartbeatRuns.id, run.id));
    expect.soft(current).toEqual({ status: "running", phase: "observed", error: null });
    expect(calls).toBe(1);
  });

  type WorkspaceRole = "reviewer" | "assignee" | "fresh reviewer";
  async function queuedWorkspace(spent: boolean, prior: Awaited<ReturnType<typeof reviewFixture>> | undefined, role: WorkspaceRole) {
    const { f, executionState, ownerId } = prior ?? await reviewFixture();
    const fresh = role === "fresh reviewer";
    const slot = fresh ? await occupyAgent(f) : null;
    const stages = fresh ? [{ id: executionState.currentStageId, type: "review", approvalsNeeded: 1,
      participants: [{ id: randomUUID(), ...executionState.currentParticipant }] }] : [];
    if (fresh) {
      await db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
      await db.update(issues).set({ assigneeAgentId: f.agentId, executionPolicy: { mode: "normal", commentRequired: true, stages } })
        .where(eq(issues.id, f.issueId));
    }
    if (role === "assignee") await db.update(issues).set({ status: "in_progress", assigneeAgentId: f.agentId, executionState: null })
      .where(eq(issues.id, f.issueId));
    if (spent) await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({
      executionRetryAccounting: { version: 1, failureRetries: BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS - 1, maxTurnContinuations: 0 },
    })}::jsonb` }).where(eq(heartbeatRuns.id, f.retryId));
    const [agent] = await db.update(agents).set({ status: "running", adapterConfig: { provider: "codex" } }).where(eq(agents.id, f.agentId)).returning();
    const sweep = () => heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    await sweep();
    const [retry] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.issueId, f.issueId), eq(heartbeatRuns.status, fresh ? "queued" : "scheduled_retry")));
    const gate = createRunDispatch(db);
    const input = { runId: retry.id, companyId: f.companyId, now: retry.scheduledRetryAt ?? new Date() };
    if (fresh) expect(retry).toMatchObject({ retryOfRunId: f.holderId, scheduledRetryReason: null, contextSnapshot: {
      retryReason: "execution_review_participant_recovery", workspaceWaiterId: f.retryId, workspaceReviewStageId: executionState.currentStageId } });
    else expect(await gate.promoteScheduledRetry(input)).toMatchObject({ outcome: "promoted" });
    return { f, stages, executionState, gate, input, retry, sweep, ownerId, slot, agent };
  }

  async function selectedWorkspace(spent: boolean, prior: Awaited<ReturnType<typeof reviewFixture>> | undefined, role: WorkspaceRole, warm = false) {
    const queued = await queuedWorkspace(spent, prior, role);
    const { f, agent, gate, input, retry } = queued;
    expect(await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" })).toMatchObject({ outcome: "not_stale" });
    const [run] = await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, retry.id)).returning();
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const environmentId = (await environmentService(db).ensureLocalEnvironment()).id;
    const [lease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: run.id,
      environmentId, provider: "local" }).returning();
    const home = createIsolatedTestHome(), previous = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home.home;
    try {
      const select = (run: typeof heartbeatRuns.$inferSelect, lease: typeof environmentLeases.$inferSelect, taskResumeSessionId: string | null) => selectHeartbeatRuntime(db, {
        run, agent, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true,
          runtimeConfig: {}, adapterConfig: agent.adapterConfig, agent, issue, target: null, workspaceId: null }),
        task: { issueRef: issue, issueContext: null, context: { ...run.contextSnapshot, paperclipTaskMarkdown: issue.title },
          executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
        session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId,
          isFailedChatRunRetry: false, getFreshSessionHandoff: undefined },
        workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: home.home, repoUrl: null, repoRef: null, branchName: null },
          executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: toEnvironmentLease(lease) } },
        config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
          issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
        recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
        onAdapterEvent: async () => {}, onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
      });
      let sessionId: string | null = null;
      if (warm) {
        const [holder] = await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.holderId)).returning();
        const [priorLease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId,
          heartbeatRunId: holder.id, environmentId, provider: "local" }).returning();
        const prior = await select(holder, priorLease, null);
        if (!prior.selected || !prior.nativeExecution) throw new Error("Expected warm selection");
        expect(prior.nativeExecution.session.lifecyclePolicy?.mode).toBe("warm");
        sessionId = prior.nativeExecution.session.normalizedSessionId;
        const sessionCheckpoint = { backendKind: "runner", driverKind: "codex_app_server", sessionId: "retained-thread",
          providerSessionId: "retained-thread", identity: { ...prior.nativeExecution.binding, sessionId } };
        await db.update(heartbeatRuns).set({ status: "succeeded", processPid: 11_356, processGroupId: 11_356, processStartedAt: holder.startedAt,
          runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || ${JSON.stringify({ sessionCheckpoint })}::jsonb` }).where(eq(heartbeatRuns.id, holder.id));
        await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, holder.id));
        await environmentService(db).releaseLease(priorLease.id, "released", { cleanupStatus: "success" });
      }
      const selected = await select(run, lease, sessionId);
      expect(selected.selected).toBe(true);
      if (warm) {
        const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
        expect(saved).toMatchObject({ nativeSessionId: sessionId, processPid: 11_356, processGroupId: 11_356,
          runnerProfileJson: { inheritedProcessIdentityRunId: f.holderId } });
      }
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previous;
      home.cleanup();
    }
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
    expect(coordinator).toMatchObject({ phase: "observed", attempt: 0, issueId: f.issueId });
    return { ...queued, run, lease };
  }

  async function withheldNativeWorkspace(spent = false, prior?: Awaited<ReturnType<typeof reviewFixture>>,
    role: WorkspaceRole = "reviewer", monitor = false) {
    const { f, run, lease, executionState, ownerId, sweep, gate, input, stages, slot } = await selectedWorkspace(spent, prior, role);
    const budget = await reserveRunBudget(db, f.companyId, run.id, null);
    if (monitor) await saveBoardCheck(f, stages);
    const approvalId = monitor ? "" : await linkAfterScheduling(f, "pending");
    let calls = 0;
    expect(await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running", enforceContinuationOwnership: false,
      reservationId: budget.id, dispatch: async () => { calls++; } })).toMatchObject({ dispatched: false,
      cancellation: { outcome: "cancelled", errorCode: "issue_waiting_for_response" } });
    expect(calls).toBe(0);
    const [cancelled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    expect(cancelled).toMatchObject({ runtimeMode: "native", nativeIssueId: f.issueId, status: "cancelled",
      resultJson: { preDispatchResponseWait: { version: 1, providerWorkStarted: false } } });
    const capacity = slot ?? await occupyAgent(f);
    const work = () => db.select({ agentId: heartbeatRuns.agentId, status: heartbeatRuns.status, parent: heartbeatRuns.retryOfRunId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.issueId, f.issueId), inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"])));
    return { f, run, lease, executionState, ownerId, work, sweep, approvalId, capacity };
  }

  async function saveBoardCheck(f: Awaited<ReturnType<typeof seed>>, stages: unknown[] = []) {
    const check = new Date(Date.now() + 86_400_000);
    await request(app).patch(`/api/issues/${f.issueId}`).send({ executionPolicy: {
      mode: "normal", commentRequired: true, stages, monitor: { nextCheckAt: check.toISOString(), notes: "Check tomorrow." },
    } }).expect(200);
    const [current] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(current).toMatchObject({ monitorNextCheckAt: check, monitorScheduledBy: "board" });
  }

  it.each(["before claim", "after claim", "clear", "check after admission", "new approval", "unsettled", "turn started", "holder Stop"] as const)(
    "keeps native assignee workspace evidence after a late approval: %s", async scenario => {
      const { f, run, lease, work, approvalId, capacity } = await withheldNativeWorkspace(false, undefined, "assignee");
      await db.update(heartbeatRuns).set({ createdAt: new Date(Date.now() - 400_000), scheduledRetryAt: new Date(Date.now() - 360_000),
        startedAt: new Date(Date.now() - 350_000), finishedAt: new Date(Date.now() - 300_000),
        resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('startupPreparationSettledAt', now())` }).where(eq(heartbeatRuns.id, run.id));
      if (scenario !== "unsettled") await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
        .where(eq(environmentLeases.id, lease.id));
      if (scenario === "turn started") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId,
        runId: run.id, agentId: f.agentId, eventType: "turn.started", seq: 9999 });
      if (scenario === "holder Stop") await db.update(heartbeatRuns).set({ resultJson: { personStop: { userId: "board" } } })
        .where(eq(heartbeatRuns.id, f.holderId));
      if (scenario === "before claim") await saveBoardCheck(f);
      await issueApprovalService(db).unlink(f.issueId, approvalId);
      const backstop = () => heartbeatService(db).checkAssignedWorkInvariant(f);
      if (scenario === "after claim") {
        // Queue the board PATCH behind the worker's issue lock at its claim
        // INSERT. The board acquires it before the next admission transaction.
        await db.execute(sql`create function pause_workspace_claim() returns trigger language plpgsql as $$begin
          perform pg_advisory_xact_lock(28335); return new; end$$`);
        await db.execute(sql`create trigger pause_workspace_claim before insert on activity_log for each row
          when (new.action = 'issue.continued_automatically') execute function pause_workspace_claim()`);
        let worker: ReturnType<typeof backstop> | undefined, board: Promise<void> | undefined;
        try {
          await db.transaction(async tx => {
            await tx.execute(sql`select pg_advisory_xact_lock(28335)`);
            worker = backstop();
            const blocked = async (on: number | null) => (await tx.execute<{ pid: number }>(sql`select pid from pg_stat_activity
              where datname = current_database() and coalesce(${on}::int, pg_backend_pid()) = any(pg_blocking_pids(pid))`))[0]?.pid;
            await expect.poll(() => blocked(null), { timeout: 5000 }).toBeDefined();
            const owner = await blocked(null);
            board = saveBoardCheck(f);
            await expect.poll(() => blocked(owner!), { timeout: 5000 }).toBeDefined();
          });
        } finally {
          await Promise.all([worker, board]);
          await db.execute(sql`drop trigger pause_workspace_claim on activity_log`);
          await db.execute(sql`drop function pause_workspace_claim()`);
        }
      } else await backstop();
      const actions = await db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions)
        .where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect.soft(actions).toEqual([]);
      if (scenario === "clear" || scenario === "check after admission" || scenario === "new approval") {
        const live = await db.select({ id: heartbeatRuns.id, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.issueId, f.issueId), eq(heartbeatRuns.status, "queued")));
        expect(live).toMatchObject([{ context: { workspaceWaitIssueId: f.issueId, workspaceWaiterId: f.retryId, previousRunId: run.id } }]);
        if (scenario === "check after admission") await saveBoardCheck(f);
        if (scenario === "new approval") await linkAfterScheduling(f, "revision_requested");
        await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, capacity));
        const started: string[] = [];
        const heartbeat = heartbeatService(db, { beforeRunAttempt: async id => {
          started.push(id);
          await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
        } });
        await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
        await heartbeat.drainActiveRunExecutions();
        expect(started).toEqual(scenario === "new approval" ? [] : [live[0].id]);
        expect(await work()).toEqual([]);
      } else expect(await work()).toEqual([]);
    });

  it.each(["promotion", "queued", "dispatch", "handoff", "ownership", "new input", "received", "approval", "Stop", "ordinary"] as const)(
    "honors a board check saved during workspace backoff or dispatch: %s", async point => {
      const f = await seed("retry");
      const heartbeat = heartbeatService(db);
      await heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
      const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
      expect(retry).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "transient_failure" });
      const input = { runId: retry.id, companyId: f.companyId, now: retry.scheduledRetryAt! };
      const gate = createRunDispatch(db);
      const allowed = point === "new input" || point === "ordinary";
      if (point === "ordinary") await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot}
        - 'workspaceWaitIssueId' - 'workspaceWaiterId'` }).where(eq(heartbeatRuns.id, retry.id));
      const withInput = ["new input", "received", "approval", "Stop"].includes(point);
      if (point === "promotion" || allowed || withInput) await saveBoardCheck(f);
      if (withInput) {
        const [message] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
          authorType: "user", authorUserId: "board", body: "Continue now." }).returning();
        if (point === "approval") await linkAfterScheduling(f, "pending");
        if (point === "received" || point === "Stop") await db.update(heartbeatRuns).set({ resultJson: point === "received"
          ? { queuedSteeringAcknowledgements: { [message.id]: true } } : { personStop: { userId: "board" } } })
          .where(eq(heartbeatRuns.id, f.holderId));
      }
      const promotion = await gate.promoteScheduledRetry(input);
      if (point === "promotion" || (withInput && !allowed)) expect(promotion).toMatchObject({ outcome: "gate_suppressed", errorCode: "issue_waiting_for_response" });
      else {
        expect(promotion).toMatchObject({ outcome: "promoted" });
        if (point === "queued") await saveBoardCheck(f);
        const claim = await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" });
        if (point === "queued") expect(claim).toMatchObject({ outcome: "cancelled", errorCode: "issue_waiting_for_response" });
        else {
          expect(claim).toMatchObject({ outcome: "not_stale" });
          await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, retry.id));
          await db.update(issues).set({ executionRunId: retry.id }).where(eq(issues.id, f.issueId));
          const budget = await reserveRunBudget(db, f.companyId, retry.id, null);
          if (point === "dispatch") await saveBoardCheck(f);
          let calls = 0;
          const result = await gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running",
            enforceContinuationOwnership: point === "ownership", reservationId: budget.id,
            configurationFence: async (_tx, _issueId, lock) => {
              if (point === "handoff" || point === "ownership") await saveBoardCheck(f);
              await lock();
            }, dispatch: async () => { calls++; } });
          if (result.dispatched) await result.resultPromise;
          expect.soft(calls).toBe(allowed ? 1 : 0);
          expect(result).toMatchObject(allowed ? { dispatched: true } : { dispatched: false,
            cancellation: { outcome: "cancelled", errorCode: "issue_waiting_for_response" } });
        }
      }
      if (!allowed) {
        await heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
        expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, retry.id))).toHaveLength(0);
        expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
        if (point === "promotion") {
          await occupyAgent(f);
          const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
          expect(task.monitorNextCheckAt).toBeTruthy();
          expect(await heartbeat.triggerIssueMonitor(f.issueId, { now: task.monitorNextCheckAt! })).toMatchObject({ outcome: "triggered" });
          expect(await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
            eq(heartbeatRuns.issueId, f.issueId), eq(heartbeatRuns.status, "queued")))).toHaveLength(1);
        }
      }
    });

  it("explains an exhausted withheld workspace review without blaming the reviewer", async () => {
    const { f, run, lease, sweep, approvalId } = await withheldNativeWorkspace(true);
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() }).where(eq(environmentLeases.id, lease.id));
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('startupPreparationSettledAt', now())` })
      .where(eq(heartbeatRuns.id, run.id));
    await issueApprovalService(db).unlink(f.issueId, approvalId);
    await sweep();
    await sweep();
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    expect(actions).toMatchObject([{ ownerType: "board", cause: "execution_review_participant_recovery", evidence: { latestRunId: run.id } }]);
    const notices = await db.select().from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "system")));
    expect(notices).toHaveLength(1);
    expect.soft(actions[0].nextAction).toMatch(/workspace/i);
    expect.soft(notices[0].body).toMatch(/workspace/i);
    expect(JSON.stringify([actions[0].nextAction, notices[0].body, notices[0].metadata])).not.toMatch(/choose a reviewer|did not finish the review/i);
  });

  it("keeps a second selected native refusal bounded when another approval arrives", async () => {
    const first = await withheldNativeWorkspace();
    const { f } = first;
    const release = async (source: typeof first) => {
      await db.update(approvals).set({ status: "approved" }).where(eq(approvals.companyId, f.companyId));
      await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() }).where(eq(environmentLeases.id, source.lease.id));
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('startupPreparationSettledAt', now())` })
        .where(eq(heartbeatRuns.id, source.run.id));
    };
    await release(first);
    const second = await withheldNativeWorkspace(false, first);
    await release(second);
    await second.sweep();
    await second.sweep();
    expect(await second.work()).toEqual([]);
    expect(await db.select({ owner: issueRecoveryActions.ownerType }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId)))
      .toEqual([{ owner: "board" }]);
  }, 30_000);

  it.each(["resume", "stage changed", "turn started", "Stop", "exhausted", "approval at lock", "holder Stop at lock"])("recovers a selected native workspace reviewer after approval and cleanup: %s", async scenario => {
    const { f, run, lease, executionState, work, sweep } = await withheldNativeWorkspace(scenario === "exhausted");
    await sweep();
    expect(await work()).toEqual([]);
    await db.update(approvals).set({ status: "approved" }).where(eq(approvals.companyId, f.companyId));
    await sweep();
    expect(await work()).toEqual([]);
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || jsonb_build_object('startupPreparationSettledAt', now())` })
      .where(eq(heartbeatRuns.id, run.id));
    await sweep();
    expect(await work()).toEqual([]);
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() }).where(eq(environmentLeases.id, lease.id));
    if (scenario === "stage changed") await db.update(issues).set({ executionState: { ...executionState, currentStageId: randomUUID() } }).where(eq(issues.id, f.issueId));
    if (scenario === "turn started") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: run.id, eventType: "turn.started", seq: 100 });
    if (scenario === "Stop") await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({
      cancellation: requestedRunCancellation({ cancelledByActorType: "user" }, "Stop"),
    })}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
    if (scenario.endsWith("at lock")) {
      const heartbeat = heartbeatService(db);
      let reached = false;
      const recovery = recoveryService(db, { enqueueWakeup: heartbeat.wakeup, scheduleRecoveryRetry: async (id, outcome, workspaceWait) => {
        reached = true;
        if (scenario === "approval at lock") await linkAfterScheduling(f, "revision_requested");
        else await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_provider_terminal_failed",
          resultJson: { cancellation: requestedRunCancellation({ cancelledByActorType: "user" }, "Stop") } }).where(eq(heartbeatRuns.id, f.holderId));
        const options = { workspaceWait, now: new Date() };
        const scheduled = await heartbeat.scheduleBoundedRetry(id, options);
        if (outcome && "errorCode" in scheduled && scheduled.errorCode === "workspace_wait_changed") outcome.workspaceWaitChanged = true;
        return scheduled.outcome === "scheduled" ? scheduled.run : null;
      } });
      await recovery.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
      expect(reached).toBe(true);
    }
    await sweep();
    await sweep();
    expect(await work()).toEqual(scenario === "resume" ? [{ agentId: f.agentId, status: "scheduled_retry", parent: run.id }] : []);
    const actions = await db.select({ owner: issueRecoveryActions.ownerType }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    expect(actions).toEqual(scenario === "exhausted" ? [{ owner: "board" }] : []);
    if (scenario === "resume") {
      const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, run.id));
      const gate = createRunDispatch(db);
      const input = { companyId: f.companyId, runId: next.id, now: next.scheduledRetryAt! };
      expect(await gate.promoteScheduledRetry(input)).toMatchObject({ outcome: "promoted" });
      expect(await gate.cancelStaleQueuedRun({ ...input, expectedStatus: "queued" })).toMatchObject({ outcome: "not_stale" });
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, next.id));
      const reservation = await reserveRunBudget(db, f.companyId, next.id, null);
      let calls = 0;
      const dispatch = () => gate.dispatchResolvedInteractionIfCurrent({ ...input, expectedStatus: "running", enforceContinuationOwnership: false,
        reservationId: reservation.id, dispatch: async () => { calls++; } });
      const admitted = await dispatch();
      if (admitted.dispatched) await admitted.resultPromise;
      expect((await dispatch()).dispatched).toBe(false);
      expect(calls).toBe(1);
    }
  }, 30_000);

  it.each(["valid", "provider started", "untagged", "different task", "wrong version", "process", "turn"])("requires trusted pre-dispatch evidence to release a workspace review wait: %s", async scenario => {
    const { f } = await reviewFixture();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, scopeKind: "issue",
      status: "cancelled", runtimeMode: "legacy", startedAt: new Date(), finishedAt: new Date(), errorCode: "issue_waiting_for_response",
      processPid: scenario === "process" ? 424242 : null,
      contextSnapshot: { issueId: f.issueId, ...(scenario === "untagged" ? {} : { workspaceWaitIssueId: scenario === "different task" ? randomUUID() : f.issueId }) },
      resultJson: { stopReason: "issue_waiting_for_response", timeoutSource: "stale_queued_run_gate",
        preDispatchResponseWait: { version: scenario === "wrong version" ? 2 : 1, providerWorkStarted: scenario === "provider started" } },
    }).returning();
    if (scenario === "turn") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId,
      runId: run.id, eventType: "turn.started", seq: 1 });
    expect(await legacyExecutionNeedsReconciliationWithEvidence(db, run)).toBe(scenario !== "valid");
  });

  it.each(["pending", "revision_requested"])("neither recovery worker replaces the cancelled assignee retry during %s", async status => {
    const f = await seed("retry");
    const heartbeat = heartbeatService(db);
    await heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    await linkAfterScheduling(f, status);
    expect(await createRunDispatch(db).promoteScheduledRetry({ runId: retry.id, companyId: f.companyId, now: retry.scheduledRetryAt! }))
      .toMatchObject({ outcome: "gate_suppressed", errorCode: "issue_waiting_for_response" });
    await occupyAgent(f);
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 300_000) }).where(eq(heartbeatRuns.id, retry.id));
    await heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    const backstop = await heartbeat.checkAssignedWorkInvariant(f);
    expect.soft(backstop?.verdict).toMatchObject({ kind: "ok", clause: "waiting", reason: "approval" });
    const work = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
      inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
    expect(work).toEqual([]);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it.each(["assigned", "productive", "ordinary"])("rechecks late approvals only for workspace recovery wakes: %s", async source => {
    const f = await seed("retry");
    await occupyAgent(f);
    const heartbeat = heartbeatService(db);
    if (source === "assigned") expect(await heartbeat.checkAssignedWorkInvariant(f)).toMatchObject({ outcome: "repaired" });
    else if (source === "productive") {
      await db.update(heartbeatRuns).set({ livenessState: "advanced", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
      expect(await heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true })).toMatchObject({ continuationRequeued: 1 });
    } else {
      await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    }
    const [queued] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    expect(queued).toBeDefined();
    await linkAfterScheduling(f, "pending");
    const verdict = await createRunDispatch(db).cancelStaleQueuedRun({ runId: queued.id, companyId: f.companyId, expectedStatus: "queued" });
    expect(verdict).toMatchObject(source === "ordinary" ? { outcome: "not_stale" } : { outcome: "cancelled", errorCode: "issue_waiting_for_response" });
  });

  it.each(["pending", "revision_requested", "approved"])("checks the reviewer's linked approval independently of the review stage: %s", async status => {
    const { f } = await reviewFixture();
    await linkReviewApproval(f, status);
    const heartbeat = heartbeatService(db);
    for (let i = 0; i < 2; i++) await heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    const retries = await db.select({ agent: heartbeatRuns.agentId, status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(retries).toEqual(status === "approved" ? [{ agent: f.agentId, status: "scheduled_retry" }] : []);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it.each(["waiter", "holder"])("checks a late approval under the review %s's admission lock", async last => {
    const { f } = await reviewFixture();
    await occupyAgent(f);
    if (last === "holder") await db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
    const heartbeat = heartbeatService(db);
    const recovery = recoveryService(db, {
      enqueueWakeup: async (agentId, options) => {
        await linkReviewApproval(f, "revision_requested");
        return heartbeat.wakeup(agentId, options);
      },
      scheduleRecoveryRetry: async (runId, outcome, workspaceWait) => {
        await linkReviewApproval(f, "pending");
        const options = { now: new Date(), workspaceWait };
        const result = await heartbeat.scheduleBoundedRetry(runId, options);
        if (outcome && "errorCode" in result && result.errorCode === "workspace_wait_changed") outcome.workspaceWaitChanged = true;
        return result.outcome === "scheduled" ? result.run : null;
      },
    });
    await recovery.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    expect(await db.select().from(issueApprovals).where(eq(issueApprovals.issueId, f.issueId))).toHaveLength(1);
    expect(await db.select().from(heartbeatRuns).where(inArray(heartbeatRuns.retryOfRunId, [f.retryId, f.holderId]))).toHaveLength(0);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it("commits the paused reviewer refusal and handoff together before restart", async () => {
    const { f } = await reviewFixture();
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    // The action insert uses a savepoint, so row xmin can differ even for
    // one commit. Capture the top-level transaction for each actual INSERT.
    await db.execute(sql`create table workspace_commits (writer text, company_id uuid, xid xid8)`);
    await db.execute(sql`create function workspace_commit() returns trigger as $$ begin
      insert into workspace_commits values (tg_table_name, new.company_id, pg_current_xact_id()); return new;
    end $$ language plpgsql`);
    await db.execute(sql`create trigger record_workspace_action after insert on issue_recovery_actions
      for each row when (new.owner_type = 'board') execute function workspace_commit()`);
    await db.execute(sql`create trigger record_workspace_refusal after insert on heartbeat_run_events
      for each row when (new.message = 'Scheduled retry suppressed because the agent is not invokable') execute function workspace_commit()`);
    const restarted = createDb(temporary.connectionString);
    try {
      await heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
      const proof = async () => [...await restarted.execute(sql`
        select count(distinct xid)::int as commits, array_agg(writer order by writer) as writers
        from workspace_commits where company_id = ${f.companyId}`)];
      const expected = [{ commits: 1, writers: ["heartbeat_run_events", "issue_recovery_actions"] }];
      expect(await proof()).toEqual(expected);
      await heartbeatService(restarted).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
      expect(await proof()).toEqual(expected);
    } finally {
      await restarted.$client.end();
      await db.execute(sql`drop trigger record_workspace_action on issue_recovery_actions`);
      await db.execute(sql`drop trigger record_workspace_refusal on heartbeat_run_events`);
      await db.execute(sql`drop function workspace_commit()`);
      await db.execute(sql`drop table workspace_commits`);
    }
  });

  it("hands off a paused reviewer's refused retry once despite its lifecycle event", async () => {
    const { f } = await reviewFixture();
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    const heartbeat = heartbeatService(db);
    const pass = () => heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    const first = await pass(), second = await pass();
    const events = await db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, f.retryId), eq(heartbeatRunEvents.message, "Scheduled retry suppressed because the agent is not invokable")));
    expect.soft(events).toHaveLength(1);
    expect.soft([first.escalated, second.escalated]).toEqual([1, 0]);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId)))
      .toMatchObject([{ ownerType: "board", cause: "configuration_incomplete", nextAction: expect.stringContaining("Stop the other run") }]);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId))).toHaveLength(0);
  });

  it.each(["unchanged", "monitor", "stage", "participant"] as const)("checks reviewer admission under lock: %s", async change => {
    const { f, ownerId, executionState } = await reviewFixture();
    await occupyAgent(f);
    await db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
    const heartbeat = heartbeatService(db);
    const run = () => heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    const update = change === "monitor" ? { monitorNextCheckAt: new Date(Date.now() + 60_000) } : { executionState: { ...executionState,
      ...(change === "stage" ? { currentStageId: randomUUID() } : { currentParticipant: { ...executionState.currentParticipant, agentId: ownerId } }) } };
    const result = change === "unchanged" ? await run() : await atIssueLock(f.issueId, run, update);
    expect(result.reviewParticipantRequeued).toBe(change === "unchanged" ? 1 : 0);
    const successors = await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.holderId));
    expect(successors).toEqual(change === "unchanged" ? [{ agentId: f.agentId }] : []);
  }, 15_000);

  it.each(["holder", "waiter", "control plane", "new wake", "earlier request", "later request"])("honors a recorded operator Stop even after failure: %s", async target => {
    const f = await seed("retry");
    await occupyAgent(f);
    const cancellation = requestedRunCancellation({ cancelledByActorType: target === "control plane" ? "system" : "user" }, "Stop");
    cancellation.recordedAt = "2026-12-17T06:55:20Z";
    await db.update(heartbeatRuns).set({ status: "failed", ...(target === "waiter" ? {} : { errorCode: "native_provider_terminal_failed" }),
      resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ cancellation })}::jsonb` }).where(eq(heartbeatRuns.id, target === "waiter" ? f.retryId : f.holderId));
    const heartbeat = heartbeatService(db);
    if (target === "earlier request" || target === "later request") {
      // A new human wake can itself meet the old holder while Stop settles.
      const requestedAt = new Date(target === "later request" ? "2026-12-17T06:55:25Z" : "2026-12-17T06:55:15Z");
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, runId: f.retryId,
        source: "on_demand", reason: "issue_commented", status: "failed", requestedByActorType: "user", requestedByActorId: "board",
        requestedAt, payload: { issueId: f.issueId } }).returning();
      await db.update(heartbeatRuns).set({ wakeupRequestId: wake.id, createdAt: requestedAt, startedAt: requestedAt }).where(eq(heartbeatRuns.id, f.retryId));
    }
    if (target === "new wake") {
      const [message] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "board",
        body: "Continue now", createdAt: new Date("2026-12-17T06:55:25Z") }).returning();
      await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", requestedByActorType: "user", requestedByActorId: "board",
        reason: "issue_commented", payload: { issueId: f.issueId, commentId: message.id }, contextSnapshot: { issueId: f.issueId, wakeCommentId: message.id } });
    }
    if (target === "holder" || target === "waiter") {
      const facts = await recoveryService(db, { enqueueWakeup: heartbeat.wakeup }).assignedWork.loadFacts(f.companyId,
        await db.select().from(issues).where(eq(issues.id, f.issueId)));
      expect.soft(facts.get(f.issueId)?.latestRun?.operatorStopped).toBe(true);
    }
    await heartbeat.reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    await heartbeat.checkAssignedWorkInvariant(f);
    const work = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
    expect(work).toEqual(target === "new wake" ? [{ status: "queued" }]
      : target === "control plane" || target === "later request" ? [{ status: "scheduled_retry" }] : []);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it("preserves the failed waiter's Stop when the productive holder finishes last", async () => {
    const f = await seed("stopped");
    await occupyAgent(f);
    await db.update(heartbeatRuns).set({ livenessState: "advanced", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.holderId));
    await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    expect(wakes.map(w => w.reason)).toEqual([]);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it.each(["holder", "waiter"] as const)("both workers honor the %s's Stop even with owed input", async stopped => {
    const f = await seed(stopped === "waiter" ? "stopped" : "retry");
    await occupyAgent(f);
    if (stopped === "holder") await db.update(heartbeatRuns).set({ resultJson: { personStop: { userId: "board" } } })
      .where(eq(heartbeatRuns.id, f.holderId));
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: "board",
      body: "Follow up", createdAt: new Date("2026-12-17T05:43:25Z") });
    const heartbeat = heartbeatService(db);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    await heartbeat.checkAssignedWorkInvariant(f);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId))).toHaveLength(0);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).toHaveLength(0);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it.each(["live", "own stale", "acknowledged", "returned"] as const)("only an unanswered non-Pi comment beats the monitor: %s", async scenario => {
    const f = await seed(scenario === "live" ? "live" : "own stale");
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: "board", body: "Follow up", createdAt: new Date("2026-12-17T05:43:25Z") }).returning();
    if (scenario === "acknowledged" || scenario === "returned") await db.update(heartbeatRuns).set({ resultJson: scenario === "acknowledged"
      ? { queuedSteeringAcknowledgements: { [comment.id]: true } } : { personStop: { pending: [], returned: [comment.id] } } })
      .where(eq(heartbeatRuns.id, f.holderId));
    await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    const runs = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(runs).toEqual(scenario === "live" || scenario === "own stale" ? [{ status: "scheduled_retry" }] : []);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it.each(["accepted", "started", "unaccepted", "edited", "read and cited", "read only", "another message"])("only undelivered revisions override the workspace monitor: %s", async receipt => {
    const f = await seed("live");
    const createdAt = new Date("2026-12-17T05:43:25Z"), claimedAt = new Date("2026-12-17T05:43:26Z");
    const message = { companyId: f.companyId, issueId: f.issueId, authorType: "user" as const, authorUserId: "board", body: "Continue", createdAt, updatedAt: createdAt };
    const [comment] = await db.insert(issueComments).values(message).returning();
    const event = { companyId: f.companyId, agentId: f.agentId, runId: f.holderId, seq: 1 };
    if (receipt.startsWith("read")) {
      await db.insert(heartbeatRunEvents).values({ ...event, eventType: "task_history.read", payload: { comments: { [comment.id]: createdAt.toISOString() } } });
      if (receipt === "read and cited") await db.insert(heartbeatRunEvents).values({ ...event, seq: 2, eventType: "run.result.accepted",
        payload: { prpEvent: { payload: { result: { evidence: [{ ref: `comment:${comment.id}` }] } } } } });
    } else {
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, firstTurnQueuedInput: {
        schema: "paperclip.first-turn-queued-input.v1", runId: f.holderId, claimedAt: claimedAt.toISOString(), commentIds: [comment.id],
      } } }).where(eq(heartbeatRuns.id, f.holderId));
      if (receipt !== "unaccepted") await db.insert(heartbeatRunEvents).values({ ...event, eventType: receipt === "started" ? "turn.started" : "turn.accepted" });
      if (receipt === "edited") await db.update(issueComments).set({ body: "Changed", updatedAt: new Date("2026-12-17T05:43:27Z") }).where(eq(issueComments.id, comment.id));
      if (receipt === "another message") await db.insert(issueComments).values({ ...message, body: "Follow up" });
    }
    await heartbeatService(db).reconcileStrandedAssignedIssues({ ...f, skipRelatedRecovery: true });
    const runs = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(runs).toEqual(["accepted", "started", "read and cited"].includes(receipt) ? [] : [{ status: "scheduled_retry" }]);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  async function responseWait(newInput: boolean) {
    const f = await seed("retry");
    const { companyId, agentId, issueId, holderId: runId } = f;
    const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID(), decisionId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "fixture", risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "fixture" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId, completionContractSha256: contractId }).where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId,
      triggerKind: "native_result", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 1,
      policyVersion: "fixture", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId, assessmentId, decisionVersion: 1,
      policyVersion: "fixture", fromStatus: "in_progress", toStatus: "in_progress", reasonCode: "response_wake_waiting_for_input",
      decisionJson: {}, decisionDigest: decisionId, applicationState: "applied" });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", resultId, assessmentId, decisionId });
    await db.update(issues).set({ lastStatusDecisionId: decisionId }).where(eq(issues.id, issueId));
    if (newInput) await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board", body: "Continue" });
    expect(await hasCommittedNativeResponseWakeWait(db, { companyId, issueId, runId, agentId })).toBe(!newInput);
    return { ...f, decisionId };
  }

  it.each([false, true])("checks the holder's committed response wait even if the retry failed last (new input: %s)", async newInput => {
    const { companyId, issueId, retryId } = await responseWait(newInput);
    await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId, issueId });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, retryId))).toHaveLength(newInput ? 1 : 0);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).toHaveLength(0);
  });

  it.each(["pending", "revision_requested", "approved"] as const)("owed input does not bypass an approval: %s", async status => {
    const f = await responseWait(true);
    const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "hire_agent", status, payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval.id });
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 60_000) }).where(eq(issues.id, f.issueId));
    await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    const retries = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId));
    expect(retries).toEqual(status === "approved" ? [{ status: "scheduled_retry" }] : []);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it("rechecks an approval opened after the waiter was selected and before retry admission", async () => {
    const f = await responseWait(true);
    const heartbeat = heartbeatService(db);
    const recovery = recoveryService(db, {
      enqueueWakeup: heartbeat.wakeup,
      scheduleRecoveryRetry: async (runId, outcome, workspaceWait) => {
        const [approval] = await db.insert(approvals).values({ companyId: f.companyId, type: "hire_agent", status: "pending", payload: {} }).returning();
        await db.insert(issueApprovals).values({ companyId: f.companyId, issueId: f.issueId, approvalId: approval.id });
        const options = { now: new Date(), workspaceWait };
        const result = await heartbeat.scheduleBoundedRetry(runId, options);
        if (outcome && "errorCode" in result && result.errorCode === "workspace_wait_changed") outcome.workspaceWaitChanged = true;
        return result.outcome === "scheduled" ? result.run : null;
      },
    });
    await recovery.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId, skipRelatedRecovery: true });
    expect(await db.select().from(issueApprovals).where(eq(issueApprovals.issueId, f.issueId))).toHaveLength(1);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId))).toHaveLength(0);
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId))).toHaveLength(0);
  });

  it.each(["current", "during claim", "new input"] as const)("assigned work honors the holder's response wait: %s", async scenario => {
    const f = await responseWait(scenario === "new input");
    await occupyAgent(f);
    const heartbeat = heartbeatService(db);
    const check = () => heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueId });
    if (scenario === "during claim") await db.update(issues).set({ lastStatusDecisionId: null }).where(eq(issues.id, f.issueId));
    const result = scenario === "during claim" ? await atIssueLock(f.issueId, check, { lastStatusDecisionId: f.decisionId }) : await check();
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    expect(wakes.map(w => w.reason)).toEqual(scenario === "new input" ? ["issue_continuation_needed"] : []);
    if (scenario === "current") expect(result).toMatchObject({ outcome: "ok", verdict: { reason: "board_response" } });
    if (scenario === "during claim") expect(result?.outcome).toBe("changed");
  }, 15_000);

  it.each(["none", "parked", "monitored", "receipt only", "older opening", "older receipt only", "older with live wake", "older with wrong source"] as const)("does not lose independent Pi input behind an older superseded board response: %s", async input => {
    const parked = input !== "none";
    const otherOwner = input === "older with live wake" || input === "older with wrong source";
    let expectedMessage: string | undefined;
    const f = await responseWait(false);
    const { companyId, issueId, agentId, holderId: runId, retryId, decisionId } = f;
    const binding = { companyId, issueId, agentId, runId };
    await occupyAgent(f);
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc" } }).where(eq(agents.id, agentId));
    const [original] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board",
      body: "Check the notes", createdAt: new Date("2026-12-17T05:41:00Z") }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "automation", status: "completed",
      reason: "issue_commented", requestedByActorType: "user", requestedByActorId: "board", payload: { issueId, commentId: original.id } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: wake.id, responsibleUserId: "board" }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunResults).set({ resultJson: {
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", attentionRequests: [],
        continuation: { kind: "response_wake", idempotencyKey: randomUUID() } },
      terminal: { runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" },
    } }).where(eq(nativeRunResults.runId, runId));
    const origin = await readNativeBoardResponseWaitOrigin(db, binding);
    expect(origin).not.toBeNull();
    await db.update(statusDecisions).set({ reasonCode: "board_response_wait_superseded", decisionJson: { boardResponseWaitOrigin: origin } })
      .where(eq(statusDecisions.id, decisionId));
    if (parked) {
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "board",
        body: "Now check the changes", createdAt: new Date(input.endsWith("receipt only") ? "2026-12-17T05:42:31Z" : "2026-12-17T05:43:25Z") }).returning();
      expectedMessage = message.id;
      if (input === "monitored") await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 60_000) }).where(eq(issues.id, issueId));
      await db.update(heartbeatRuns).set({ responsibleUserId: "board",
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ wakeCommentId: message.id, wakeCommentIds: [message.id] })}::jsonb`,
        resultJson: sql`${heartbeatRuns.resultJson} || '{"executionRecovery":{"kind":"bootstrap","providerWorkStarted":false}}'::jsonb`,
      }).where(eq(heartbeatRuns.id, retryId));
      await requeueNativePreDispatchInput(db, { companyId, id: retryId });
      const [receipt] = await db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 10 * 60_000) })
        .where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${retryId}`)).returning();
      expect(receipt).toMatchObject({ status: "deferred_issue_execution", payload: { preDispatchInputOnly: true,
        preDispatchSourceRunId: retryId, _paperclipWakeContext: { wakeCommentIds: [message.id] } } });
      if (input.startsWith("older")) {
        // A second failed opening has the same input. Requeue keeps the first
        // receipt rather than minting one with the latest waiter's ID.
        const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retryId));
        const [later] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
          scopeKind: "issue", runtimeMode: "native", status: "failed", invocationSource: "automation", responsibleUserId: "board",
          createdAt: new Date("2026-12-17T06:56:00Z"), startedAt: new Date("2026-12-17T06:56:01Z"), finishedAt: new Date("2026-12-17T06:56:02Z"),
          errorCode: source.errorCode, resultJson: source.resultJson, contextSnapshot: source.contextSnapshot }).returning();
        await requeueNativePreDispatchInput(db, { companyId, id: later.id });
        expect(await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")))).toEqual([{ id: receipt.id }]);
        if (input === "older with live wake") await db.insert(agentWakeupRequests).values({ companyId, agentId, status: "deferred_issue_execution",
          createdAt: receipt.createdAt, source: "assignment", reason: "issue_assigned", payload: { issueId } });
        if (input === "older with wrong source") {
          const [other] = await db.insert(issues).values({ companyId, title: "Different task", status: "done" }).returning();
          const [foreign] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other.id, nativeIssueId: other.id,
            scopeKind: "issue", status: "failed", runtimeMode: "native", contextSnapshot: { issueId: other.id } }).returning();
          await db.update(agentWakeupRequests).set({ idempotencyKey: `continuous-unanswered:${foreign.id}`,
            payload: { ...receipt.payload, preDispatchSourceRunId: foreign.id } }).where(eq(agentWakeupRequests.id, receipt.id));
        }
      }
    }
    expect(await hasCommittedNativeBoardResponseWait(db, binding)).toBe(true);
    const heartbeat = heartbeatService(db);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    const backstop = await heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
    if (parked && !otherOwner && input !== "monitored") expect(backstop?.outcome).toBe("repaired");
    const work = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, inArray(heartbeatRuns.status, ["scheduled_retry", "queued", "running"])));
    expect(work).toEqual(parked && !otherOwner ? [{ status: input === "monitored" ? "scheduled_retry" : "queued" }] : []);
    if (input === "older opening" || input === "older receipt only") {
      const [successor] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued")));
      const [current] = await db.update(issues).set({ executionRunId: successor.id }).where(eq(issues.id, issueId)).returning();
      const opening = await db.transaction(tx => takeParkedInputIntoOpening(tx, current, successor, successor.contextSnapshot ?? {}));
      expect(opening?.parkedInputTaken).toMatchObject({ runId: successor.id, commentIds: [expectedMessage] });
    }
  });

  it.each(["refused", "stopped"] as const)("does not strand a refused retry or override a person's Stop: %s", async scenario => {
    const f = await sweep(scenario);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.retryId))).toHaveLength(0);
    if (scenario === "stopped") {
      expect(f.actions).toHaveLength(0);
      return;
    }
    expect(f.actions).toMatchObject([{ ownerType: "board", cause: "configuration_incomplete", nextAction: expect.stringContaining("Stop the other run") }]);
    expect(f.issue.status).toBe("blocked");
  });

  it.each([["other stale", "Stop the other run"], ["spent", "Stop the other run"], ["not stale", "Select an isolated task workspace"],
    ["secret", "My secrets"]] as const)("gives the board the right step: %s", async (scenario, step) => {
    const f = await sweep(scenario);
    expect(f.actions).toHaveLength(1);
    expect(f.actions[0]).toMatchObject({ ownerType: "board", cause: "configuration_incomplete", evidence: { latestRunId: f.retryId } });
    expect(f.actions[0].nextAction).toContain(step);
    if (scenario !== "secret") expect(f.actions[0].nextAction).not.toMatch(/secret/i);
  });

  it("denies a different tenant and masks support text on the historical latest-run lookup", async () => {
    const f = await sweep("other stale");
    const [action] = f.actions;
    const other = await seed("no retry");
    const marker = `fixture-only-${randomUUID()}`;
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(),
      nextAction: marker, resolutionNote: marker, evidence: { latestRunId: f.retryId, failureSummary: marker } }).where(eq(issueRecoveryActions.id, action.id));
    const inspect = async (companyId: string, supportSession: boolean) => {
      const userId = randomUUID();
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
      const tenant = express();
      tenant.use((req, _res, next) => {
        req.actor = { type: "board", source: "cloud_tenant", userId, companyIds: [companyId], isInstanceAdmin: false, supportSession };
        next();
      });
      tenant.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
      tenant.use(errorHandler);
      return request(tenant).get(`/api/issues/${f.issue.id}/recovery-actions`).query({ inspectSourceRunId: f.retryId, inspectSourceActionId: action.id });
    };
    const denied = await inspect(other.companyId, false);
    expect(denied.status).toBe(404);
    expect(denied.body).toEqual({ error: "Issue not found" });
    const owner = await inspect(f.issue.companyId, false);
    expect(owner.status).toBe(200);
    expect(owner.body.actions).toMatchObject([{ id: action.id, nextAction: marker, evidence: { failureSummary: marker }, resolutionNote: marker }]);
    const support = await inspect(f.issue.companyId, true);
    expect(support.status).toBe(200);
    expect(support.body).toMatchObject({ active: null, actions: [{ id: action.id, nextAction: "Not shown in a Paperclip support session.", resolutionNote: null }] });
    expect(support.body.actions[0].evidence).toEqual({});
    expect(support.body.sourceInspection).toBeUndefined();
    expect(support.text).not.toContain(marker);
  });

  it("reads the stranded action by the run it names, with or without an action ID", async () => {
    const f = await sweep("other stale");
    const url = `/api/issues/${f.issue.id}/recovery-actions`;
    const inspect = (runId: string) => request(app).get(url).query({ inspectSourceRunId: runId });
    const [action] = f.actions;
    expect((await inspect(f.retryId).expect(200)).body.active?.id).toBe(action.id);
    const detail = await inspect(f.retryId).query({ inspectSourceActionId: action.id }).expect(200);
    expect(detail.body.actions).toHaveLength(1);
    expect(detail.body.sourceInspection).toBeUndefined();
    expect((await inspect(f.holderId).expect(200)).body.actions).toEqual([]);
    await inspect(f.retryId).query({ inspectSourceActionId: randomUUID() }).expect(404);
    // A recorded file source remains authoritative, even with a different latest execution.
    await db.update(issueRecoveryActions).set({ evidence: { ...action.evidence, runId: f.holderId } })
      .where(eq(issueRecoveryActions.id, action.id));
    expect((await inspect(f.retryId).expect(200)).body.actions).toEqual([]);
    const source = await inspect(f.holderId).query({ inspectSourceActionId: action.id }).expect(200);
    expect(source.body.sourceInspection).toMatchObject({ runId: f.holderId, actionId: action.id });
  });
});

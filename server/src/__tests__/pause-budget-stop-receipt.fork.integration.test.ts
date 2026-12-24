// test-budget:allow-standalone-db: fork-only deterministic lever for the budget Stop delivery receipt race.
// Pinned evidence: at base 3017a3488a the stale terminal write drops the budget Stop; at the follow-up
// head before this fix an unconfirmed cancellation stamps deliveredAt. Both cases use a real audited
// native cancellation owner and the real terminal/failure writers.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, budgetIncidents, budgetPolicies, companies, costEvents,
  createDb, heartbeatRuns, issues, nativeRunFinalizations, projects } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { cancelNativeSession } from "../services/native-runtime/native-session-executor.js";
import { withCurrentBudgetEnforcement, type BudgetEnforcementScope } from "../services/budgets.js";
import { runCancellationFenceSql } from "../services/heartbeat/run-control.js";
import { pendingBudgetRunIdsForScopeQuery } from "../services/heartbeat/budget-cancellation.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput, type FailHeartbeatRunInput,
  type HeartbeatRunCompletionDependencies } from "../services/heartbeat/run-completion.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../services/heartbeat/run-lifecycle.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "../services/heartbeat/workspaces.js";
import { createAgentIdentityRedactor } from "../services/agent-identity-redaction.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

function completionCallbacks(db: ReturnType<typeof createDb>) {
  const state = createHeartbeatRunState(db);
  const lifecycleDeps = {
    ...state, ...createHeartbeatRunPreparation(db),
    issuesSvc: { addComment: vi.fn(), listReviewAttention: vi.fn() },
    recovery: { escalateStrandedAssignedIssue: vi.fn() },
    companySkills: { completeTestRunForIssue: vi.fn() },
    budgets: { getInvocationBlock: vi.fn(async () => null) },
    treeControlSvc: { getActivePauseHoldGate: vi.fn(async () => null) },
    enqueueWakeup: vi.fn(),
    getCurrentUserRedactionOptions: vi.fn<HeartbeatLifecycleDependencies["getCurrentUserRedactionOptions"]>(async () => ({ enabled: false })),
    getAgentInvokability: vi.fn<HeartbeatLifecycleDependencies["getAgentInvokability"]>(async () => ({ invokable: true })),
    emitTerminalAgentTaskRun: vi.fn(), budgetHooks: {},
  } satisfies HeartbeatLifecycleDependencies;
  const lifecycle = createHeartbeatLifecycle(db, lifecycleDeps);
  return {
    ...state, ...lifecycle,
    setRunStatusIfRunning: vi.fn(lifecycle.setRunStatusIfRunning),
    setWakeupStatus: vi.fn(lifecycle.setWakeupStatus),
    upsertTaskSession: vi.fn(state.upsertTaskSession),
    clearTaskSessions: vi.fn(state.clearTaskSessions),
    classifyAndPersistRunLiveness: vi.fn<HeartbeatRunCompletionDependencies["classifyAndPersistRunLiveness"]>(async run => run),
    completeSkillTestRunForHeartbeatOutcome: vi.fn<HeartbeatRunCompletionDependencies["completeSkillTestRunForHeartbeatOutcome"]>(async () => null),
    refreshContinuationSummaryForRun: vi.fn<HeartbeatRunCompletionDependencies["refreshContinuationSummaryForRun"]>(async () => null),
    findRunIssueComment: vi.fn<HeartbeatRunCompletionDependencies["findRunIssueComment"]>(async () => null),
    findLatestCompletedFinalAgentMessage: vi.fn<HeartbeatRunCompletionDependencies["findLatestCompletedFinalAgentMessage"]>(async () => null),
    finalizeIssueCommentPolicy: vi.fn<HeartbeatRunCompletionDependencies["finalizeIssueCommentPolicy"]>(async () => ({ outcome: "not_applicable", queuedRun: null })),
    handleIssueReviewPathDisposition: vi.fn<HeartbeatRunCompletionDependencies["handleIssueReviewPathDisposition"]>(async () => undefined),
    handleRunLivenessContinuation: vi.fn<HeartbeatRunCompletionDependencies["handleRunLivenessContinuation"]>(),
    handleSuccessfulRunHandoff: vi.fn<HeartbeatRunCompletionDependencies["handleSuccessfulRunHandoff"]>(),
    updateRuntimeState: vi.fn<HeartbeatRunCompletionDependencies["updateRuntimeState"]>(),
    scheduleBoundedRetryForRun: vi.fn<HeartbeatRunCompletionDependencies["scheduleBoundedRetryForRun"]>(),
    scheduleInteractionContinuationInfrastructureRetryIfEligible: vi.fn<HeartbeatRunCompletionDependencies["scheduleInteractionContinuationInfrastructureRetryIfEligible"]>(async () => null),
    timerClaimWasFirstHeartbeat: vi.fn<HeartbeatRunCompletionDependencies["timerClaimWasFirstHeartbeat"]>(() => undefined),
    releaseIssueExecutionAndPromote: vi.fn<HeartbeatRunCompletionDependencies["releaseIssueExecutionAndPromote"]>(async () => undefined),
    finalizeAgentStatus: vi.fn<HeartbeatRunCompletionDependencies["finalizeAgentStatus"]>(async () => undefined),
    enqueueWakeup: vi.fn<HeartbeatRunCompletionDependencies["enqueueWakeup"]>(),
    issuesSvc: { addComment: vi.fn<HeartbeatRunCompletionDependencies["issuesSvc"]["addComment"]>() },
    recovery: { reconcileLegacyContinuation: vi.fn<HeartbeatRunCompletionDependencies["recovery"]["reconcileLegacyContinuation"]>(), reconcileResolvedDependencyWakeBackstop: vi.fn<HeartbeatRunCompletionDependencies["recovery"]["reconcileResolvedDependencyWakeBackstop"]>() },
    getCurrentUserRedactionOptions: lifecycleDeps.getCurrentUserRedactionOptions,
    budgetHooks: {},
    runLogStore: { finalize: vi.fn<HeartbeatRunCompletionDependencies["runLogStore"]["finalize"]>(async () => ({ bytes: 123, sha256: "log-hash", compressed: true })) },
    traceStore: { finalize: vi.fn<HeartbeatRunCompletionDependencies["traceStore"]["finalize"]>() },
    processRunCancellationSettlements: new Map(),
    failedProcessRunCancellations: new Map(),
  } satisfies HeartbeatRunCompletionDependencies;
}

suite("a budget Stop receipt is committed only with a confirmed, audited native Stop", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-pause-budget-receipt-");
    db = createDb(temporary.connectionString);
    await db.execute(sql.raw(`create table budget_receipt_order (seq serial primary key, step text not null)`));
    await db.execute(sql.raw(`create sequence budget_receipt_signal`));
  }, 60_000);
  afterAll(async () => {
    await db.execute(sql.raw(`drop table if exists budget_receipt_order`));
    await db.execute(sql.raw(`drop sequence if exists budget_receipt_signal`));
    await temporary?.cleanup();
    vi.unstubAllEnvs();
  });

  async function newCompanyAgent() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip",
      issuePrefix: `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: `Coder ${agentId.slice(0, 4)}`, role: "engineer",
      status: "running", lifecycleState: "ready", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-opus-5-5", piRpcThinkingLevel: "high" },
      permissions: {}, runtimeConfig: { heartbeat: { enabled: false } } });
    return { companyId, agentId };
  }

  async function nativeRunningRun(companyId: string, agentId: string, projectId?: string) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, ...(projectId ? { projectId } : {}) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, issueId,
      status: "running", invocationSource: "on_demand", runtimeMode: "native", runtimeModeResolvedAt: new Date(),
      scopeKind: "issue", startedAt: new Date(), contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    return { issueId, runId };
  }

  async function budgetScope(companyId: string, agentId: string): Promise<BudgetEnforcementScope> {
    const [project] = await db.insert(projects).values({ companyId, name: "Over budget" }).returning();
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.assigneeAgentId, agentId));
    const [policy] = await db.insert(budgetPolicies).values({ companyId, scopeType: "project", scopeId: project!.id,
      windowKind: "lifetime", amount: 1, hardStopEnabled: true, isActive: true, enforcementVersion: 1 }).returning();
    await db.insert(costEvents).values({ companyId, agentId, projectId: project!.id, provider: "test", model: "overrun",
      inputTokens: 1, outputTokens: 1, costCents: 2, occurredAt: new Date() });
    await db.insert(budgetIncidents).values({ companyId, policyId: policy!.id, scopeType: "project",
      scopeId: project!.id, metric: "billed_cents", windowKind: "lifetime",
      windowStart: new Date(Date.now() - 86_400_000), windowEnd: new Date(Date.now() + 86_400_000),
      thresholdType: "hard", amountLimit: 1, amountObserved: 2, createdAt: new Date(Date.now() - 60_000) });
    return { companyId, scopeType: "project", scopeId: project!.id,
      enforcement: { policyId: policy!.id, version: 1 } };
  }

  it("keeps the budget intent and stamps delivery after a real audited owner when the stale terminal write loses to the budget fence", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    const { companyId, agentId } = await newCompanyAgent();
    const scope = await budgetScope(companyId, agentId);
    const { issueId, runId } = await nativeRunningRun(companyId, agentId, scope.scopeId);

    // The real native cancellation owner acknowledges before any provider turn, writing both audit rows.
    const ack = await cancelNativeSession(runId, "Paused by a person", {
      db, scope: "run", beforeProviderTurn: true, ackWaitMs: 0,
    });
    expect(ack).toMatchObject({ dispatched: false });
    const audits = await db.select({ id: activityLog.id, action: activityLog.action }).from(activityLog)
      .where(eq(activityLog.runId, runId));
    const intentAudit = audits.find(row => row.action === "native.cancellation_intent_recorded");
    const ackAudit = audits.find(row => row.action === "native.cancellation_dispatch_acknowledged");
    expect(intentAudit).toBeDefined();
    expect(ackAudit).toBeDefined();
    const [before] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const nativeIntent = (before?.result as { nativeCancellation?: Record<string, unknown> } | null)?.nativeCancellation;
    expect(nativeIntent).toMatchObject({ schema: "paperclip.native-cancellation.v1", companyId, issueId, runId,
      scope: "run", reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: false,
      beforeProviderTurn: true, intentAuditId: intentAudit!.id, acknowledgementAuditId: ackAudit!.id });

    await db.execute(sql`delete from budget_receipt_order`);
    await db.execute(sql`select setval('budget_receipt_signal', 1, true)`);
    const suffix = runId.replace(/-/g, "");
    const fn = `hold_receipt_${suffix}`, trigger = `hold_receipt_${suffix}`;
    await db.execute(sql.raw(`create function ${fn}() returns trigger language plpgsql as $$
      declare released boolean; started timestamptz := clock_timestamp(); begin
      if current_query() ilike 'update "heartbeat_runs" set "status" =%' then
        insert into budget_receipt_order(step) values ('terminal-write-waiting');
        perform nextval('budget_receipt_signal');
        loop
          execute 'select exists (select 1 from budget_receipt_order where step = ''budget-fence-committed'')' into released;
          exit when released;
          if clock_timestamp() - started > interval '15 seconds' then
            raise exception 'lever: budget fence did not commit while the stale terminal write waited';
          end if;
          perform pg_sleep(0.01);
        end loop;
      end if; return null; end $$;`));
    await db.execute(sql.raw(`create trigger ${trigger} before update on heartbeat_runs for each statement execute function ${fn}()`));

    let stop: Promise<{ status?: string } | unknown> | undefined;
    try {
      // cancelRun takes its pre-fence snapshot, records its own operator fence, and reaches
      // its terminal status update. The statement trigger holds it before it can lock rows.
      stop = heartbeatService(db).cancelRun(runId, "Paused by a person").catch(error => error);
      // The trigger's INSERT uses the serial sequence before it waits, so the
      // uncommitted transaction is observable immediately without a row lock.
      await vi.waitFor(async () => {
        const [observed] = await db.execute<{ last_value: string }>(sql`select last_value::text as last_value from budget_receipt_signal`);
        expect(Number(observed?.last_value ?? 0)).toBeGreaterThan(1);
      }, { timeout: 5_000 });
      const [stale] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(stale?.status).toBe("running");
      expect((stale?.result as { startupCancellation?: { budgetEnforcement?: unknown } } | null)
        ?.startupCancellation?.budgetEnforcement).toBeUndefined();

      // The budget fence commits while the stale terminal write is still waiting.
      const fenced = await withCurrentBudgetEnforcement(db, scope, async tx => await tx.update(heartbeatRuns).set({
        resultJson: runCancellationFenceSql({ cancellation: requestedRunCancellation({}, "Cancelled due to budget pause"),
          errorCode: "cancelled", preserveCancellation: true, budgetEnforcement: scope }),
      }).where(eq(heartbeatRuns.id, runId)).returning({ id: heartbeatRuns.id }));
      expect(fenced).toHaveLength(1);
      const [whileWaiting] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(whileWaiting?.status).toBe("running");
      expect((whileWaiting?.result as { startupCancellation?: { budgetEnforcement?: Record<string, unknown> } } | null)
        ?.startupCancellation?.budgetEnforcement).toMatchObject({ companyId, scopeType: scope.scopeType,
          scopeId: scope.scopeId, policyId: scope.enforcement!.policyId, version: scope.enforcement!.version });
      await db.execute(sql`insert into budget_receipt_order(step) values ('budget-fence-committed')`);
      await stop;
    } finally {
      await db.execute(sql`insert into budget_receipt_order(step)
        select 'budget-fence-committed' where not exists (select 1 from budget_receipt_order where step = 'budget-fence-committed')`);
      await stop;
      await db.execute(sql.raw(`drop trigger if exists ${trigger} on heartbeat_runs`));
      await db.execute(sql.raw(`drop function if exists ${fn}()`));
    }

    const steps = await db.execute<{ step: string; seq: number }>(sql`select step, seq from budget_receipt_order
      where step in ('terminal-write-waiting', 'budget-fence-committed') order by seq`);
    const waiting = steps.find(row => row.step === "terminal-write-waiting");
    const committed = steps.find(row => row.step === "budget-fence-committed");
    expect(waiting).toBeDefined();
    expect(committed).toBeDefined();
    expect(waiting!.seq).toBeLessThan(committed!.seq);

    const [row] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const intent = (row?.result as { startupCancellation?: { budgetEnforcement?: Record<string, unknown> },
      nativeCancellation?: Record<string, unknown> } | null)?.startupCancellation?.budgetEnforcement;
    expect(row?.status).toBe("cancelled");
    expect(intent).toMatchObject({ companyId, scopeType: scope.scopeType, scopeId: scope.scopeId,
      policyId: scope.enforcement!.policyId, version: scope.enforcement!.version, deliveredAt: expect.any(String) });
    expect((row?.result as { nativeCancellation?: Record<string, unknown> } | null)?.nativeCancellation)
      .toMatchObject({ dispatchState: "acknowledged", dispatched: false, beforeProviderTurn: true,
        intentAuditId: intentAudit!.id, acknowledgementAuditId: ackAudit!.id });
  }, 90_000);

  it("keeps a budget Stop pending after an unacknowledged failure cancellation", async () => {
    const [company] = await db.insert(companies).values({ name: "Completion",
      issuePrefix: `C${randomUUID().slice(0, 6).toUpperCase()}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Completing agent", adapterType: "process" }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company!.id, agentId: agent!.id,
      source: "on_demand", status: "claimed" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id,
      wakeupRequestId: wake!.id, status: "running", runtimeMode: "native", runtimeModeResolvedAt: new Date() }).returning();
    const scope: BudgetEnforcementScope = { companyId: company!.id, scopeType: "agent", scopeId: agent!.id };
    const fenced = await withCurrentBudgetEnforcement(db, scope, async tx => await tx.update(heartbeatRuns).set({
      resultJson: runCancellationFenceSql({ cancellation: requestedRunCancellation({}, "Cancelled due to budget pause"),
        errorCode: "cancelled", preserveCancellation: true, budgetEnforcement: scope }),
    }).where(eq(heartbeatRuns.id, run!.id)).returning({ id: heartbeatRuns.id }));
    expect(fenced).toHaveLength(1);

    const controller = new AbortController();
    controller.abort();
    const input: CompleteHeartbeatRunInput = {
      run, agent: agent!, issueId: null, issueRef: null, signal: controller.signal,
      output: { handle: { store: "local_file", logRef: "test-log" }, outputProgressState: { pending: { bytes: 7 } },
        flushOutputProgress: vi.fn(async () => {}), stdoutExcerpt: "answer", stderrExcerpt: "diagnostic" },
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null,
        taskKey: "completion-task", configuredModel: "test-model",
        sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent!.adapterType,
          effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null,
          environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }) },
      readFailureReportSecrets: () => [],
      adapterResult: { exitCode: 0, signal: null, timedOut: false, sessionId: "provider-session",
        sessionParams: { sessionId: "provider-session" }, usage: { inputTokens: 20, cachedInputTokens: 5, outputTokens: 8 },
        usageBasis: "per_run", costUsd: 0.01, provider: "test", model: "test-model",
        resultJson: { finalResponse: "Completed the work." } },
      sessionCodec: getAdapterSessionCodec(agent!.adapterType), taskSessionForRun: null,
      sessionCompaction: { rotate: false, reason: null }, configFreshnessResultMetadata: { version: 1 },
      runLedgerScope: {}, currentUserRedactionOptions: { enabled: false }, providerTraceCapture: true,
      onProviderTraceFinalized: vi.fn(), issueContext: null, onLog: vi.fn(async () => {}),
    };
    const failure: FailHeartbeatRunInput = { ...input, runId: run!.id,
      err: new Error("provider failed after budget fence"),
      identityRedactor: createAgentIdentityRedactor("private-identity-material"),
      requiredWorkspaceRestoreEvidence: {}, legacyAdapterEntered: true,
      goalCheckpointSession: { current: null }, previousSessionDisplayId: "previous-session", taskSession: null };
    await createHeartbeatRunCompletion(db, completionCallbacks(db)).failRun(failure);

    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    const intent = (after?.resultJson as { startupCancellation?: { budgetEnforcement?: Record<string, unknown> } } | null)
      ?.startupCancellation?.budgetEnforcement;
    expect(after?.status).toBe("cancelled");
    expect(after?.resultJson).not.toHaveProperty("nativeCancellation");
    expect(intent).toMatchObject({ ...scope });
    expect(intent?.deliveredAt).toBeUndefined();
    const pending = await pendingBudgetRunIdsForScopeQuery(db, scope);
    expect(pending.map(row => row.id)).toContain(run!.id);
  }, 60_000);
});

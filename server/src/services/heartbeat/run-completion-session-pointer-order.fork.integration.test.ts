// test-budget:allow-standalone-db: exercises completeRun/failRun against a disposable Postgres database and records the task session pointer visible at the issue-release boundary.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { Db } from "@paperclipai/db";
import { agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import * as usageReceipts from "../usage-receipts.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { NativeProviderStateIncompatibleError } from "../../vendor/paperclip-runner/index.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunPreparation } from "./run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput, type FailHeartbeatRunInput, type HeartbeatRunCompletionDependencies } from "./run-completion.js";

vi.mock("../live-events.js", () => ({ publishLiveEvent: vi.fn() }));
vi.mock("../run-failure-report.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../run-failure-report.js")>();
  return { ...actual, reportRunFailure: vi.fn(actual.reportRunFailure) };
});

type Dependencies = HeartbeatRunCompletionDependencies;
type TaskSessionRow = Awaited<ReturnType<ReturnType<typeof createHeartbeatRunState>["getTaskSession"]>> | null;
function callbacks(db: Db) {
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
    classifyAndPersistRunLiveness: vi.fn<Dependencies["classifyAndPersistRunLiveness"]>(async run => run),
    completeSkillTestRunForHeartbeatOutcome: vi.fn<Dependencies["completeSkillTestRunForHeartbeatOutcome"]>(async () => null),
    refreshContinuationSummaryForRun: vi.fn<Dependencies["refreshContinuationSummaryForRun"]>(async () => null),
    findRunIssueComment: vi.fn<Dependencies["findRunIssueComment"]>(async () => null),
    findLatestCompletedFinalAgentMessage: vi.fn<Dependencies["findLatestCompletedFinalAgentMessage"]>(async () => null),
    finalizeIssueCommentPolicy: vi.fn<Dependencies["finalizeIssueCommentPolicy"]>(async () => ({ outcome: "not_applicable", queuedRun: null })),
    handleIssueReviewPathDisposition: vi.fn<Dependencies["handleIssueReviewPathDisposition"]>(async () => undefined),
    handleRunLivenessContinuation: vi.fn<Dependencies["handleRunLivenessContinuation"]>(),
    handleSuccessfulRunHandoff: vi.fn<Dependencies["handleSuccessfulRunHandoff"]>(),
    updateRuntimeState: vi.fn<Dependencies["updateRuntimeState"]>(),
    scheduleBoundedRetryForRun: vi.fn<Dependencies["scheduleBoundedRetryForRun"]>(),
    scheduleInteractionContinuationInfrastructureRetryIfEligible: vi.fn<Dependencies["scheduleInteractionContinuationInfrastructureRetryIfEligible"]>(async () => null),
    timerClaimWasFirstHeartbeat: vi.fn<Dependencies["timerClaimWasFirstHeartbeat"]>(() => undefined),
    releaseIssueExecutionAndPromote: vi.fn<Dependencies["releaseIssueExecutionAndPromote"]>(async () => undefined),
    finalizeAgentStatus: vi.fn<Dependencies["finalizeAgentStatus"]>(async () => undefined),
    enqueueWakeup: vi.fn<Dependencies["enqueueWakeup"]>(),
    issuesSvc: { addComment: vi.fn<Dependencies["issuesSvc"]["addComment"]>() },
    recovery: { reconcileLegacyContinuation: vi.fn<Dependencies["recovery"]["reconcileLegacyContinuation"]>(), reconcileResolvedDependencyWakeBackstop: vi.fn<Dependencies["recovery"]["reconcileResolvedDependencyWakeBackstop"]>() },
    getCurrentUserRedactionOptions: lifecycleDeps.getCurrentUserRedactionOptions,
    budgetHooks: {},
    runLogStore: { finalize: vi.fn<Dependencies["runLogStore"]["finalize"]>(async () => ({ bytes: 123, sha256: "log-hash", compressed: true })) },
    traceStore: { finalize: vi.fn<Dependencies["traceStore"]["finalize"]>() },
    processRunCancellationSettlements: new Map<string, { settled: Promise<void>; failed: boolean }>(),
    failedProcessRunCancellations: new Map<string, { settled: Promise<void>; failed: boolean }>(),
  } satisfies Dependencies;
}

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("native first-run session pointer at the issue-release boundary (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    vi.spyOn(usageReceipts, "indexPendingUsageReceipts").mockResolvedValue(new Map());
    vi.spyOn(usageReceipts, "recoverPendingRunUsageReceipts").mockResolvedValue([]);
    database = await startEmbeddedPostgresTestDatabase("paperclip-heartbeat-session-pointer-order");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database.cleanup(); vi.restoreAllMocks(); });

  async function fixture(patch: Partial<typeof heartbeatRuns.$inferInsert> = {}, onRelease?: () => Promise<void>) {
    const [company] = await db.insert(companies).values({ name: "Session pointer order", issuePrefix: `S${randomUUID().replaceAll("-", "").slice(0, 8).toUpperCase()}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Native worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand", status: "claimed" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: company.id, agentId: agent.id, wakeupRequestId: wake.id, status: "running", runtimeMode: "native", ...patch,
    }).returning();
    const deps = callbacks(db);
    const controller = new AbortController();
    const taskKey = randomUUID(), nativeSessionId = randomUUID();
    const input: CompleteHeartbeatRunInput = {
      run, agent, issueId: null, issueRef: null, signal: controller.signal,
      output: { handle: { store: "local_file", logRef: "test-log" }, outputProgressState: { pending: { bytes: 7 } }, flushOutputProgress: vi.fn(async () => {}), stdoutExcerpt: "answer", stderrExcerpt: "diagnostic" },
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey, configuredModel: "test-model",
        sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent.adapterType, effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }),
      },
      readFailureReportSecrets: () => [],
      adapterResult: { exitCode: 1, signal: null, timedOut: false, errorMessage: "Native session failed", errorCode: "adapter_failed", sessionId: nativeSessionId, sessionDisplayId: nativeSessionId, sessionParams: { sessionId: nativeSessionId }, provider: "test", model: "test-model", resultJson: { finalResponse: "Failed." } },
      sessionCodec: getAdapterSessionCodec(agent.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null }, configFreshnessResultMetadata: { version: 1 }, runLedgerScope: {}, currentUserRedactionOptions: { enabled: false }, providerTraceCapture: true, onProviderTraceFinalized: vi.fn(), issueContext: null, onLog: vi.fn(async () => {}),
    };
    if (onRelease) deps.releaseIssueExecutionAndPromote = vi.fn(async () => { await onRelease(); });
    const completion = createHeartbeatRunCompletion(db, deps);
    const failure = (err: unknown): FailHeartbeatRunInput => ({ ...input, runId: run.id, err, identityRedactor: createAgentIdentityRedactor("private-identity-material"), requiredWorkspaceRestoreEvidence: {}, legacyAdapterEntered: true, goalCheckpointSession: { current: null }, previousSessionDisplayId: null, taskSession: null });
    return { company, run, agent, wake, deps, input, completion, failure, taskKey, nativeSessionId };
  }

  it("persists a failed native first run's session pointer before the issue is released", async () => {
    let pointerAtRelease: TaskSessionRow = null;
    const f = await fixture({}, async () => {
      // What a run admitted in the release window reads while preparing its session.
      pointerAtRelease = await f.deps.getTaskSession(f.company.id, f.agent.id, f.agent.adapterType, f.taskKey);
    });
    await f.completion.completeRun(f.input);
    expect(pointerAtRelease).toMatchObject({
      lastRunId: f.run.id,
      sessionParamsJson: { sessionId: f.nativeSessionId },
      sessionDisplayId: f.nativeSessionId,
    });
  });

  it("keeps a successful first native run's pointer unchanged", async () => {
    const f = await fixture();
    f.input.adapterResult = { ...f.input.adapterResult, exitCode: 0, errorMessage: null, errorCode: undefined, resultJson: { finalResponse: "Done." } };
    await f.completion.completeRun(f.input);
    const pointer = await f.deps.getTaskSession(f.company.id, f.agent.id, f.agent.adapterType, f.taskKey);
    expect(pointer).toMatchObject({
      lastRunId: f.run.id,
      sessionParamsJson: { sessionId: f.nativeSessionId },
      sessionDisplayId: f.nativeSessionId,
      lastError: null,
    });
  });

  /** A native first run whose own checkpoint names the session it opened (or, for `checkpointOf`, another run's). */
  function openedFirstRun(checkpointOf?: string) {
    const id = randomUUID(), sessionId = randomUUID();
    return { id, sessionId, runPatch: { id, nativeSessionId: sessionId,
      runnerProfileJson: { sessionCheckpoint: { identity: { runId: checkpointOf ?? id, sessionId }, providerSessionId: sessionId } } } };
  }

  it("saves a failed native first run's session pointer before failRun releases the issue", async () => {
    const firstRun = openedFirstRun();
    const atRelease: TaskSessionRow[] = [];
    const f = await fixture(firstRun.runPatch, async () => {
      atRelease.push(await f.deps.getTaskSession(f.company.id, f.agent.id, f.agent.adapterType, f.taskKey));
    });
    await f.completion.failRun(f.failure(new Error("Native session failed after it opened")));
    expect(atRelease).toHaveLength(1);
    expect(atRelease[0]).toMatchObject({ lastRunId: firstRun.id, sessionParamsJson: { sessionId: firstRun.sessionId } });
  });

  it("saves no pointer for a failed first run whose session cannot be resumed", async () => {
    const firstRun = openedFirstRun();
    const atRelease: TaskSessionRow[] = [];
    const f = await fixture(firstRun.runPatch, async () => {
      atRelease.push(await f.deps.getTaskSession(f.company.id, f.agent.id, f.agent.adapterType, f.taskKey));
    });
    await f.completion.failRun(f.failure(new NativeProviderStateIncompatibleError("saved provider state is not restorable")));
    const after = await f.deps.getTaskSession(f.company.id, f.agent.id, f.agent.adapterType, f.taskKey);
    expect({ atRelease, after }).toEqual({ atRelease: [null], after: null });
  });

  it("does not use a checkpoint that names another run", async () => {
    const firstRun = openedFirstRun(randomUUID());
    const f = await fixture(firstRun.runPatch);
    await f.completion.failRun(f.failure(new Error("Native session failed after another run's checkpoint")));
    expect(await f.deps.getTaskSession(f.company.id, f.agent.id, f.agent.adapterType, f.taskKey)).toBeNull();
  });

  it("leaves no session pointer when a native run never opened a session", async () => {
    const f = await fixture({ nativeSessionId: randomUUID(), runnerProfileJson: {} });
    await f.completion.failRun(f.failure(new Error("Native session failed before open")));
    const pointer = await f.deps.getTaskSession(f.company.id, f.agent.id, f.agent.adapterType, f.taskKey);
    expect(pointer).toBeNull();
  });
});

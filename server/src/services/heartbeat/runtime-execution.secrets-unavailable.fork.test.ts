import { armCrashPointForTest } from "@paperclipai/shared/crash-points";
import { NativeControllerRecoveryWaitingError } from "../native-runtime/native-controller-recovery.js";
import { finalizeNativeRun } from "../native-runtime/native-run-finalizer.js";
import * as finalizer from "../native-runtime/native-run-finalizer.js";
import * as secretStore from "../run-secret-redaction.js";
import { createHeartbeatRunOutput, runOutputWithheld, WITHHELD_RUN_OUTPUT } from "./run-output.js";
import { scheduledIssueMonitorWait } from "../issue-monitors.js";
import { createNativeUsageDelivery } from "../native-runtime/native-usage-delivery.js";
import { flushBudgetEvaluationWork } from "../budgets.js";
import { NativeSessionCloseUnrecoverableError, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, budgetPolicies, companies, completionContracts, nativeRunResults, costEvents, agentWakeupRequests, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, heartbeatRuns, issueRecoveryActions, issues, executionWorkspaces, nativeRunFinalizations, plugins, runUsageReceipts, statusDecisions, workspaceOperations, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { reconcileNativeFinalizations } from "../native-runtime/native-finalization-reconciler.js";
import { afterAll, beforeAll, beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { createRunPreparationTiming, measureRunPhase, measureWorkspaceSyncPhase, withRunExecutionTiming } from "../execution-preparation-timing.js";
import { recoveryPostgresSupport as support, startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { createPluginWorkspaceFixture } from "../../__tests__/helpers/plugin-workspaces.js";
import type { PluginWorkspaceParams } from "@paperclipai/plugin-sdk";
import * as pluginWorkspaces from "../plugin-workspaces.js";
import * as legacyRecovery from "../legacy-execution-recovery.js";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { createAdapterExecutionControl } from "../adapter-execution-control.js";
import { executionWorkspaceService } from "../execution-workspaces.js";
import { workspaceOperationService } from "../workspace-operations.js";
import { instanceSettingsService } from "../instance-settings.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../run-secret-redaction.js";
import { executePaperclipNativeSession, NativeCancellationPendingRecoveryError, NativeControllerDetachedForRestartError, nativeSessionFailureSourceCode, nativeSessionFailureDisposition } from "../native-runtime/native-session-executor.js";
import { NativeRunnerOwnershipUnverifiedError } from "../native-runtime/native-runner-ownership.js";
import { NativeWorkspaceFinalizationBusyError, NativeWorkspaceFinalizationOwnershipLostError } from "../native-runtime/native-workspace-finalization-ownership.js";
import { resumeNativeWorkspaceFinalization } from "../native-runtime/native-workspace-finalizer.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { buildNativeExecutionInput } from "../native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "../native-runtime/runtime-context.test-fixture.js";
import { createHeartbeatRunState } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";
import { revokeHeartbeatRunGatewayTokens } from "./run-preparation.js";
import { executeHeartbeatRuntime, type HeartbeatRuntimeExecutionInput } from "./runtime-execution.js";
import { liveNativeFinalizationReserved } from "../native-runtime/live-native-finalization.js";
import { onNativeWorkspaceFinalizationRelease } from "../native-workspace-finalization-notifications.js";
import { withNativeWorkspaceFinalizationOwnership } from "../native-runtime/native-workspace-finalization-ownership.js";
import { prepareNativeHeartbeatRun } from "../native-runtime/prepare-native-run.js";
import { buildNativeCompletionContract } from "../native-runtime/completion-contracts.js";
import { currentNativeControllerIdentity } from "../native-runtime/native-restart-recovery.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../native-runtime/completion-contracts.js";
import type { ControlPlanePort, NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
const postResultProvider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async original => ({
  ...await original<typeof import("../../vendor/paperclip-runner/index.js")>(), executeNativeSession: postResultProvider.execute,
}));

// Keep real accounting, workspace barriers, and task-session persistence. Providers
// and gateway delivery are external boundaries; browser acceptance covers their wiring.
vi.mock("../native-runtime/native-session-executor.js", async original => ({
  ...await original<typeof import("../native-runtime/native-session-executor.js")>(),
  executePaperclipNativeSession: vi.fn(),
}));
vi.mock("./run-preparation.js", async original => ({
  ...await original<typeof import("./run-preparation.js")>(),
  buildPaperclipRuntimeMcpServers: vi.fn(async () => []),
  createAdapterRuntimeToolAccess: vi.fn(() => null),
  createManagedMcpRunConfig: vi.fn(async () => null),
  revokeHeartbeatRunGatewayTokens: vi.fn(async () => {}),
}));

describe.skipIf(!support.supported)("a native run whose registered secrets cannot be read during live settlement", () => {
  let database: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: Db;
  let home: string;
  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-runtime-execution-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    database = await startRecoveryPostgres("paperclip-runtime-secrets-unavailable");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); vi.unstubAllEnvs(); if (home) await rm(home, { recursive: true, force: true }); });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    vi.clearAllMocks();
    vi.mocked(executePaperclipNativeSession).mockResolvedValue({ exitCode: 0, signal: null, timedOut: false });
  });

  async function fixture(native = false, provider: "codex" | "grok_bot" | "openai_dot" = "codex") {
    const [company] = await db.insert(companies).values({ name: "Runtime execution", issuePrefix: "EXE" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Executing agent", status: "running", adapterType: native ? "paperclip_runner" : "process", adapterConfig: provider === "codex" ? { provider } : { provider, lifecycleMode: "per_turn", allowUnmeteredProvider: true, [provider === "grok_bot" ? "externalBindingId" : "dotBindingId"]: randomUUID() } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Complete this task", assigneeAgentId: agent.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id, scopeKind: "issue", status: "running", runtimeMode: native ? "native" : "legacy" }).returning();
    const state = createHeartbeatRunState(db);
    const executionControl = createAdapterExecutionControl();
    const adapter = { type: "process", label: "Test process", testEnvironment: vi.fn(), execute: vi.fn<HeartbeatRuntimeExecutionInput["runtime"]["adapter"]["execute"]>(async () => ({ exitCode: 0, signal: null, timedOut: false })) };
    let instructionSave: Record<string, unknown> | null = null;
    const nativeExecution = native ? buildNativeExecutionInput({
      companyId: company.id, agentId: agent.id, runId: run.id, issue,
      taskPrompt: issue.title, workspace: { id: run.id, cwd: home, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: null, provider, runtimeContext: nativeRuntimeContextFixture(),
      dotBinding: { bindingId: randomUUID(), bindingGeneration: 1, companyId: company.id, agentId: agent.id, acceptByUnixMs: Date.now() + 60_000, expiresAtUnixMs: Date.now() + 120_000 },
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: (CONTROL_PLANE_CONFORMANCE_RESULT as { schema: string }).schema, contract: { revision: "1", objective: issue.title, criteria: [{ id: "output", requirement: issue.title }] } },
    }) : null;
    const input: HeartbeatRuntimeExecutionInput = {
      run, agent, options: {},
      task: { issueRef: issue, issueContext: null, context: {}, issueId: issue.id, taskKey: issue.id, executionContinuation: null },
      runtime: { nativeExecution, nativeRunnerInstanceId: native ? randomUUID() : null, getNativeFreshSessionHandoff: undefined,
        nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: native, grokEnabled: true, dotEnabled: true, runtimeConfig: {}, adapterConfig: agent.adapterConfig, agent, issue, target: null, workspaceId: null }),
        adapter, runtimeForAdapter: { taskKey: issue.id, sessionId: null, sessionParams: null, sessionDisplayId: null }, getFreshSessionHandoff: undefined, runOptions: {},
      },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { baseCwd: home, cwd: home, source: "agent_home", projectId: null, workspaceId: null, repoUrl: null, repoRef: null, strategy: "project_primary", branchName: null, worktreePath: null, warnings: [], created: false, branchCreatedByRuntime: false },
        executionTarget: null, nativeWorkspaceSync: null, workspaceRestoreSource: undefined, remoteExecution: null,
        workspaceOperationRecorder: workspaceOperationService(db).createRecorder({ companyId: company.id, heartbeatRunId: run.id, issueId: issue.id }),
      },
      config: { runtimeConfig: {}, resolvedConfig: {}, managedAiRuntime: undefined,
        resolvedInstanceSettings: { experimental: { enableWorkspaceBranchReconcileForward: false, enableWorkspaceDirtyQuarantineRepair: false } },
        configuredTaskEnvironment: {}, adapterEnv: {}, agentIdentity: undefined, runtimeEnv: {}, useHostGitHub: false, githubSelection: { configured: false },
      },
      session: { runtimeSessionParamsForAdapter: null, configuredModel: null,
        sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent.adapterType, effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }), goalCheckpointSession: { current: null },
      },
      instructions: { instructionCopy: null, getInstructionSave: () => instructionSave, nativeInstructionWorkingCopy: () => undefined,
        collectStoppedInstructions: async () => { instructionSave = { state: "saved", revisionId: "during-execution" }; },
        nativeInstructionReservation: null, releaseInstructionCopy: vi.fn(async () => {}),
      },
      trace: { providerTraceCapture: null, nativeRunnerPreparationSpans: [], attestedQuestionResponseAtMs: null, attemptStartedAtMs: Date.now(), environmentAcquireStartedAtMs: Date.now(), environmentRealizeEndedAtMs: Date.now() },
      control: { executionControl, executionPhaseContext: { onExecutionPhase: executionControl.phases.enter },
        dispatchResolvedInteractionContinuationWithAtomicGate: async dispatch => ({ dispatched: true, resultPromise: dispatch(vi.fn()) }),
      },
      output: { identityRedactor: createAgentIdentityRedactor(), appendIdentityRedactedLog: vi.fn(async () => {}), onLog: vi.fn(async () => {}), onAdapterEvent: vi.fn(async () => {}), onAdapterMeta: vi.fn(async () => {}) },
      services: { ...state, executionWorkspacesSvc: executionWorkspaceService(db), instanceSettings: instanceSettingsService(db),
        envOrchestrator: { releaseForRun: vi.fn() }, cancelRunInternal: vi.fn(), enqueueWakeup: vi.fn(),
        persistRunProcessMetadata: vi.fn(), recordCurrentHeartbeatRunRuntimeProgress: vi.fn(), dispatchPendingNativeStatusWakeups: vi.fn(),
      },
      effects: { onUsageCaptureReady: vi.fn(), onNativeDispatchStarted: vi.fn(), onTaskSessionPublicationReady: vi.fn(), onLegacyAdapterEntered: vi.fn(), onWorkspaceRestoreFailure: vi.fn(), onProviderResourceDisposition: vi.fn(), onNativeWorkspaceFinalizeScheduled: vi.fn(), onNativeSessionResumeScheduled: vi.fn(), onNativeOwnershipHeld: vi.fn() },
    };
    return { input, adapter, run };
  }

  const restoreKeyFile = (original: string | undefined) => {
    if (original === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = original;
  };
  const read = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(rows => rows[0]!);
  const finalizationOf = (runId: string) => db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
  const storedResultOf = (runId: string) => db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId)).then(rows => rows[0]!);

  /**
   * A native run through the real heartbeat, the real control-plane port and the real secret store. The runner posts its
   * accepted result (a unique marker as the summary) and the live settlement then reads the run's registered secrets,
   * which are made unreadable by `fault` just after the result was accepted.
   */
  async function liveRun(fault: "key-file" | "malformed-record" | "malformed-record-with-tool-copy") {
    const marker = `LIVE-SETTLEMENT-MARKER-${randomUUID()}`;
    const { input } = await fixture(true);
    const issue = input.task.issueRef!;
    const [run] = await db.update(heartbeatRuns).set({ nativeIssueId: issue.id, contextSnapshot: { issueId: issue.id }, costAccountingPending: true }).where(eq(heartbeatRuns.id, input.run.id)).returning();
    input.run = run;
    const executionSchema = input.runtime.nativeExecution!.schema;
    const prepared = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issue.id));
    const completion = buildNativeCompletionContract(issue, { revision: contract.revision });
    await db.insert(nativeRunFinalizations).values({ runId: run.id, companyId: run.companyId, issueId: issue.id, phase: "observed" });
    input.runtime.nativeExecution = {
      schema: executionSchema as NativeExecutionInputV1["schema"], interactionResponses: [], credentialBindings: [], binding: { companyId: run.companyId, agentId: run.agentId, issueId: issue.id, runId: run.id, executionWorkspaceId: run.id },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, contract: completion },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: issue.id, title: issue.title, description: null, prompt: "Live settlement secret fault", workMode: "standard" },
      workspace: { cwd: home, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: prepared.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    } satisfies NativeExecutionInputV1;
    input.runtime.nativeRunnerInstanceId = prepared.runnerInstanceId;
    postResultProvider.execute.mockReset().mockImplementationOnce(async (options: { controlPlane: ControlPlanePort }) => {
      await options.controlPlane.openRun({ identity: { companyId: run.companyId, issueId: issue.id, runId: run.id, agentId: run.agentId, sessionId: prepared.normalizedSessionId }, backendKind: "mock", sourceInstanceId: prepared.runnerInstanceId });
      await options.controlPlane.completeRun({ result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: `${marker} holds registered-value-${run.id}`, completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: completion.revision } },
        terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: prepared.turnId });
      throw new NativeSessionCloseUnrecoverableError({ runnerSuspended: false, providerDrained: true }, true);
    });
    const actual = await vi.importActual<typeof import("../native-runtime/native-session-executor.js")>("../native-runtime/native-session-executor.js");
    const keyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    onTestFinished(() => restoreKeyFile(keyFile));
    vi.mocked(executePaperclipNativeSession).mockImplementationOnce(async options => {
      try {
        return await actual.executePaperclipNativeSession({ ...options, useRunnerd: false,
          backend: { descriptor: async () => { throw new Error("Unexpected provider call"); }, openSession: async () => { throw new Error("Unexpected provider call"); } } });
      } finally {
        // The result was accepted. A tool then handed the run a secret, and settlement is about to read it.
        await createRunOutputSecretStore(db).registerAll(run.companyId, run.id, [`registered-value-${run.id}`]);
        if (fault === "key-file") process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = `/nonexistent-${run.id}/master.key`;
        else {
          // The gateway registers a tool's value in two stores. Only the output copy is made malformed in the second case.
          if (fault === "malformed-record-with-tool-copy") await createRunSecretRedactionRegistry(db).registerToolValues(run.companyId, run.id, [`registered-value-${run.id}`]);
          await db.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot,
            '{paperclipOutputSecretRedactions,0,material}', '{"corrupt": true}'::jsonb) where id = ${run.id}`);
        }
      }
    });
    const outcome = await executeHeartbeatRuntime(db, input).then(value => ({ value, error: null }),
      (error: Error & { reasonCode?: string; terminalFailure?: boolean }) => ({ value: null, error }));
    return { input, run, marker, outcome, keyFile };
  }

  it("keeps the accepted answer and leaves the run resumable through a key-file outage, then commits it unchanged when the key returns", async () => {
    const { input, run, marker, outcome, keyFile } = await liveRun("key-file");
    // Nothing is published while the secrets cannot be read.
    expect(runOutputWithheld.has(input.output.identityRedactor)).toBe(true);
    expect(outcome.value).toBeNull();
    expect(outcome.error).toMatchObject({ name: "NativeWorkspaceFinalizeScheduledError", terminalFailure: false, reasonCode: "run_secrets_unavailable" });
    expect(await finalizationOf(run.id)).toMatchObject({ phase: "retryable_failure", failureCode: "native_run_secrets_unavailable" });
    expect((await read(run.id)).status).toBe("running");
    const during = await storedResultOf(run.id);
    expect(JSON.stringify(during.resultJson)).toContain(marker);
    expect(during.resultJson).not.toHaveProperty("outputWithheldAt");
    // The key file returns; the server's own result-commit worker picks the finalization up.
    restoreKeyFile(keyFile);
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, run.id));
    await reconcileNativeFinalizations(db, [run.id]);
    expect(await finalizationOf(run.id)).toMatchObject({ phase: "committed" });
    const after = await storedResultOf(run.id);
    expect(after.resultJson).toEqual(during.resultJson);
    expect(after.canonicalSha256).toBe(during.canonicalSha256);
  }, 60_000);

  it("still fails for good, and withholds the stored answer, when the registered record is malformed", async () => {
    const { run, marker, outcome } = await liveRun("malformed-record");
    expect(outcome.error).toMatchObject({ name: "NativeWorkspaceFinalizeScheduledError", terminalFailure: true, reasonCode: "run_secret_protection_failed" });
    expect(await finalizationOf(run.id)).toMatchObject({ phase: "terminal_failure", failureCode: "native_run_secret_protection_failed" });
    expect((await read(run.id)).status).toBe("failed");
    expect(JSON.stringify((await storedResultOf(run.id)).resultJson)).not.toContain(marker);
  }, 60_000);

  it("keeps the stored answer, masked by the tool registry's copy of the same values, when only the output copy is malformed", async () => {
    const { run, marker, outcome } = await liveRun("malformed-record-with-tool-copy");
    expect(outcome.error).toMatchObject({ name: "NativeWorkspaceFinalizeScheduledError", terminalFailure: true, reasonCode: "run_secret_protection_failed" });
    expect(await finalizationOf(run.id)).toMatchObject({ phase: "terminal_failure", failureCode: "native_run_secret_protection_failed" });
    expect((await read(run.id)).status).toBe("failed");
    const stored = await storedResultOf(run.id);
    expect(JSON.stringify(stored.resultJson)).toContain(marker);
    expect(JSON.stringify(stored.resultJson)).not.toContain(`registered-value-${run.id}`);
    expect(stored.resultJson).toHaveProperty("outputWithheldAt");
  }, 60_000);
});

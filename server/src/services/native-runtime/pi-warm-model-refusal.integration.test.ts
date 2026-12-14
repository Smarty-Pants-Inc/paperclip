import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, completionContracts, createDb, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { requestTaskRetry } from "../task-retry.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { environmentLeases, issueRecoveryActions } from "@paperclipai/db";
import { preserveNativeFailedWorkspace } from "./native-failed-workspace-recovery.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { decodeDurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";

// A Pi chat's next message resumes the chat's saved provider session. The provider
// refuses the newly chosen model while the session is reopened (set_model), before
// any turn of this run. The driver reports that as a failed recovery with a typed
// refusal (codex-app-server-driver-impl.ts recoverSession), which the runtime keeps
// only as recovery evidence (native-session-runtime.ts withProviderFailure).
describeEmbeddedPostgres("Pi model refused while a chat's saved session resumes", () => {
  const environment = nativeRestartFixture();
  const piAgentId = randomUUID();
  beforeAll(async () => {
    const db = createDb(environment.current.temporary.connectionString);
    await db.insert(agents).values({ id: piAgentId, companyId: environment.current.companyId, name: "Pi chat agent",
      role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/agent-default" }, runtimeConfig: {}, permissions: {} });
  });

  async function refuseWarmResume(label: string, opts: { providerTurnInThisRun: boolean }) {
    const fixture = await environment.seedRun(label, undefined, { agentId: piAgentId });
    const { db, issueId, runId, native } = fixture;
    const { companyId } = environment.current;
    // One chat per agent and person.
    const userId = `person-${label}`;
    const refusedModel = "paperclip/missing-model";
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ conversationAgentId: piAgentId, conversationUserId: userId, conversationState: "waiting",
      assigneeAdapterOverrides: { adapterConfig: { model: refusedModel } } }).where(eq(issues.id, issueId));
    const [question] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Reply with exactly MODEL TEST.", createdAt: new Date(run.createdAt.getTime() - 1000) }).returning();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId: piAgentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: refusedModel },
      task: { identifier: issueId, title: "Pi chat", description: null, prompt: "Reply with exactly MODEL TEST.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    // The chat's saved provider session, rebound to this run the way a warm checkpoint is
    // (loadWarmNativeCheckpoint): provider identity kept, no turn, result or terminal of this run.
    const identity = { companyId, issueId, runId, agentId: piAgentId, sessionId: native.normalizedSessionId };
    await db.update(heartbeatRuns).set({
      contextSnapshot: { issueId, wakeCommentId: question.id, conversationSessionGeneration: 0 },
      runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution,
        sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: native.normalizedSessionId, identity,
          providerSessionId: `pi-session-${label}`, providerIdentity: { kind: "pi_rpc", providerSessionId: `pi-session-${label}` },
          semanticResult: null, terminal: null, activeTurnId: null, terminalTurns: [], pendingRuntimeRequests: [] } },
    }).where(eq(heartbeatRuns.id, runId));
    // An earlier attempt of this run had already started a provider turn.
    if (opts.providerTurnInThisRun) await appendHeartbeatRunEvent(db, { companyId, runId, agentId: piAgentId,
      eventType: "turn.started", stream: "system", level: "info" });
    const providerFailure = { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup",
      category: "model_unavailable", retryability: "requires_action", message: `set_model: Model not found: ${refusedModel}` };
    const backend: NativeSessionBackend = {
      descriptor: async () => ({ kind: "runner", name: "pi-fixture", version: "1",
        capabilities: { steering: true, goals: false, threadLineage: false } as never }),
      openSession: async () => { throw new Error("Unexpected fresh provider session"); },
      // The driver's own failed-recovery shape (codex-app-server-driver-impl.ts recoverSession catch).
      recoverSession: async () => ({ recovered: false, reason: "Error: Provider request failed",
        providerFailure: providerFailure as never, providerFailedStage: "thread_open" }),
    };
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend })
      .catch(() => undefined);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const retry = { db, companyId, issueId, actorId: userId, actorSource: "local_implicit", observedRunId: runId,
      idempotencyKey: randomUUID(), modelCorrection: { model: "replacement-model", effort: null } };
    return { db, run: after, coordinator, issue: issue!, retry };
  }

  it("control: a model refusal on resume after a provider turn of this run offers no model Retry", async () => {
    const { db, coordinator, issue, retry } = await refuseWarmResume("PI-WARM-CONTROL", { providerTurnInThisRun: true });
    expect(coordinator).toMatchObject({ failureCode: "native_provider_model_rejected",
      failureDetail: expect.objectContaining({ providerEventsExist: true }) });
    await expect(taskInterruptionPresentation(db, issue)).resolves.toMatchObject({ userAction: "choose_model" });
    await expect(taskInterruptionPresentation(db, issue)).resolves.not.toHaveProperty("canRetryWithModel");
    await expect(requestTaskRetry(retry)).rejects.toMatchObject({ status: 409 });
  }, 120_000);

  // The refused run's prepared host-synced sandbox workspace and its own Runner ledger for a per-turn resume
  // (run.prepare, then the refused session.open); then the run's workspace is finalized.
  async function finalizeOnSandboxWorkspace(db: ReturnType<typeof createDb>, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
    const leaseId = randomUUID(), providerLeaseId = `sandbox-${randomUUID()}`;
    await db.insert(environmentLeases).values({ id: leaseId, companyId: run.companyId, issueId, heartbeatRunId: run.id,
      provider: "fake-plugin", providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });
    const [withSync] = await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.runnerProfileJson,
      nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared", descriptorSha256: "d".repeat(64),
        baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(), leaseId, providerLeaseId,
        remoteCwd: "/work", resourceDisposition: "destroy" } } }).where(eq(heartbeatRuns.id, run.id)).returning();
    const identity = { runId: run.id, runnerInstanceId: "runner-1", environmentLeaseId: "environment-lease-1",
      normalizedSessionId: "session-1", turnId: `turn-${run.id}`, itemId: `item-${run.id}` };
    const commands = [["run.prepare", "completed"], ["session.open", "failed"], ["runner.drain", "failed"]]
      .map(([type, status], index) => ({ schema: "paperclip.prp.command.v1", commandId: `command_prp_${index + 1}`,
        controllerSeq: index + 1, type, issuedAt: new Date().toISOString(), payload: {}, status, result: null }));
    const state = { schema: "paperclip.runner.durable.control-plane-state.v2", identity, tickets: {}, leases: {},
      connectionCount: 1, commandDeliveryCounts: {}, duplicateCommandResults: 0, freshBootstraps: 0, malformedFrames: 0,
      lastLeaseId: null, lastLeaseExpiresAt: null, checkpointEventPolicy: "control-v1" };
    const records = new Map<string, string>([
      ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", runnerVersion: "0.1.0",
        runnerDigest: `sha256:${"a".repeat(64)}`, state })],
      ["cursor", JSON.stringify({ ackedSourceSeq: 0, replayDeliveries: 0, commandCount: commands.length, eventCount: 0 })],
      ...commands.map(command => [`command:${command.controllerSeq}`, JSON.stringify(command)] as [string, string]),
    ]);
    if (!await loadNativeRunnerCheckpoint(db, { companyId: run.companyId, issueId, runId: run.id }).catch(() => null))
      await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId: run.companyId, issueId, runId: run.id },
        decodeDurablePrpCheckpoint(records)));
    const retained = await preserveNativeFailedWorkspace(db, withSync!);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    const holds = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))
      .filter(action => action.evidence.runId === run.id && action.cause === "native_continuation_requires_reconciliation");
    return { retained, after: after!, holds };
  }

  it("control: a model refusal on resume after a provider turn of this run keeps its sandbox workspace held", async () => {
    const { db, run, issue } = await refuseWarmResume("PI-WARM-FILES", { providerTurnInThisRun: true });
    const { retained, after, holds } = await finalizeOnSandboxWorkspace(db, run, issue.id);
    expect(retained).toBeTruthy();
    expect(after.resultJson).toMatchObject({ workspaceRestoreFailure: "restore_failed" });
    expect(after.runnerProfileJson).not.toHaveProperty("failedBeforeProviderTurn");
    expect(after.runnerProfileJson?.nativeWorkspaceSync).toMatchObject({ state: "prepared" });
    expect(holds).toHaveLength(1);
  }, 120_000);
});

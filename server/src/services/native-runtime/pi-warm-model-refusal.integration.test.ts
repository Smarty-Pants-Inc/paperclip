import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, completionContracts, createDb, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { environmentLeases, issueRecoveryActions } from "@paperclipai/db";
import { preserveNativeFailedWorkspace } from "./native-failed-workspace-recovery.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint, nativeRunnerCheckpointRegistration } from "./native-runner-checkpoint.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, decodeDurablePrpCheckpoint,
  defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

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

  // A Pi chat's next message on the real Runner: run A opens the chat's Pi session and completes a turn; run B
  // is admitted on that saved session (the real admission rebind), and its Runner restores the session under
  // run B's own authority with run.attach, whose session open the Pi proxy refuses for run B's model. The
  // proxy answers as Pi's does, with the typed refusal in error.data.providerFailure (codex_provider.rs).
  async function refuseRealSavedSessionResume(label: string, opts: { providerTurnInThisRun: boolean }) {
    const fixture = await environment.seedRun(label, undefined, { agentId: piAgentId });
    const { db, issueId, native } = fixture;
    const { companyId } = environment.current;
    const userId = `person-${label}`;
    const root = await mkdtemp(join(tmpdir(), "pi-saved-resume-"));
    const workspace = join(root, "workspace");
    await mkdir(workspace, { recursive: true });
    const refuse = join(root, "refuse-resume");
    const proxyScript = join(root, "pi-proxy.mjs");
    await writeFile(proxyScript, `
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { createInterface } from "node:readline";
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", ${JSON.stringify(join(root, "provider-state.json"))},
  "--terminal-result-file", ${JSON.stringify(join(root, "chat-reply.json"))}], { stdio: ["pipe", "pipe", "inherit"] });
createInterface({ input: child.stdout }).on("line", line => process.stdout.write(line + "\\n"));
createInterface({ input: process.stdin }).on("line", line => {
  let message; try { message = JSON.parse(line); } catch { child.stdin.write(line + "\\n"); return; }
  if (message.method === "thread/resume" && existsSync(${JSON.stringify(refuse)})) {
    process.stdout.write(JSON.stringify({ id: message.id, error: { code: -32603, message: "set_model failed", data: { providerFailure: {
      schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup", category: "model_unavailable",
      retryability: "requires_action", message: "Model not found: " + message.params?.model } } } }) + "\\n");
    return;
  }
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
    const piProxyPath = join(root, "pi-proxy");
    await writeFile(piProxyPath, `#!/bin/sh\nexec '${process.execPath}' '${proxyScript}'\n`, { mode: 0o700 });
    const contracts = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const executionFor = async (runId: string, model: string): Promise<NativeExecutionInputV1> => {
      const [bound] = await db.select({ id: heartbeatRuns.completionContractId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const contract = (await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId)))
        .find(row => row.id === bound?.id) ?? contracts[0]!;
      return {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId: piAgentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model },
      task: { identifier: issueId, title: "Pi chat", description: null, prompt: "Reply with exactly MODEL TEST.", workMode: "standard" },
      workspace: { cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    }; };
    // The executor's Runner wiring for one run: its journal goes to that run's coordinator owner.
    const runnerFor = (runId: string, model: string, ids: { turnId: string; itemId: string }) => createRunnerdCodexTransport({
      provider: "pi_rpc", piProxyPath, piRpcModel: model, runnerBinary: defaultCapabilityRunnerdBinary(),
      codexCommand: fakeCodexAppServer, codexArgs: [], stateDirectory: join(root, "session"),
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      prpIdentity: { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId, runId,
        normalizedSessionId: native.normalizedSessionId, ...ids },
      controlPlaneRegistration: async authority => {
        const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        if (owner?.controllerBootId) await nativeRunnerCheckpointRegistration({ db, binding: { companyId, issueId, runId },
          bootId: owner.controllerBootId })(authority);
        await authority.start();
        return { release: () => undefined };
      },
    });
    const executionA = await executionFor(fixture.runId, "example/model-a");
    // Run A: the chat's first message opens the Pi session; its reply waits for the person's next message.
    await writeFile(join(root, "chat-reply.json"), JSON.stringify({ reportedWorkDisposition: "yielded", summary: "FIRST",
      completionClaim: { contractRevision: executionA.completionContract.contract.revision, objectiveSatisfied: false,
        criteria: executionA.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "unknown", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [],
      continuation: { kind: "response_wake", summary: "Wait for the next chat message.", idempotencyKey: `chat-wait-${label}` } }));
    const runnerA = runnerFor(fixture.runId, "example/model-a", { turnId: native.turnId, itemId: native.itemId });
    const backendA = createNativeSessionBackend(executionA, { codexTransportFactory: () => runnerA.transport });
    const sessionA = await backendA.openSession({ identity: { companyId, issueId, runId: fixture.runId, agentId: piAgentId,
      sessionId: native.normalizedSessionId }, workingDirectory: workspace });
    await sessionA.startTurn({ message: { role: "user", text: "Reply with exactly FIRST." } });
    for await (const event of sessionA.events()) if (["turn.completed", "turn.failed"].includes(event.eventType)) break;
    const savedA = await sessionA.snapshot();
    await sessionA.close({ reason: "turn finished" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), runnerProfileJson: { ...fixture.preparedProfile,
      nativeExecutionInput: executionA, nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc"),
      sessionCheckpoint: savedA } }).where(eq(heartbeatRuns.id, fixture.runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, fixture.runId));
    // Run B: the person's next message, after choosing a model Pi does not offer.
    const refusedModel = "example/missing-model";
    await db.update(issues).set({ conversationAgentId: piAgentId, conversationUserId: userId, conversationState: "waiting",
      assigneeAdapterOverrides: { adapterConfig: { model: refusedModel } } }).where(eq(issues.id, issueId));
    const runId = randomUUID();
    const [question] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Reply with exactly MODEL TEST." }).returning();
    const [inserted] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: piAgentId, status: "running",
      runtimeMode: "native", nativeIssueId: issueId, invocationSource: "on_demand", triggerDetail: "manual",
      contextSnapshot: { issueId, wakeCommentId: question.id, conversationSessionGeneration: 0 },
      nativeSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const nativeB = await prepareNativeHeartbeatRun({ db, run: inserted, issue: { id: issueId, title: "Pi chat", description: null,
      reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const [rowB] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const selected = await findNativeSessionResumeRun(db, { companyId, agentId: piAgentId, issueId, currentRunId: runId,
      normalizedSessionId: native.normalizedSessionId, beforeCreatedAt: rowB.createdAt });
    const executionB = await executionFor(runId, refusedModel);
    const admission = buildNativeExecutionWithCheckpoint({ previousRun: selected, normalizedSessionId: native.normalizedSessionId,
      executionTargetKind: "local", buildExecution: () => executionB });
    expect(admission.checkpoint).not.toBeNull();
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...rowB.runnerProfileJson, nativeExecutionInput: admission.execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc"), sessionCheckpoint: admission.checkpoint } })
      .where(eq(heartbeatRuns.id, runId));
    if (opts.providerTurnInThisRun) await appendHeartbeatRunEvent(db, { companyId, runId, agentId: piAgentId,
      eventType: "turn.started", stream: "system", level: "info" });
    await writeFile(refuse, "1");
    const runnerB = runnerFor(runId, refusedModel, { turnId: nativeB.turnId, itemId: nativeB.itemId });
    const backendB = createNativeSessionBackend(admission.execution, { codexTransportFactory: () => runnerB.transport });
    const failure = await executePaperclipNativeSession({ db, execution: admission.execution,
      runnerInstanceId: native.runnerInstanceId, backend: backendB }).then(() => null, (error: unknown) => error);
    await runnerB.transport.close().catch(() => undefined);
    const journal = await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId });
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const retry = { db, companyId, issueId, actorId: userId, actorSource: "local_implicit", observedRunId: runId,
      idempotencyKey: randomUUID(), modelCorrection: { model: "replacement-model", effort: null } };
    return { db, root, issueId, run: after!, coordinator, journal, failure, retry };
  }

  /** The run's own journal, as the controller recorded it. */
  const journalCommands = (journal: Awaited<ReturnType<typeof loadNativeRunnerCheckpoint>>) => [...journal?.records ?? []]
    .filter(([part]) => part.startsWith("command:")).map(([, value]) => JSON.parse(value) as Record<string, unknown>)
    .map(command => ({ type: command.type, status: command.status }));

  realProcessIt("control: a saved-session run.attach refused after a provider turn of this run keeps its sandbox workspace held", async () => {
    const refused = await refuseRealSavedSessionResume("PI-ATTACH-CONTROL", { providerTurnInThisRun: true });
    try {
      expect(journalCommands(refused.journal).filter(command => command.type === "run.attach"))
        .toEqual([{ type: "run.attach", status: "failed" }]);
      expect(refused.coordinator).toMatchObject({ failureCode: "native_provider_model_rejected" });
      const { after, holds } = await finalizeOnSandboxWorkspace(refused.db, refused.run, refused.issueId);
      expect(after.resultJson).toMatchObject({ workspaceRestoreFailure: "restore_failed" });
      expect(after.runnerProfileJson).not.toHaveProperty("failedBeforeProviderTurn");
      expect(after.runnerProfileJson?.nativeWorkspaceSync).toMatchObject({ state: "prepared" });
      expect(holds).toHaveLength(1);
    } finally { await rm(refused.root, { recursive: true, force: true }); }
  }, 120_000);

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

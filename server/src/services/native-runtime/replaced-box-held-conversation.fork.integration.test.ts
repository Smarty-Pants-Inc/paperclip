import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readdirSync } from "node:fs";
import { copyFile, cp, mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq } from "drizzle-orm";
import { describe, expect, it, onTestFinished } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  agentTaskSessions, completionContracts, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  captureLegacyDurablePrpCheckpoint, defaultCapabilityRunnerdBinary, DurablePrpControlPlane,
  PROVIDER_PACK_COMPATIBILITY, readRunnerdArtifactBinding, type PersistedNativeSession,
} from "../../vendor/paperclip-runner/index.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { canonicalNativeJson } from "./canonical.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { createNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import {
  executePaperclipNativeSession, nativeControllerMigrationDescriptor, nativeSessionWorkspaceScope,
  providerSessionIdentityFromDurableProviderState, sha256DirectoryTree, stageWarmCustodyBackup,
} from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { retryKeepsSession } from "./retry-keeps-session.js";

const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
async function put(path: string, value: unknown) {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, typeof value === "string" ? value : JSON.stringify(value), { mode: 0o600 });
}

// A kept Pi conversation whose box was replaced after its previous run could not be retired, with no save of it in the
// store, stops HELD (pi_history_resume_refused). This drives the REAL executor (executePaperclipNativeSession): the
// held stop must be settled like any other run failure and its trace finished; then the person's Retry runs on the same
// box, which reuse_by_environment now RESUMES (its lease no longer says "replacement"), and must be held again with
// nothing moved; and the Retry after that must still keep the conversation even when the stop's words are hidden.
// Real embedded Postgres, the real runnerd binary, the real executor; the "boxes" are local directories whose shell
// commands run on this host, and the Runner launch is the one command intercepted. The heartbeat's own failure write
// is reproduced from the executor's thrown error (errorCode from its code, error from its message). Synthetic data only.
const suite = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary()) ? describeEmbeddedPostgres : describe.skip;
suite("a held Pi conversation on a replaced box, through the executor and two Retries", () => {
  const environment = nativeRestartFixture();

  /**
   * The kept conversation P on box A, box A replaced by an empty box B after P's retire stayed unproven, and wake(), which
   * runs one wake of the conversation on box B through the real executor. save: what the store holds of the
   * conversation: nothing, P's verified save, or an earlier run's save behind P's journal cursor. runModel: the model the
   * later runs are admitted with (P's is example/model).
   */
  async function scenario(save: "none" | "verified" | "stale-behind", runModel = "example/model") {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId: priorId, native } = await environment.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId } = native;
    const identity = { runId: priorId, normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId };
    const environmentId = randomUUID(), boxA = `box-a-${randomUUID()}`, boxB = `box-b-${randomUUID()}`;
    const priorLeaseId = randomUUID(), thread = randomUUID();
    const remoteCwd = join(runtimeRoot, `box-${priorId}`), runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const executionFor = (runId: string, prompt: string, model = "example/model"): NativeExecutionInputV1 => ({
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model },
      workspace: { cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
      task: { identifier: issueId, title: "Kept conversation", prompt, description: null, workMode: "standard" },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    });
    const prior = executionFor(priorId, "First");
    const { root, configDigest } = nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc"));
    const checkpoint: PersistedNativeSession = { backendKind: "runner", driverKind: "pi_rpc", sessionId: thread,
      providerSessionId: thread, workingDirectory: remoteCwd, activeTurnId: null, pendingRuntimeRequests: [],
      identity: { companyId, issueId, agentId, runId: priorId, sessionId: normalizedSessionId } };
    const finishedAt = new Date(Date.now() - 60_000);
    const nativeControllerRecovery = createNativeControllerRecovery(checkpoint, { configDigest, processConfigDigest: null },
      { runId: priorId, runnerInstanceId, normalizedSessionId });
    // P, the kept conversation's last run: its turn finished and its result committed, then the run failed.
    await db.update(heartbeatRuns).set({ status: "failed", createdAt: new Date(+finishedAt - 1000), finishedAt,
      driverKind: "pi_rpc", sessionIdAfter: thread, nativePhase: "committed", runnerProfileJson: {
        nativeExecutionInput: prior, sessionCheckpoint: checkpoint, nativeControllerRecovery,
      } }).where(eq(heartbeatRuns.id, priorId));
    const resultId = randomUUID();
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: priorId, completionContractId: contract.id,
      serverFingerprint: hash(priorId), schemaStatus: "valid", resultJson: { reportedWorkDisposition: "done" }, canonicalSha256: hash("done") });
    const hostHash = (await currentControllerProcess()).hostHash;
    const controller = await currentNativeControllerIdentity();
    await db.update(nativeRunFinalizations).set({ phase: "committed", resultId, controllerPid: controller.pid,
      controllerBootId: randomUUID(), controllerProcessStartedAt: finishedAt, controllerHostHash: hostHash,
    }).where(eq(nativeRunFinalizations.runId, priorId));

    // P's controller journal, settled at its terminal.
    const binary = defaultCapabilityRunnerdBinary(), artifact = readRunnerdArtifactBinding(binary);
    const plane = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), identity,
      expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
    plane.queueCommand("run.prepare", { provider: { kind: "pi_rpc" } });
    plane.queueCommand("turn.start", {});
    const behind = save === "stale-behind";
    const control = { ...plane.store.state, ackedSourceSeq: behind ? 3 : 1,
      commands: plane.store.state.commands.map(command => ({ ...command, status: "completed" })),
      committedEvents: [{ eventType: "run.terminal", sourceSeq: 1, sourceEventId: randomUUID(),
        priority: 0, deliveryCount: 1, logicalEffectCount: 1, envelope: identity }] };
    const durable = captureLegacyDurablePrpCheckpoint(JSON.stringify(control), { runId: priorId, runnerInstanceId, normalizedSessionId }, artifact);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: priorId }, durable));
    durable.restoreSessionDirectory(root);

    // Box A held the kept conversation: P's idle Runner state, its provider state and Pi's history identity.
    const stateDir = join(runtime, "sessions", hash(normalizedSessionId), "runner");
    const idle = { ...identity, schema: "paperclip.runner.durable.state.v1", lifecycle: "ready",
      reconnectCount: 0, diagnostics: [], nextSourceSeq: behind ? 4 : 2, ackedSourceSeq: behind ? 3 : 1, outbox: [],
      processedCommands: {}, pendingTerminalDelivery: null, pendingProviderCleanup: null };
    await put(join(stateDir, "runner-state.json"), idle);
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", config: { provider: "pi_rpc", driver: "pi_rpc" },
      threadId: thread, lifecycle: "session_open", pendingEvents: [], queuedEvents: [], activeProviderTurnId: null,
      completedProviderTurnId: randomUUID(), toolBridge: { pending: {}, turnClosed: true } };
    await put(join(stateDir, "codex-provider-state.json"), providerState);
    await put(join(stateDir, "pi-sessions", hash(normalizedSessionId), "identity.json"),
      { sessionId: thread, cwd: remoteCwd, layout: "pi_history_v1", model: "example/model" });
    // The store's save of the conversation, stamped for box A: none, P's own, or an earlier run's behind P's cursor.
    let stamp: ReturnType<typeof createNativeHarnessBackupStamp> | undefined;
    if (save !== "none") {
      const backupRoot = join(root, "failover-backups", "current"), captureRoot = join(root, "failover-backups", "warm", "current");
      await cp(stateDir, join(captureRoot, "runner"), { recursive: true });
      if (behind) {
        await put(join(captureRoot, "runner", "runner-state.json"), { ...idle, runId: randomUUID(), nextSourceSeq: 2, ackedSourceSeq: 1 });
        await put(join(captureRoot, "runner", "codex-provider-state.json"), { ...providerState, completedProviderTurnId: randomUUID() });
      }
      const manifest = await stageWarmCustodyBackup({ captureRoot, backupRoot, execution: prior, runnerInstanceId,
        providerSessionIdentity: providerSessionIdentityFromDurableProviderState({ execution: prior, providerState }),
        sourceProviderLeaseId: boxA, completedAt: new Date(+finishedAt + 100).toISOString() });
      stamp = createNativeHarnessBackupStamp({ manifestPath: join(backupRoot, "manifest.json"),
        sessionScopeId: canonicalNativeJson({ schema: "paperclip.native-session-scope.v2", companyId, agentId,
          workspace: nativeSessionWorkspaceScope(prior), provider: { driverKind: "pi_rpc", identity: { kind: "pi_rpc" } }, normalizedSessionId }),
        authorizedProviderLeaseId: boxA, normalizedSessionId, runnerInstanceId, completedAt: manifest.completedAt });
    }
    // Box replaced (environment-runtime.ts, replace-before-reuse): box A is set aside and kept; box B starts empty at
    // the same path.
    const keptBoxA = `${remoteCwd}.kept-box-a`;
    await rename(remoteCwd, keptBoxA);
    await mkdir(remoteCwd, { recursive: true });
    await db.insert(environments).values({ id: environmentId, name: `Box ${environmentId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: priorLeaseId, companyId, issueId, environmentId, heartbeatRunId: priorId,
      status: "released", releasedAt: new Date(), cleanupStatus: "success", provider: "boat", providerLeaseId: boxA,
      leasePolicy: "reuse_by_environment", metadata: { remoteCwd, ...(stamp ? { nativeHarnessBackup: stamp } : {}) } });

    // A pi_rpc-only provider pack the controller would upload to a new box; it never runs.
    const packSource = join(runtimeRoot, `pi-pack-${priorId}`);
    onTestFinished(async () => {
      for (const path of [packSource, join(runtime, "provider-pack")]) await rm(path, { recursive: true, force: true });
    });
    await put(join(packSource, "dist", "index.js"), "// fixture\n");
    await mkdir(join(packSource, "node_modules", "node", "bin"), { recursive: true });
    await copyFile(process.execPath, join(packSource, "node_modules", "node", "bin", "node"));
    await put(join(packSource, "pnpm-lock.yaml"), "lockfileVersion: fixture\n");
    await put(join(packSource, "pi", "runtime", "README"), "pi runtime fixture\n");
    await put(join(packSource, "pi", "resources", "resources.json"), "{}\n");
    const fileSha = async (path: string) => `sha256:${hash(await readFile(path))}`;
    const payload = { compatibility: { pi_rpc: (PROVIDER_PACK_COMPATIBILITY as Record<string, unknown>).pi_rpc },
      pins: { nodeMinimum: "24.11.0" }, target: { platform: process.platform, architecture: process.arch },
      runnerSourceRevision: "b".repeat(40), distDigest: sha256DirectoryTree(join(packSource, "dist")),
      artifacts: { nodeCommand: { path: "node_modules/node/bin/node", sha256: await fileSha(join(packSource, "node_modules", "node", "bin", "node")) },
        productionLock: { path: "pnpm-lock.yaml", sha256: await fileSha(join(packSource, "pnpm-lock.yaml")) } },
      pi_rpc: { runtime: { path: "pi/runtime", sha256: sha256DirectoryTree(join(packSource, "pi", "runtime")) },
        resources: { path: "pi/resources", sha256: sha256DirectoryTree(join(packSource, "pi", "resources")) } } };
    await put(join(packSource, "provider-pack.json"), { schema: "paperclip-runner/remote-provider-pack/v1", payload,
      digest: `sha256:${hash(canonicalProviderPackJson(payload))}` });

    const launches: string[] = [];
    const boxRunner: AdapterSandboxExecutionTarget["runner"] = {
      async execute({ command, args = [], timeoutMs }) {
        if (args[2] === "paperclip-runner-launch") {
          launches.push(args[2]);
          throw new Error("fixture_stop_at_runner_launch");
        }
        const startedAt = new Date().toISOString();
        const result = spawnSync(command, args, { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
        if (result.error) throw result.error;
        return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal,
          timedOut: false, stdout: result.stdout, stderr: result.stderr };
      },
      async syncOut(operations) {
        for (const operation of operations) for (const file of operation.files) {
          await mkdir(file.kind === "directory" ? file.targetPath : dirname(file.targetPath), { recursive: true });
          await cp(file.sourcePath, file.targetPath, { recursive: true, force: true });
        }
        return { operations: operations.map(operation => ({ operationId: operation.operationId, filesTransferred: operation.files.length,
          bytesTransferred: 0 })) };
      },
      async syncIn(operations) {
        for (const operation of operations) {
          for (const file of operation.files) {
            await mkdir(file.kind === "directory" ? file.targetPath : dirname(file.targetPath), { recursive: true });
            await cp(file.sourcePath, file.targetPath, { recursive: true, force: true });
          }
          for (const post of operation.postUploadCommands ?? []) {
            const result = spawnSync("sh", ["-c", post.command], { cwd: post.cwd ?? remoteCwd, encoding: "utf8" });
            if (result.status !== 0) throw new Error(`post-upload command failed: ${result.stderr}`);
          }
        }
        return { operations: operations.map(operation => ({ operationId: operation.operationId, filesTransferred: operation.files.length,
          bytesTransferred: 0 })) };
      },
    } as AdapterSandboxExecutionTarget["runner"];

    /** One wake of the conversation on box B: the run row as admission leaves it, its lease, then the real executor. */
    const wake = async (label: string, acquisition: { outcome: "replacement"; reason: "resume_failed"; cause: string }
      | { outcome: "resumed" }, retryOf?: string) => {
      const runId = randomUUID(), leaseId = randomUUID();
      const execution = executionFor(runId, label, runModel);
      // Admission's resume checkpoint (native-session-resume.ts): the kept session rebound to this run, with an ordinary
      // follow-up's recovery policy.
      const resume = { ...checkpoint, identity: { ...checkpoint.identity, runId },
        providerRecoveryPolicy: "allow_replacement_after_resume_failure" };
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running",
        runtimeMode: "native", nativeSessionId: normalizedSessionId, runnerInstanceId, driverKind: "pi_rpc", sessionIdBefore: thread,
        completionContractId: contract.id, completionContractSha256: contract.canonicalSha256, invocationSource: "assignment", contextSnapshot: { issueId, ...(retryOf ? { taskRetryRequestId: randomUUID() } : {}) },
        ...(retryOf ? { retryOfRunId: retryOf } : {}),
        runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: resume } });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
      await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId, status: "active",
        provider: "boat", providerLeaseId: boxB, leasePolicy: "reuse_by_environment",
        metadata: { remoteCwd, ...(stamp ? { nativeHarnessBackup: stamp } : {}), sandboxLeaseAcquisition: acquisition } });
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd, environmentId, leaseId,
        providerKey: "boat", sandboxLeaseAcquisition: { ...acquisition, providerLeaseId: boxB } as never,
        effectiveCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
          independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false,
          runnerWebSocketIngress: true },
        async getRunnerIngressEndpoint({ path }) {
          return { kind: "authenticated_websocket", websocketUrl: `wss://example.invalid${path}`, generation: randomUUID(),
            secretHeaders: [], refresh: async () => { throw new Error("unexpected connection"); }, close: async () => {} };
        },
        runner: boxRunner };
      const spans: Array<Record<string, unknown>> = [];
      const logs: string[] = [];
      const launchesBefore = launches.length;
      const thrown = await executePaperclipNativeSession({ db, execution, runnerInstanceId, useRunnerd: true,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: packSource,
        runnerExecutionTarget: target,
        onSpanEvent: async event => { spans.push(event.payload as Record<string, unknown>); },
        onLog: async (_stream, text) => { logs.push(text); },
      }).then(() => null, (error: unknown) => error as Error & { code?: string; reason?: string });
      // The heartbeat's failure write for this run, from what the executor threw.
      if (thrown) await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(),
        errorCode: thrown.code ?? "adapter_failed", error: thrown.message }).where(eq(heartbeatRuns.id, runId));
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, leaseId));
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.runId, runId),
        eq(nativeRunFinalizations.companyId, companyId)));
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const measured = spans.find(span => span.span === "task.provider_session.measured");
      const observed = {
        label, runId,
        thrown: thrown ? { name: thrown.name, code: thrown.code ?? null, reason: thrown.reason ?? null,
          message: String(thrown.message).split("\n")[0]!.slice(0, 200) } : null,
        traceFinished: measured ? { outcome: measured.outcome ?? null } : null,
        settled: { phase: coordinator?.phase ?? null, failureCode: coordinator?.failureCode ?? null },
        persistedRefusal: (run?.resultJson as Record<string, unknown> | null)?.nativeCheckpointResumeRefusal ?? null,
        launches: launches.length - launchesBefore,
        movedAside: existsSync(join(root, "continuity-breaks")) ? readdirSync(join(root, "continuity-breaks")).length : 0,
        saveKept: save === "none" ? null : existsSync(join(root, "failover-backups", "current", "manifest.json")),
        newConversation: logs.some(line => line.includes("starting a new runner for this conversation")),
        journalOwner: (() => { try { return JSON.parse(spawnSync("cat", [join(root, "control-plane", "control-plane-state.json")],
          { encoding: "utf8" }).stdout).identity?.runId === priorId ? "P" : "other"; } catch { return "absent"; } })(),
      };
      console.log(`[held-conversation] ${JSON.stringify(observed)}`);
      return observed;
    };

    return { db, companyId, agentId, issueId, normalizedSessionId, wake };
  }

  const replaced = { outcome: "replacement", reason: "resume_failed", cause: "native_predecessor_retirement_unproven" } as const;
  /** What a held stop leaves: typed, settled, traced, and nothing of the kept conversation moved or replaced. */
  const expectHeld = (step: Awaited<ReturnType<Awaited<ReturnType<typeof scenario>>["wake"]>>) => {
    expect(step.thrown?.reason, `${step.label}: the held stop (${step.thrown?.message})`).toBe("pi_history_resume_refused");
    expect(step.launches, `${step.label}: no Runner launch`).toBe(0);
    expect(step.movedAside, `${step.label}: nothing of the kept conversation moved aside`).toBe(0);
    expect(step.newConversation, `${step.label}: no new conversation`).toBe(false);
    expect(step.journalOwner, `${step.label}: the kept journal stays in place`).toBe("P");
    if (step.saveKept !== null) expect(step.saveKept, `${step.label}: the save stays in the store`).toBe(true);
    expect(step.settled, `${step.label}: settled as the held stop`).toMatchObject({ failureCode: "native_checkpoint_resume_refused" });
    expect(step.traceFinished, `${step.label}: its trace is finished`).toEqual({ outcome: "failed" });
    expect(step.persistedRefusal, `${step.label}: the typed reason is kept on the run`).toMatchObject({ reason: "pi_history_resume_refused" });
  };

  it("settles each held stop, finishes its trace, keeps the conversation on a resumed box, and keeps it for the next Retry", async () => {
    const { db, companyId, agentId, issueId, normalizedSessionId, wake } = await scenario("none");
    // 1. The next wake lands on the replacement box: held, settled as a held stop, trace finished, nothing moved.
    const first = await wake("replaced", replaced);
    // The task's saved session pointer names the held run, as run completion writes it for a held stop.
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: normalizedSessionId }, lastRunId: first.runId });
    // 2. A person's Retry: reuse_by_environment resumes box B, so this lease says "resumed", not "replacement".
    const second = await wake("retry-1", { outcome: "resumed" }, first.runId);
    await db.update(agentTaskSessions).set({ lastRunId: second.runId }).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.taskKey, issueId)));
    // 3. The next Retry decides from the stopped run's record. The Runner transport can carry a typed refusal under
    //    "Provider request failed" (runnerd-codex-transport.ts, run.attach results), so that is the error text here.
    await db.update(heartbeatRuns).set({ error: "PRP command run.attach failed: Provider request failed" })
      .where(eq(heartbeatRuns.id, second.runId));
    const keepsOnSecondRetry = await db.transaction(tx => retryKeepsSession(tx as never, { companyId, issueId, agentId,
      adapterType: "paperclip_runner", sourceRunId: second.runId }));
    console.log(`[held-conversation] second Retry keeps the session: ${keepsOnSecondRetry}`);

    for (const step of [first, second]) expectHeld(step);
    expect(keepsOnSecondRetry, "the second Retry keeps the held conversation").toBe(true);
  }, 120_000);

  it("holds when the save exists but this run cannot use it: a Pi model change since the save", async () => {
    // The save is P's and verified for P's model; this wake is admitted with another model, so the save's environment
    // fingerprint no longer matches and staging finds no usable save (runner_harness_backup_unavailable).
    const { wake } = await scenario("verified", "example/other-model");
    expectHeld(await wake("replaced-model-change", replaced));
  }, 120_000);

  it("holds through a person's Retry on the resumed box after a save behind the journal's cursor", async () => {
    // The newest save is an earlier run's, behind P's journal: the replacement wake stops before anything is copied to
    // box B, so the Retry's resumed box B is empty (runner_harness_state_mismatch: resumed_unavailable).
    const { wake } = await scenario("stale-behind");
    const first = await wake("replaced-stale", replaced);
    const second = await wake("retry-stale", { outcome: "resumed" }, first.runId);
    for (const step of [first, second]) expectHeld(step);
  }, 120_000);
});

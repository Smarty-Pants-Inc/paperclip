import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { copyFile, cp, mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it, onTestFinished } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  completionContracts, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  captureLegacyDurablePrpCheckpoint, defaultCapabilityRunnerdBinary, DurablePrpControlPlane,
  PROVIDER_PACK_COMPATIBILITY, readRunnerdArtifactBinding, type PersistedNativeSession,
} from "../../vendor/paperclip-runner/index.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { NativeCheckpointResumeRefusedError } from "./native-checkpoint-resume-stop.js";
import { canonicalNativeJson } from "./canonical.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { createNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import {
  createRunnerdBackend, nativeControllerMigrationDescriptor, nativeSessionWorkspaceScope,
  providerSessionIdentityFromDurableProviderState, sha256DirectoryTree, stageWarmCustodyBackup,
} from "./native-session-executor.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";

const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
async function put(path: string, value: unknown) {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, typeof value === "string" ? value : JSON.stringify(value), { mode: 0o600 });
}

// The deciding question, written before the run:
//   On a box replaced after an unconfirmed retire, with a verified stamped save of the kept Pi conversation in the
//   store, does the run's exact recovery (the runtime's first call, backend.recoverSession) put that conversation
//   on the replacement box BEFORE the Runner, and so Pi, starts?
// Reading A (the path holds): at the first Runner launch the new box holds the kept transcript.
// Reading B (the root on this branch): the recovery reaches no launch, or launches on an empty box; then the
//   runtime's replacement (openReplacementSession) archives the save and starts a fresh Pi conversation.
// Real embedded Postgres, the real runnerd binary and the real executor; the "boxes" are local directories and the
// Runner launch is the one command intercepted (no provider connects). Synthetic data only.
const suite = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary()) ? describeEmbeddedPostgres : describe.skip;
suite("a kept Pi conversation on a box replaced after an unconfirmed retire", () => {
  const environment = nativeRestartFixture();

  it.each([
    ["retire", "a verified stamped save of the last turn"],
    ["keep", "no save: the unconfirmed close is what writes it"],
    // The real case: the lease's stamped current save was an EARLIER run's; the two later runs wrote none, so the
    // newest save at the replacement was ~2 h older than the conversation. Its run log has, once: "Run … finished without
    // a saved runner checkpoint; starting a new runner for this conversation.", the same line this case logs.
    ["retire-stale", "a verified stamped save of an earlier run's turn"],
    // The same, with the predecessor's journal acknowledging events past the save's last one (later runs produced them).
    ["retire-stale-behind", "a verified stamped save behind the predecessor's journal cursor"],
  ] as const)("puts the stored conversation on the replacement box before the Runner starts (%s: %s)", async (branch, _description) => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId: priorId, native } = await environment.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId } = native;
    const identity = { runId: priorId, normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId };
    const runId = randomUUID(), environmentId = randomUUID(), boxA = `box-a-${randomUUID()}`, boxB = `box-b-${randomUUID()}`;
    const priorLeaseId = randomUUID(), leaseId = randomUUID(), leaseOwner = randomUUID(), thread = randomUUID();
    // Boat gives the replacement box the same workspace path; the old box is kept, not destroyed.
    const remoteCwd = join(runtimeRoot, `box-${priorId}`), runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const prior: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: priorId, executionWorkspaceId: priorId },
      provider: { kind: "pi_rpc", model: "example/model" },
      workspace: { cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
      task: { identifier: issueId, title: "Kept conversation", prompt: "First", description: null, workMode: "standard" },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    const execution = { ...prior, binding: { ...prior.binding, runId, executionWorkspaceId: runId }, task: { ...prior.task, prompt: "Second" } };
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
    const controller = await currentNativeControllerIdentity();
    const hostHash = (await currentControllerProcess()).hostHash;
    await db.update(nativeRunFinalizations).set({ phase: "committed", resultId, controllerPid: controller.pid,
      controllerBootId: randomUUID(), controllerProcessStartedAt: finishedAt, controllerHostHash: hostHash,
    }).where(eq(nativeRunFinalizations.runId, priorId));
    // R2, the next wake, on the replacement box.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running",
      runtimeMode: "native", nativeSessionId: normalizedSessionId, runnerInstanceId, driverKind: "pi_rpc", sessionIdBefore: thread,
      runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 120_000), controllerBootId: controller.bootId, controllerPid: controller.pid,
      controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: hostHash });

    // P's controller journal, settled at its terminal.
    const binary = defaultCapabilityRunnerdBinary(), artifact = readRunnerdArtifactBinding(binary);
    const plane = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), identity,
      expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
    plane.queueCommand("run.prepare", { provider: { kind: "pi_rpc" } });
    plane.queueCommand("turn.start", {});
    const behind = branch === "retire-stale-behind";
    const control = { ...plane.store.state, ackedSourceSeq: behind ? 3 : 1,
      commands: plane.store.state.commands.map(command => ({ ...command, status: "completed" })),
      committedEvents: [{ eventType: "run.terminal", sourceSeq: 1, sourceEventId: randomUUID(),
        priority: 0, deliveryCount: 1, logicalEffectCount: 1, envelope: identity }] };
    const durable = captureLegacyDurablePrpCheckpoint(JSON.stringify(control), { runId: priorId, runnerInstanceId, normalizedSessionId }, artifact);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: priorId }, durable));
    durable.restoreSessionDirectory(root);

    // Box A holds the kept conversation: P's idle Runner state and Pi's transcript.
    const stateDir = join(runtime, "sessions", hash(normalizedSessionId), "runner");
    const idle = { ...identity, schema: "paperclip.runner.durable.state.v1", lifecycle: "ready",
      reconnectCount: 0, diagnostics: [], nextSourceSeq: behind ? 4 : 2, ackedSourceSeq: behind ? 3 : 1, outbox: [],
      processedCommands: {}, pendingTerminalDelivery: null, pendingProviderCleanup: null };
    await put(join(stateDir, "runner-state.json"), idle);
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", config: { provider: "pi_rpc", driver: "pi_rpc" },
      threadId: thread, lifecycle: "session_open", pendingEvents: [], queuedEvents: [], activeProviderTurnId: null,
      completedProviderTurnId: randomUUID(), toolBridge: { pending: {}, turnClosed: true } };
    await put(join(stateDir, "codex-provider-state.json"), providerState);
    // The kept conversation, in Pi's history layout (the Pi driver's pi-rpc-driver.ts and pi-history-layout.ts):
    // runner/pi-sessions/<sha256(session)>/identity.json (layout pi_history_v1) and the settle receipt of the last archived tip,
    // pi-history-settle.json; the transcript itself sits in the box home's spool, which no harness save carries.
    const sessionRoot = dirname(stateDir);
    const piRoot = join(stateDir, "pi-sessions", hash(normalizedSessionId));
    const transcript = join("home", ".paperclip-pi-spool", hash(normalizedSessionId), "session.jsonl");
    const history = `${JSON.stringify({ type: "session", version: 3, id: thread })}\n`
      + `${JSON.stringify({ type: "message", id: "leaf-kept", message: { role: "user", content: "KEPT-CONVERSATION-CANARY" } })}\n`;
    const settleFor = (runIdOfTip: string, bytes: string) => ({ v: 1, runId: runIdOfTip, receiptVersionId: `v-${randomUUID()}`,
      sessionId: thread, end: Buffer.byteLength(bytes), throughSha256: hash(bytes), leafId: "leaf-kept" });
    await put(join(piRoot, "identity.json"), { sessionId: thread, cwd: remoteCwd, layout: "pi_history_v1", model: "example/model" });
    await put(join(piRoot, "pi-history-settle.json"), settleFor(priorId, history));
    await put(join(remoteCwd, transcript), history);
    // The store's Pi archive (synthetic): P's newest settled tip, byte-exact with the kept conversation.
    // On the real case the archive held the turns the stale save missed. Nothing reads it today.
    const archiveTip = branch === "retire" ? null : { runId: priorId, sessionId: thread, end: Buffer.byteLength(history),
      throughSha256: hash(history), receiptVersionId: randomUUID(), leafId: `leaf-${randomUUID()}` };
    if (archiveTip) {
      const archived = join(runtimeRoot, `pi-archive-${priorId}`, priorId, thread);
      await put(join(archived, "session.jsonl"), history);
      await put(join(archived, "receipt.json"), { v: 1, ...archiveTip, settled: true });
    }
    // The stored session: P's warm custody save of that turn, stamped for box A.
    const backupRoot = join(root, "failover-backups", "current"), captureRoot = join(root, "failover-backups", "warm", "current");
    await cp(stateDir, join(captureRoot, "runner"), { recursive: true });
    const earlierHistory = `${JSON.stringify({ type: "session", version: 3, id: thread })}\n`;
    const earlierRunId = randomUUID();
    const stale = branch === "retire-stale" || behind;
    if (stale) {
      // The save holds the conversation as an earlier run left it: same provider thread, the earlier run's settle receipt.
      await put(join(captureRoot, "runner", "runner-state.json"), { ...idle, runId: earlierRunId, nextSourceSeq: 2, ackedSourceSeq: 1 });
      await put(join(captureRoot, "runner", "codex-provider-state.json"), { ...providerState, completedProviderTurnId: randomUUID() });
      await put(join(captureRoot, "runner", "pi-sessions", hash(normalizedSessionId), "pi-history-settle.json"), settleFor(earlierRunId, earlierHistory));
    }
    const manifest = branch === "keep" ? null : await stageWarmCustodyBackup({ captureRoot, backupRoot, execution: prior, runnerInstanceId,
      providerSessionIdentity: providerSessionIdentityFromDurableProviderState({ execution: prior, providerState }),
      sourceProviderLeaseId: boxA, completedAt: new Date(+finishedAt + 100).toISOString() });
    const stamp = manifest === null ? undefined : createNativeHarnessBackupStamp({ manifestPath: join(backupRoot, "manifest.json"),
      sessionScopeId: canonicalNativeJson({ schema: "paperclip.native-session-scope.v2", companyId, agentId,
        workspace: nativeSessionWorkspaceScope(prior), provider: { driverKind: "pi_rpc", identity: { kind: "pi_rpc" } }, normalizedSessionId }),
      authorizedProviderLeaseId: boxA, normalizedSessionId, runnerInstanceId, completedAt: manifest.completedAt });
    if (branch === "keep") await import("node:fs/promises").then(fs => fs.rm(join(root, "failover-backups"), { recursive: true, force: true }));

    // Box replaced (environment-runtime.ts:2379-2391, 2622-2636): box A is set aside and kept; box B starts empty at the
    // same path; the new lease carries the old lease's stamp and the replacement receipt.
    const keptBoxA = `${remoteCwd}.kept-box-a`;
    await rename(remoteCwd, keptBoxA);
    await mkdir(remoteCwd, { recursive: true });
    await db.insert(environments).values({ id: environmentId, name: `Box ${environmentId}`, driver: "sandbox" });
    const acquisition = { outcome: "replacement" as const, reason: "resume_failed" as const,
      cause: "native_predecessor_retirement_unproven", providerLeaseId: boxB };
    await db.insert(environmentLeases).values([
      { id: priorLeaseId, companyId, issueId, environmentId, heartbeatRunId: priorId, status: "released", releasedAt: new Date(),
        cleanupStatus: "success", provider: "boat", providerLeaseId: boxA, leasePolicy: "reuse_by_environment",
        metadata: { remoteCwd, ...(stamp ? { nativeHarnessBackup: stamp } : {}) } },
      { id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId, status: "active",
        provider: "boat", providerLeaseId: boxB, leasePolicy: "reuse_by_environment",
        metadata: { remoteCwd, ...(stamp ? { nativeHarnessBackup: stamp } : {}), sandboxLeaseAcquisition: { outcome: "replacement",
          reason: "resume_failed", cause: "native_predecessor_retirement_unproven" } } },
    ]);

    const boxTranscript = join(remoteCwd, transcript);
    const boxPiRoot = piRoot, boxRunnerState = join(stateDir, "runner-state.json");
    const readIf = async (path: string) => existsSync(path) ? await readFile(path, "utf8") : null;
    type Launch = { transcriptOnBox: string | null; backupAside: boolean; identityOnBox: boolean; settleRunId: string | null;
      runnerStateRunId: string | null; rotationRunId: string | null; movedAside: boolean };
    const rotationRunId = async () => {
      const epochs = join(sessionRoot, "authority-epochs");
      if (!existsSync(epochs)) return null;
      const { readdir } = await import("node:fs/promises");
      for (const epoch of await readdir(epochs)) {
        const state = await readIf(join(epochs, epoch, "runner-state.json"));
        if (state) return JSON.parse(state).runId as string;
      }
      return null;
    };
    const launches: Launch[] = [];
    const commands: string[] = [];
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd, environmentId, leaseId,
      providerKey: "boat", sandboxLeaseAcquisition: acquisition,
      effectiveCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
        independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false,
        runnerWebSocketIngress: true },
      async getRunnerIngressEndpoint({ path }) {
        return { kind: "authenticated_websocket", websocketUrl: `wss://example.invalid${path}`, generation: randomUUID(),
          secretHeaders: [], refresh: async () => { throw new Error("unexpected connection"); }, close: async () => {} };
      },
      runner: {
        async execute({ command, args = [], timeoutMs }) {
          commands.push(args[2] ?? command);
          if (args[2] === "paperclip-runner-launch") {
            const settle = await readIf(join(boxPiRoot, "pi-history-settle.json"));
            const runner = await readIf(boxRunnerState);
            launches.push({ transcriptOnBox: await readIf(boxTranscript), backupAside: !existsSync(join(backupRoot, "manifest.json")),
              identityOnBox: existsSync(join(boxPiRoot, "identity.json")), settleRunId: settle ? JSON.parse(settle).runId : null,
              runnerStateRunId: runner ? JSON.parse(runner).runId : null, rotationRunId: await rotationRunId(),
              movedAside: existsSync(join(root, "continuity-breaks")) });
            console.log(`[replaced-box ${branch}] box B at launch: ${spawnSync("find", [sessionRoot, "-maxdepth", "4"], { encoding: "utf8" }).stdout.split("\n").map(line => line.slice(sessionRoot.length)).filter(Boolean).join(" ")}`);
            throw new Error("fixture_stop_at_runner_launch");
          }
          const startedAt = new Date().toISOString();
          const result = spawnSync(command, args, { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
          if (result.error) throw result.error;
          return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal,
            timedOut: false, stdout: result.stdout, stderr: result.stderr };
        },
        async syncOut(operations) {
          for (const operation of operations) {
            for (const file of operation.files) {
              await mkdir(file.kind === "directory" ? file.targetPath : dirname(file.targetPath), { recursive: true });
              await cp(file.sourcePath, file.targetPath, { recursive: true, force: true });
            }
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
      },
    };
    // A pi_rpc-only provider pack the controller uploads to a new box (native-session-executor.ts:19013-19021, :19161-19310).
    // It never runs: the Runner launch is the intercepted command.
    const packSource = join(runtimeRoot, `pi-pack-${priorId}`);
    // Each pack carries a copy of node (~120 MB), and so does its upload to the box: drop both, synthetic and inside this
    // test's own directory, when the case ends, so the cases do not add up against the shared /tmp quota.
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
    const logs: string[] = [];
    // A held stop can come from backend construction itself (no save to restore): record it as the recovery's outcome.
    const backend = await createRunnerdBackend({ db, execution, runnerInstanceId, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: packSource, runnerExecutionTarget: target,
      onLog: async (_stream, text) => { logs.push(text); } }).catch((error: unknown) => error instanceof Error ? error : new Error(String(error)));
    // The runtime's first step: the exact recovery of the kept session, rebound to R2 (loadWarmNativeCheckpoint).
    const rebound: PersistedNativeSession = { ...checkpoint, identity: { ...checkpoint.identity, runId },
      providerRecoveryPolicy: "allow_replacement_after_resume_failure" };
    let thrown: unknown = backend instanceof Error ? backend : undefined;
    const recovery = backend instanceof Error ? { recovered: false as const, reason: `threw: ${backend.message}` }
      : await backend.recoverSession!(rebound, { signal: new AbortController().signal })
        .catch((error: unknown) => { thrown = error;
          return { recovered: false as const, reason: `threw: ${error instanceof Error ? error.message : String(error)}` }; });
    const movedBeforeReplacement = existsSync(join(root, "continuity-breaks"));
    const observed = { recovered: recovery.recovered, reason: "reason" in recovery ? recovery.reason : undefined, movedBeforeReplacement,
      launches: [...launches], boxBEmpty: !existsSync(boxTranscript), transcriptOnKeptBoxA: existsSync(join(keptBoxA, transcript)) };
    console.log(`[replaced-box ${branch}] exact recovery on the replacement box: ${JSON.stringify(observed)} `
      + `archiveTip=${archiveTip ? JSON.stringify({ end: archiveTip.end, throughSha256: archiveTip.throughSha256 }) : "none"}`);
    // What the runtime does next when that recovery RETURNS unrecovered under allow_replacement_after_resume_failure
    // (native-session-runtime.ts:2929-3080): a replacement session, whose open archives first. A thrown recovery fails
    // the run instead (the held stop), so no replacement follows it.
    const replacement = thrown !== undefined || backend instanceof Error ? "not attempted: the recovery threw" : await backend.openReplacementSession!({ identity: { companyId, issueId, agentId, runId,
      sessionId: normalizedSessionId }, workingDirectory: remoteCwd, signal: new AbortController().signal } as never, rebound)
      .then(() => "opened", (error: unknown) => error instanceof Error ? error.message : String(error));
    console.log(`[replaced-box ${branch}] replacement open: ${replacement}; launches=${JSON.stringify(launches.slice(observed.launches.length))} `
      + `archived=${existsSync(join(root, "continuity-breaks"))}`);
    console.log(`[replaced-box ${branch}] box commands: ${JSON.stringify(commands)}`);
    console.log(`[replaced-box ${branch}] logs: ${logs.join("").slice(-2_000)}`);
    // The contract of the repair, on the Paperclip side; the transcript itself is restored by the Pi
    // driver from the archive's tip, which this rig does not run.
    expect(observed.movedBeforeReplacement, "nothing of the kept session was moved aside").toBe(false);
    if (branch !== "retire") {
      // keep: no save of the conversation in Paperclip's store. retire-stale(-behind): the save is an earlier run's, which the
      // Runner cannot take under the predecessor's journal (runnerd-codex-transport.ts rotateAuthorityEpoch :560/:572) and the
      // staging refuses behind its cursor (stale_backup). Until the save's own run can be rotated from (a separate change), each is a
      // named, held stop a person's Retry reruns: no Runner launch, nothing moved, no new conversation.
      expect(observed.launches, "no Runner launch").toEqual([]);
      expect(thrown, "the recovery fails the run, typed, instead of returning a failure a replacement answers")
        .toBeInstanceOf(NativeCheckpointResumeRefusedError);
      expect((thrown as NativeCheckpointResumeRefusedError).reason, String(observed.reason)).toBe("pi_history_resume_refused");
      expect(replacement).toBe("not attempted: the recovery threw");
      expect(existsSync(join(root, "continuity-breaks")), "nothing moved aside after the stop either").toBe(false);
      return;
    }
    const first = observed.launches[0];
    expect(first, "the exact recovery reached a Runner launch on the replacement box").toBeDefined();
    expect(first!.identityOnBox, "the kept conversation's Pi identity (history layout) is on the box before the launch").toBe(true);
    expect(first!.rotationRunId, "the Runner state the launch rotates from is the save's").toBe(priorId);
    // The save's settle receipt names the tip of the save's own run.
    expect(first!.settleRunId, "settle receipt on the box").toBe(priorId);
  }, 60_000);
});

import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { copyFile, cp, mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import pino from "pino";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import {
  buildSshEnvLabFixtureConfig, createSshCommandManagedRuntimeRunner, getSshEnvLabSupport, startSshEnvLabFixture,
  stopSshEnvLabFixture, type SshEnvLabFixtureState,
} from "@paperclipai/adapter-utils/ssh";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  completionContracts, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { logger } from "../../middleware/logger.js";
import {
  captureLegacyDurablePrpCheckpoint, defaultCapabilityRunnerdBinary, DurablePrpControlPlane,
  PROVIDER_PACK_COMPATIBILITY, readRunnerdArtifactBinding, type PersistedNativeSession,
} from "../../vendor/paperclip-runner/index.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { canonicalNativeJson, nativeSha256 } from "./canonical.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { createNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import {
  createRunnerdBackend, nativeControllerMigrationDescriptor, nativeSessionWorkspaceScope,
  providerSessionIdentityFromDurableProviderState, stageWarmCustodyBackup,
} from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { inspectRemoteWarmSessionRecovery } from "./remote-warm-session-recovery.js";

// A runner's provider-state file can hold a provider's credentials. When the copy the server inspects on a
// runner is not valid JSON, V8's parse error quotes a fragment of the bytes. The server's caller logs the
// read failure ("remote provider state read failed") and refuses with provider_state_unreadable, so the
// failure must be one fixed message: no part of the file may reach that log line, the refusal or any cause.
// Both reads the caller makes are driven here, through the real backend preparation and a real SSH runner
// (a real sshd on this machine) at the sandbox transport edge: the idle inspection, which reads the file's
// bytes with the runner state, and the suspended read, which copies the file out with the runner's file sync.

const ssh = await getSshEnvLabSupport();
const MARKER = "SECRET-MARKER-123";
const FIXED = "runner_remote_provider_state_unavailable: invalid_json";
const MALFORMED = `{"lifecycle":"session_open","credential":${MARKER}}`;
const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
async function put(path: string, value: unknown) {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, typeof value === "string" ? value : JSON.stringify(value), { mode: 0o600 });
}

/** Every error in a chain: the error itself, then each `cause` below it. */
function errorChain(error: unknown): unknown[] {
  const chain: unknown[] = [];
  for (let current = error; current !== undefined && current !== null && chain.length < 16;
    current = (current as { cause?: unknown }).cause) {
    chain.push(current);
    if (typeof current !== "object") break;
  }
  return chain;
}
const chainTexts = (error: unknown) => errorChain(error).flatMap(entry => entry instanceof Error
  ? [`message: ${entry.message}`, `stack: ${entry.stack ?? ""}`]
  : [`value: ${typeof entry === "object" ? JSON.stringify(entry) : String(entry)}`]);

/** Keeps every line the server's own logger writes until `restore`. */
function captureServerLog() {
  const lines: string[] = [];
  const streamSym = pino.symbols.streamSym as unknown as symbol;
  const holder = logger as unknown as Record<symbol, unknown>;
  const destination = holder[streamSym];
  holder[streamSym] = { write: (line: string) => { lines.push(line); } };
  return { lines, restore: () => { holder[streamSym] = destination; } };
}

const suite = process.platform === "linux" && ssh.supported && existsSync(defaultCapabilityRunnerdBinary())
  ? describeEmbeddedPostgres : describe.skip;
suite("a provider state that is not valid JSON, inspected on a runner over SSH", () => {
  const environment = nativeRestartFixture();
  let sshd: SshEnvLabFixtureState | undefined;
  beforeAll(async () => {
    sshd = await startSshEnvLabFixture({ statePath: join(environment.current.runtimeRoot, "sshd", "state.json") });
  }, 60_000);
  afterAll(async () => { if (sshd) await stopSshEnvLabFixture(sshd); }, 60_000);

  let parseError = "";
  beforeAll(() => {
    try { JSON.parse(MALFORMED); } catch (error) { parseError = (error as Error).message; }
  });

  /**
   * A kept runner box over SSH holding one session's journals: the predecessor run's runner state (`lifecycle`)
   * and a provider-state file holding `MALFORMED`. Returns what the backend preparation needs.
   */
  async function boxWithMalformedProviderState(lifecycle: "ready" | "suspended") {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId: priorId, native } = await environment.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId } = native;
    const identity = { runId: priorId, normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId };
    const runId = randomUUID(), environmentId = randomUUID(), providerLeaseId = randomUUID();
    const priorLeaseId = randomUUID(), leaseId = randomUUID(), leaseOwner = randomUUID(), thread = randomUUID();
    const remoteCwd = join(runtimeRoot, priorId), runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    await mkdir(remoteCwd, { recursive: true, mode: 0o700 });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const prior: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: priorId, executionWorkspaceId: priorId },
      provider: { kind: "pi_rpc", model: "example/model" },
      workspace: { cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
      task: { identifier: issueId, title: "Idle turn", prompt: "First", description: null, workMode: "standard" },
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
    await db.update(heartbeatRuns).set({ status: "succeeded", createdAt: new Date(+finishedAt - 1000), finishedAt,
      driverKind: "pi_rpc", sessionIdAfter: thread, nativePhase: "committed", runnerProfileJson: {
        nativeExecutionInput: prior, sessionCheckpoint: checkpoint, nativeControllerRecovery,
      } }).where(eq(heartbeatRuns.id, priorId));
    const resultId = randomUUID();
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: priorId, completionContractId: contract.id,
      serverFingerprint: hash(priorId), schemaStatus: "valid", resultJson: { reportedWorkDisposition: "done" }, canonicalSha256: hash("done") });
    const controller = await currentNativeControllerIdentity();
    const hostHash = (await currentControllerProcess()).hostHash;
    // The predecessor's Runner: a real process that has exited, so its recorded lineage is provably gone.
    const child = JSON.parse(execFileSync(process.execPath, ["-e",
      `console.log(JSON.stringify({pid:process.pid, started:Number(require('node:fs').readFileSync('/proc/self/stat','utf8').split(' ')[21])}))`],
    { encoding: "utf8" })) as { pid: number; started: number };
    await db.update(nativeRunFinalizations).set({ phase: "committed", resultId, controllerPid: child.pid,
      controllerBootId: randomUUID(), controllerProcessStartedAt: finishedAt, controllerHostHash: hostHash,
    }).where(eq(nativeRunFinalizations.runId, priorId));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running",
      runtimeMode: "native", nativeSessionId: normalizedSessionId, runnerInstanceId, driverKind: "pi_rpc", sessionIdBefore: thread,
      runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 120_000), controllerBootId: controller.bootId, controllerPid: controller.pid,
      controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: hostHash });

    const binary = defaultCapabilityRunnerdBinary(), artifact = readRunnerdArtifactBinding(binary);
    const plane = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), identity,
      expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
    plane.queueCommand("turn.start", {});
    const control = { ...plane.store.state, ackedSourceSeq: 1,
      commands: plane.store.state.commands.map(command => ({ ...command, status: "completed" })),
      committedEvents: [{ eventType: "run.terminal", sourceSeq: 1, sourceEventId: randomUUID(),
        priority: 0, deliveryCount: 1, logicalEffectCount: 1, envelope: identity }] };
    const durable = captureLegacyDurablePrpCheckpoint(JSON.stringify(control), { runId: priorId, runnerInstanceId, normalizedSessionId }, artifact);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: priorId }, durable));
    durable.restoreSessionDirectory(root);

    const stateDir = join(runtime, "sessions", hash(normalizedSessionId), "runner");
    const boot = (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
    await put(join(stateDir, "runner-process.identity"), [randomUUID(), child.pid, finishedAt.toISOString(), runnerInstanceId,
      `linux:${boot}:${child.started}`, ""].join("\n"));
    await put(join(stateDir, "process-lineage", `writer-${child.pid}.json`), { schema: "paperclip.runner.process-lineage-writer.v1", writer: child });
    await put(join(stateDir, "runner-state.json"), { ...identity, schema: "paperclip.runner.durable.state.v1", lifecycle,
      reconnectCount: 1, diagnostics: ["earlier"], nextSourceSeq: 2, ackedSourceSeq: 1, outbox: [],
      processedCommands: {}, pendingTerminalDelivery: null, pendingProviderCleanup: null });
    // The server's saved copy of the session was taken while the provider state was still valid.
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", config: { provider: "pi_rpc", driver: "pi_rpc" },
      threadId: thread, lifecycle: "session_open", pendingEvents: [], queuedEvents: [], activeProviderTurnId: null,
      completedProviderTurnId: randomUUID(), toolBridge: { pending: {}, turnClosed: true } };
    await put(join(stateDir, "codex-provider-state.json"), providerState);
    const transcript = join("pi-sessions", hash(normalizedSessionId), "session.jsonl");
    await put(join(stateDir, transcript), `${JSON.stringify({ type: "session", version: 3, id: thread })}\n`);
    // An idle warm turn also has the server's custody copy of it, stamped on the predecessor's lease.
    let stamp: ReturnType<typeof createNativeHarnessBackupStamp> | undefined;
    if (lifecycle === "ready") {
      const backupRoot = join(root, "failover-backups", "current"), captureRoot = join(root, "failover-backups", "warm", "current");
      await cp(stateDir, join(captureRoot, "runner"), { recursive: true });
      const manifest = await stageWarmCustodyBackup({ captureRoot, backupRoot, execution: prior, runnerInstanceId,
        providerSessionIdentity: providerSessionIdentityFromDurableProviderState({ execution: prior, providerState }),
        sourceProviderLeaseId: providerLeaseId, completedAt: new Date(+finishedAt + 100).toISOString() });
      stamp = createNativeHarnessBackupStamp({ manifestPath: join(backupRoot, "manifest.json"),
        sessionScopeId: canonicalNativeJson({ schema: "paperclip.native-session-scope.v2", companyId, agentId,
          workspace: nativeSessionWorkspaceScope(prior), provider: { driverKind: "pi_rpc", identity: { kind: "pi_rpc" } }, normalizedSessionId }),
        authorizedProviderLeaseId: providerLeaseId, normalizedSessionId, runnerInstanceId, completedAt: manifest.completedAt });
    }
    // Then the file on the box stopped being valid JSON. Made-up bytes; the marker stands for a credential.
    await put(join(stateDir, "codex-provider-state.json"), MALFORMED);

    await db.insert(environments).values({ id: environmentId, name: `Kept box ${environmentId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values([
      { id: priorLeaseId, companyId, issueId, environmentId, heartbeatRunId: priorId, status: "expired", releasedAt: new Date(),
        cleanupStatus: "success", provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment",
        metadata: stamp ? { remoteCwd, nativeHarnessBackup: stamp } : { remoteCwd } },
      { id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId, status: "active",
        provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } },
    ]);

    // A retained provider pack with a real executable and digests. No model call is made.
    const pack = join(runtime, "provider-pack");
    await mkdir(join(pack, "dist"), { recursive: true });
    await mkdir(join(runtime, "bin"), { recursive: true });
    await copyFile(binary, join(runtime, "bin", "paperclip-runnerd"));
    await copyFile(process.execPath, join(pack, "node"));
    await put(join(pack, "production-lock"), "test\n");
    const payload = { target: { platform: process.platform, architecture: process.arch }, pins: { nodeMinimum: "20.0.0" },
      compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pi_rpc: { resources: { path: "dist" } },
      distDigest: `sha256:${hash("")}`, artifacts: { nodeCommand: { path: "node", sha256: `sha256:${hash(await readFile(process.execPath))}` },
        productionLock: { path: "production-lock", sha256: `sha256:${hash("test\n")}` } } };
    const packManifest = { schema: "paperclip-runner/remote-provider-pack/v1", payload, digest: `sha256:${hash(canonicalProviderPackJson(payload))}` };
    await put(join(pack, "provider-pack.json"), packManifest);
    await put(join(root, "provider-pack-authority.json"), { schema: "paperclip.remote-provider-pack-authority.v1", manifest: packManifest,
      runnerArtifact: artifact, binding: { companyId, agentId, workspaceId: environmentLeaseId, sessionId: normalizedSessionId,
        runnerInstanceId, environmentLeaseId, remoteCwd, providerDigest: nativeSha256(execution.provider) } });

    // The transport edge: the real SSH runner, with its file sync, to the real sshd. It never starts a Runner here.
    const config = await buildSshEnvLabFixtureConfig(sshd!);
    const sshRunner = createSshCommandManagedRuntimeRunner({ spec: { ...config, remoteCwd }, fileSync: true });
    const runnerLaunches: string[] = [];
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd, environmentId, leaseId,
      providerKey: "boat", sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
      effectiveCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
        independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false,
        runnerWebSocketIngress: true },
      async getRunnerIngressEndpoint({ path }) {
        return { kind: "authenticated_websocket", websocketUrl: `wss://example.invalid${path}`, generation: randomUUID(),
          secretHeaders: [], refresh: async () => { throw new Error("unexpected connection"); }, close: async () => {} };
      },
      runner: {
        syncIn: sshRunner.syncIn,
        syncOut: sshRunner.syncOut,
        async execute(command) {
          if (command.args?.[2] === "paperclip-runner-launch") {
            runnerLaunches.push(command.command);
            throw new Error("unexpected runner launch");
          }
          return sshRunner.execute(command);
        },
      },
    };
    return { db, execution, identity, checkpoint, control, target, binary, pack, runnerInstanceId, leaseOwner, controller,
      priorId, runnerLaunches };
  }

  /** Lines that carry any part of the file or of V8's message about it. */
  const leaked = (texts: string[]) => {
    const fragments = [MARKER.slice(0, 10), parseError, "Unexpected token", "is not valid JSON"];
    return texts.filter(text => fragments.some(fragment => text.includes(fragment)));
  };
  /** The caller's own log line for a failed provider-state read, as the server wrote it. */
  const readFailures = (lines: string[]) => lines.map(line => JSON.parse(line) as { msg?: string; err?: { message?: string } })
    .filter(entry => entry.msg === "remote provider state read failed");

  it("the idle inspection refuses it, and its log line, refusal and causes quote none of it", async () => {
    // The premise: V8's own message for these bytes quotes part of them.
    expect(parseError).toContain(MARKER.slice(0, 10));
    const box = await boxWithMalformedProviderState("ready");
    const runLog: string[] = [];
    const recovery = await inspectRemoteWarmSessionRecovery({ db: box.db, execution: box.execution, target: box.target,
      identity: box.identity, readControlState: () => box.control,
      matchesExecution: saved => saved.binding.runId === box.priorId && saved.session.normalizedSessionId === box.identity.normalizedSessionId,
      loadCheckpoint: () => box.checkpoint, canReuseProcess: () => true });
    expect(recovery).not.toBeNull();
    const log = captureServerLog();
    let failure: unknown;
    try {
      // The gone warm Runner's journals are inspected (idle_ready) before anything relaunches it.
      await createRunnerdBackend({ db: box.db, execution: box.execution, runnerInstanceId: box.runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: box.binary, runnerRemoteProviderPackPath: box.pack,
        runnerExecutionTarget: box.target, onLog: async (_stream, chunk) => { runLog.push(chunk); },
        remoteWarmRecovery: { ...recovery!, checkpoint: box.checkpoint,
          launchOwner: { bootId: box.controller.bootId, leaseOwner: box.leaseOwner, generation: 0 },
          revalidate: () => recovery!.revalidate(box.leaseOwner), onExitedIdlePredecessor: () => undefined } })
        .then(() => { throw new Error("the backend was prepared over a malformed provider state"); }, error => { failure = error; });
    } finally { log.restore(); }

    expect(leaked([...log.lines.map(line => `log: ${line}`), ...runLog.map(line => `run log: ${line}`), ...chainTexts(failure)]))
      .toEqual([]);
    expect(readFailures(log.lines).map(entry => entry.err?.message)).toEqual([FIXED]);
    expect(runLog.join("")).toContain("proof_failed: runner_harness_state_mismatch: provider_state_unreadable");
    expect(box.runnerLaunches).toEqual([]);
  }, 60_000);

  it("the suspended read refuses it, and its log line, refusal and causes quote none of it", async () => {
    expect(parseError).toContain(MARKER.slice(0, 10));
    const box = await boxWithMalformedProviderState("suspended");
    const runLog: string[] = [];
    const log = captureServerLog();
    let outcome: unknown;
    try {
      const backend = await createRunnerdBackend({ db: box.db, execution: box.execution, runnerInstanceId: box.runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: box.binary, runnerRemoteProviderPackPath: box.pack,
        runnerExecutionTarget: box.target, onLog: async (_stream, chunk) => { runLog.push(chunk); } });
      // Resuming on the kept box first reads its suspended journals (host preparation) before any Runner starts.
      outcome = await backend.recoverSession!(box.checkpoint, { signal: new AbortController().signal })
        .catch((error: unknown) => ({ thrown: error }));
    } finally { log.restore(); }

    const result = outcome as { recovered?: boolean; cause?: unknown; thrown?: unknown };
    const refusal = result.thrown ?? result.cause;
    expect(leaked([...log.lines.map(line => `log: ${line}`), ...runLog.map(line => `run log: ${line}`), ...chainTexts(refusal)]))
      .toEqual([]);
    expect(readFailures(log.lines).map(entry => entry.err?.message)).toEqual([FIXED]);
    expect(result.recovered).not.toBe(true);
    expect(chainTexts(refusal).join("\n")).toContain("runner_harness_state_mismatch: provider_state_unreadable");
    expect(box.runnerLaunches).toEqual([]);
  }, 60_000);
});

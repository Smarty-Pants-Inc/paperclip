import { spawn, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { copyFile, mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, describe, expect, it } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  captureLegacyDurablePrpCheckpoint, defaultCapabilityRunnerdBinary, DurablePrpControlPlane,
  PROVIDER_PACK_COMPATIBILITY, readRunnerdArtifactBinding, type PersistedNativeSession,
} from "../../vendor/paperclip-runner/index.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { nativeSha256 } from "./canonical.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { createRunnerdBackend, nativeControllerMigrationDescriptor } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { inspectRemoteWarmSessionRecovery } from "./remote-warm-session-recovery.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { verifyLostBoxCustody } from "./lost-box-custody.js";

/**
 * The INTEGRATED lost-box settle, PG and executor side: real embedded Postgres rows for B (cut mid-turn, failed with no result, its box stopped by the product, its
 * persisted recovery non-null) and H (the kept-session continuation on a new lease of the SAME box); the box is a real disposable directory with B's own files (Runner
 * `ready` with ONE unacknowledged event and every command answered, provider `turn_active` with a thread and nothing pending, a version-3 Pi session cut mid-line, the
 * process marker and lineage writer); the sandbox target's runner runs every command for real in that directory, the executor's own custody scripts, the process check
 * and the REAL runnerd `reap-lineage`; the real recovery inspection hands H its recovery, and createRunnerdBackend settles under it. Synthetic ids only.
 *
 * Not covered here (the helper that launches a real runnerd and Pi proxy under the target owns it): the relaunch, the suspend and the resume. The ordering of what
 * the executor sends to the box is recorded, and the cases assert it.
 */
const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
async function put(path: string, value: unknown) {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, typeof value === "string" ? value : JSON.stringify(value), { mode: 0o600 });
}
const startTicks = async (pid: number) => Number((await readFile(`/proc/${pid}/stat`, "utf8")).replace(/^.*\) /, "").split(" ")[19]);

const children: number[] = [];
afterEach(() => { for (const pid of children.splice(0)) { try { process.kill(pid, "SIGKILL"); } catch { /* gone */ } } });

// The runnerd under test must be built from the Rust sources of THIS head. The binary's build metadata carries no commit, so the builder states the git tree id of
// packages/paperclip-runner/runner it built from (PAPERCLIP_RUNNERD_BUILD_RUNNER_TREE). Evidence runs set PAPERCLIP_REQUIRE_RUNNERD=1: a missing binary, or a stated tree that
// is not this head's, then FAILS instead of skipping or passing on another build. Without the flag a missing binary skips, as the exited-idle suite does.
const runnerdBinary = defaultCapabilityRunnerdBinary();
const requireRunnerd = process.env.PAPERCLIP_REQUIRE_RUNNERD === "1";
const headRunnerTree = (() => {
  try { return spawnSync("git", ["rev-parse", "HEAD:packages/paperclip-runner/runner"], { cwd: dirname(runnerdBinary), encoding: "utf8" }).stdout.trim(); } catch { return ""; }
})();
const runnerdProblem = !existsSync(runnerdBinary) ? `runnerd binary missing at ${runnerdBinary}`
  : requireRunnerd && process.env.PAPERCLIP_RUNNERD_BUILD_RUNNER_TREE !== headRunnerTree
    ? `runnerd built from runner tree ${process.env.PAPERCLIP_RUNNERD_BUILD_RUNNER_TREE ?? "(not stated)"}, this head's is ${headRunnerTree || "(unreadable)"}` : null;
if (existsSync(runnerdBinary)) {
  process.stdout.write(`RUNNERD_UNDER_TEST sha256=${hash(readFileSync(runnerdBinary))} path=${runnerdBinary} build_runner_tree=${process.env.PAPERCLIP_RUNNERD_BUILD_RUNNER_TREE ?? "unstated"} head_runner_tree=${headRunnerTree} required=${requireRunnerd}\n`);
}
if (requireRunnerd && runnerdProblem) describe("the runnerd under test", () => { it("is built from this head", () => { throw new Error(runnerdProblem); }); });
const suite = process.platform === "linux" && !runnerdProblem ? describeEmbeddedPostgres : describe.skip;
suite("the lost-box settle of a cut turn, from the rows to the box", () => {
  const environment = nativeRestartFixture();

  async function scene(options: { processAlive: boolean }) {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId: ownerId, native } = await environment.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId } = native;
    const identity = { runId: ownerId, normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId };
    const keptId = randomUUID(), environmentId = randomUUID(), providerLeaseId = randomUUID();
    const ownerLeaseId = randomUUID(), keptLeaseId = randomUUID(), leaseOwner = randomUUID(), thread = randomUUID();
    const remoteCwd = join(runtimeRoot, ownerId), runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const prior: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: ownerId, executionWorkspaceId: ownerId },
      provider: { kind: "pi_rpc", model: "example/model" },
      workspace: { cwd: remoteCwd, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
      task: { identifier: issueId, title: "Cut turn", prompt: "First", description: null, workMode: "standard" },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    const execution = { ...prior, binding: { ...prior.binding, runId: keptId, executionWorkspaceId: keptId }, task: { ...prior.task, prompt: "Second" } };
    const { root, configDigest } = nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc"));
    // The checkpoint names no open turn: the database session params carry none.
    const checkpoint: PersistedNativeSession = { backendKind: "runner", driverKind: "pi_rpc", sessionId: thread, providerSessionId: thread,
      workingDirectory: remoteCwd, activeTurnId: null, pendingRuntimeRequests: [],
      identity: { companyId, issueId, agentId, runId: ownerId, sessionId: normalizedSessionId } };
    const nativeControllerRecovery = createNativeControllerRecovery(checkpoint, { configDigest, processConfigDigest: null },
      { runId: ownerId, runnerInstanceId, normalizedSessionId });
    const now = Date.now(), at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000);
    const controller = await currentNativeControllerIdentity();
    const hostHash = (await currentControllerProcess()).hostHash;

    // B: failed with no result; this same server process was its controller and released it.
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_provider_terminal_failed", createdAt: at(180), startedAt: at(180), finishedAt: at(120),
      driverKind: "pi_rpc", nativeSessionId: normalizedSessionId, runnerInstanceId, responsibleUserId: "person-a", sessionIdAfter: thread,
      contextSnapshot: { issueId }, runnerProfileJson: { nativeExecutionInput: prior, sessionCheckpoint: checkpoint, nativeControllerRecovery } })
      .where(eq(heartbeatRuns.id, ownerId));
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "session.failed", seq: 10,
      payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } });
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt: 1, resultId: null, failureCode: "native_provider_terminal_failed",
      failureDetail: { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false }, recoveryState: "blocked",
      controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: hostHash,
      leaseOwner: null, leaseExpiresAt: at(120) }).where(eq(nativeRunFinalizations.runId, ownerId));
    await db.insert(environments).values({ id: environmentId, name: `Lost box ${environmentId}`, driver: "sandbox" });
    const ownerLease = { companyId, id: ownerLeaseId, issueId, heartbeatRunId: ownerId, provider: "boat", providerLeaseId };
    const receipt = { ...remoteTerminationReceipt(ownerLease, { providerLeaseId, state: "stopped" })!, confirmedAt: at(100).toISOString() };
    // B's lease is `expired` with the product's stop receipt, stamped at the instant H's lease was acquired.
    await db.insert(environmentLeases).values({ ...ownerLease, environmentId, status: "expired", leasePolicy: "reuse_by_environment", createdAt: at(180),
      updatedAt: at(1), metadata: { remoteCwd, remoteExecutionTermination: receipt } });

    // H: the continuation on a new lease of the same box.
    await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native",
      nativeSessionId: normalizedSessionId, runnerInstanceId, driverKind: "pi_rpc", sessionIdBefore: thread, createdAt: at(1), responsibleUserId: null,
      contextSnapshot: { issueId, retryOfRunId: ownerId, keptSessionContinuation: true },
      runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: keptId }).where(eq(issues.id, issueId));
    await db.insert(environmentLeases).values({ id: keptLeaseId, companyId, issueId, environmentId, heartbeatRunId: keptId, status: "active",
      provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", createdAt: at(1), metadata: { remoteCwd } });
    await db.insert(nativeRunFinalizations).values({ runId: keptId, companyId, issueId, phase: "observed", leaseOwner, leaseExpiresAt: new Date(now + 120_000),
      controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: hostHash });

    // B's controller journal: its commands answered, no committed event (the cut was mid-turn); the saved checkpoint rows.
    const binary = defaultCapabilityRunnerdBinary(), artifact = readRunnerdArtifactBinding(binary);
    const plane = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"), identity,
      expectedRunnerVersion: artifact.version, expectedRunnerDigest: artifact.digest });
    plane.queueCommand("turn.start", {});
    const control = { ...plane.store.state, commands: plane.store.state.commands.map(command => ({ ...command, status: "completed" })), committedEvents: [] };
    const durable = captureLegacyDurablePrpCheckpoint(JSON.stringify(control), { runId: ownerId, runnerInstanceId, normalizedSessionId }, artifact);
    await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId: ownerId }, durable));
    durable.restoreSessionDirectory(root);

    // The box: B's own files. The process B's marker names is alive (a real child) or gone (one that exited).
    const stateDir = join(runtime, "sessions", hash(normalizedSessionId), "runner");
    const boot = (await readFile("/proc/sys/kernel/random/boot_id", "utf8")).trim();
    let pid: number, started: number;
    if (options.processAlive) {
      const child = spawn(process.execPath, ["-e", "setTimeout(() => {}, 600000)", "--", "--runner-id", runnerInstanceId], { detached: true, stdio: "ignore" });
      child.unref();
      pid = child.pid!; children.push(pid);
      started = await startTicks(pid);
    } else {
      const child = spawnSync(process.execPath, ["-e", "console.log(process.pid)"], { encoding: "utf8" });
      pid = Number(child.stdout.trim());
      // The ticks of a process that already exited cannot be read: the marker carries a plausible start, and the check answers "not running".
      started = 1;
    }
    const nonce = randomUUID();
    await put(join(stateDir, "runner-process.identity"), [nonce, pid, at(180).toISOString(), runnerInstanceId, `linux:${boot}:${started}`, ""].join("\n"));
    await put(join(stateDir, "process-lineage", `writer-${pid}.json`), { schema: "paperclip.runner.process-lineage-writer.v1", writer: { pid, started } });
    const runnerState = { ...identity, schema: "paperclip.runner.durable.state.v1", lifecycle: "ready", generation: 2, reconnectCount: 3, diagnostics: ["earlier"],
      recoverableFailure: null, pendingTerminalDelivery: null, pendingProviderCleanup: null, lastControllerCommandSeq: 3, ackedSourceSeq: 12, nextSourceSeq: 14,
      backpressure: false, processedCommands: { prepare: { status: "completed" }, open: { status: "completed" }, turn: { status: "completed" } },
      outbox: [{ sourceSeq: 13, priority: 1, eventType: "runner.reconciled", byteSize: 512,
        envelope: { kind: "event", runId: ownerId, runnerInstanceId, normalizedSessionId, payload: { runId: ownerId, sourceSeq: 13 } } }] };
    await put(join(stateDir, "runner-state.json"), runnerState);
    const providerState = { schema: "paperclip.runner.codex-provider-state.v1", config: { provider: "pi_rpc", driver: "pi_rpc" }, threadId: thread,
      providerSessionId: thread, lifecycle: "turn_active", providerProcessGeneration: 1, activeProviderTurnId: randomUUID(), ambiguousTurnStartPending: false,
      pendingEvents: [], queuedEvents: [],
      toolBridge: { authorized: 71, catalogOperations: 71, pending: 0, turnClosed: false, completed: 0, settledResults: 0, settledCallIds: 0, settledCallFilter: 1 } };
    await put(join(stateDir, "codex-provider-state.json"), providerState);
    const transcript = join("pi-sessions", hash(normalizedSessionId), "session.jsonl");
    const session = `${JSON.stringify({ type: "session", version: 3, id: thread })}\n${JSON.stringify({ type: "message", message: { role: "user", content: "First" } })}\n{"type":"message","te`;
    await put(join(stateDir, transcript), session);

    // A retained pack with a real executable and digests (as the exited-idle case): no model call is made in backend preparation.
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

    // The target: every command the executor sends runs for real in the box's directory; each is recorded by its label.
    const sent: string[] = [];
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd, environmentId, leaseId: keptLeaseId,
      providerKey: "boat", sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
      effectiveCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
        independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false,
        runnerWebSocketIngress: true },
      runner: {
        async execute({ command, args = [], timeoutMs }) {
          const label = args[2] ?? args[0] ?? "";
          sent.push(label === "paperclip-lost-box-custody" ? `custody:${(args[1] ?? "").includes("cp -p") ? "copy" : "read"}` : label);
          if (label === "paperclip-runner-launch") throw new Error("unexpected dispatch");
          if (command !== "sh" && !command.startsWith(`${runtime}/`)) throw new Error("unexpected executable");
          const startedAt = new Date().toISOString();
          const result = spawnSync(command, args, { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
          if (result.error) throw result.error;
          return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal, timedOut: false, stdout: result.stdout, stderr: result.stderr };
        },
        async syncOut() { throw new Error("unexpected transfer"); },
      },
    };
    const recovery = await inspectRemoteWarmSessionRecovery({ db, execution, target, identity, readControlState: () => control,
      matchesExecution: saved => saved.binding.runId === ownerId && saved.session.normalizedSessionId === normalizedSessionId,
      loadCheckpoint: () => checkpoint, canReuseProcess: () => false, lostBoxKeptRunId: keptId });
    const logs: string[] = [];
    let kept: { directory: string } | undefined;
    const prepare = () => createRunnerdBackend({ db, execution, runnerInstanceId, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: pack, runnerExecutionTarget: target,
      onLog: async (_stream: string, line: string) => { logs.push(line); },
      remoteWarmRecovery: { ...recovery!, launchOwner: { bootId: controller.bootId, leaseOwner, generation: 0 },
        revalidate: () => recovery!.revalidate(leaseOwner), onExitedIdlePredecessor: () => undefined,
        onLostBoxCustody: (capture: { directory: string }) => { kept = capture; } } } as never);
    return { db, recovery, prepare, sent, logs, kept: () => kept, ownerId, ownerLeaseId, pid, stateDir, runnerState, providerState, session, transcript, remoteCwd };
  }

  // The first joint case: a Runner process that still answers is NEVER adopted or settled for a product-stopped box's owner. The settle is refused before anything is kept,
  // reaped or sent to the provider, and the live process and the box's files are untouched.
  it("refuses the settle while the owner's Runner process is alive: nothing is kept, reaped or launched", async () => {
    const s = await scene({ processAlive: true });
    expect(s.recovery, "the real inspection hands H the recovery of B").not.toBeNull();
    expect(s.recovery!.lostBoxOwner).toBe(true);
    await expect(s.prepare()).rejects.toThrow("lost_box_runner_process_alive");
    expect(() => process.kill(s.pid, 0), "the owner's process is still alive").not.toThrow();
    expect(s.sent.filter(label => label.startsWith("custody:") || label === "paperclip-runner-predecessor-reap" || label === "paperclip-runner-launch")).toEqual([]);
    expect(s.kept()).toBeUndefined();
    const [lease] = await s.db.select().from(environmentLeases).where(eq(environmentLeases.id, s.ownerLeaseId));
    expect((lease!.metadata as Record<string, unknown>).lostBoxCustody).toBeUndefined();
    expect(JSON.parse(await readFile(join(s.stateDir, "runner-state.json"), "utf8"))).toEqual(s.runnerState);
    expect(await readFile(join(s.stateDir, s.transcript), "utf8")).toBe(s.session);
    expect(existsSync(join(s.stateDir, "process-lineage", `writer-${s.pid}.json`))).toBe(true);
  }, 60_000);

  // The second: the process is gone (the box was stopped). The executor keeps the untouched original of the box's files FIRST (read from the real files, verified), then reaps
  // the dead writer's lineage with the real runnerd, then builds the settling backend. The relaunch itself is the helper's.
  it("keeps the untouched original before the reap, then reaps with the real runnerd and builds the settling backend", async () => {
    const s = await scene({ processAlive: false });
    const original = { state: await readFile(join(s.stateDir, "runner-state.json"), "utf8"), provider: await readFile(join(s.stateDir, "codex-provider-state.json"), "utf8") };
    const backend = await s.prepare();
    expect(backend).toHaveProperty("recoverSession");
    const copyAt = s.sent.indexOf("custody:copy"), reapAt = s.sent.indexOf("paperclip-runner-predecessor-reap");
    expect(copyAt, "the Pi session was copied").toBeGreaterThanOrEqual(0);
    expect(reapAt, "the lineage was reaped after the copy").toBeGreaterThan(copyAt);
    expect(s.sent).not.toContain("paperclip-runner-launch");
    const custody = s.kept()!.directory;
    expect(verifyLostBoxCustody(custody)).toMatchObject({ ok: true });
    expect(await readFile(join(custody, "runner-state.json"), "utf8")).toBe(original.state);
    expect(await readFile(join(custody, "codex-provider-state.json"), "utf8")).toBe(original.provider);
    expect(await readdir(custody)).toEqual(expect.arrayContaining(["controller-checkpoint-rows.json", "pi-session.sha256.json", "runner-process.identity"]));
    expect(existsSync(join(s.stateDir, "process-lineage", `writer-${s.pid}.json`)), "the dead writer's lineage was reaped").toBe(false);
    const [lease] = await s.db.select().from(environmentLeases).where(eq(environmentLeases.id, s.ownerLeaseId));
    expect((lease!.metadata as Record<string, unknown>).lostBoxCustody).toMatchObject({ objectStore: false });
    expect(s.logs.join("\n")).toContain("Kept the untouched original of the stopped box's session");
  }, 60_000);
});

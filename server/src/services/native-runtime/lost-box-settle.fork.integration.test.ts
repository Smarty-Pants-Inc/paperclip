import { spawn, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { copyFile, mkdir, readFile, readdir, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  completionContracts, nativeRunResults, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import {
  captureLegacyDurablePrpCheckpoint, DurablePrpControlPlane,
  PROVIDER_PACK_COMPATIBILITY, readRunnerdArtifactBinding, type PersistedNativeSession,
} from "../../vendor/paperclip-runner/index.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { nativeSha256 } from "./canonical.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { insertMigratedNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { createRunnerdBackend, executePaperclipNativeSession, nativeControllerMigrationDescriptor, persistLostBoxPreimagesFirst, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { canonicalProviderPackJson } from "./remote-provider-pack-verification.js";
import { inspectRemoteWarmSessionRecovery } from "./remote-warm-session-recovery.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { LOST_BOX_CUSTODY_ENTRY, verifyLostBoxCustody } from "./lost-box-custody.js";
import { createLocalSandboxPiBox, localSandboxPiBoxUnavailable, LOCAL_BOX_RUNNERD } from "../../__tests__/helpers/local-sandbox-pi-box.js";

// The options every runnerd transport is built with (a pass-through spy: the real transport is still built), so the executor's call sites can be read: the settle's transport and
// the transport of H's answering backend after the settle.
const transportOptions = vi.hoisted(() => ({ built: [] as Array<Record<string, unknown>> }));
vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const original = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  return { ...original, createRunnerdCodexTransport: (options: Record<string, unknown>) => {
    transportOptions.built.push(options);
    return (original.createRunnerdCodexTransport as (options: Record<string, unknown>) => unknown)(options);
  } };
});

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
// Every case runs the build the local box runs (runner/target/debug, or PAPERCLIP_LOCAL_BOX_RUNNERD): never the packaged dist/bin copy that defaultCapabilityRunnerdBinary() prefers.
const runnerdBinary = LOCAL_BOX_RUNNERD;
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
    const binary = LOCAL_BOX_RUNNERD, artifact = readRunnerdArtifactBinding(binary);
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
    // What the executor does first for a keep-stamped continuation: the server's local preimages are written down before the backend is built (the backend refuses without them).
    const prepare = async () => { await persistLostBoxPreimagesFirst({ db, execution, useRunnerd: true, runnerExecutionTarget: target } as never); return createRunnerdBackend({ db, execution, runnerInstanceId, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: pack, runnerExecutionTarget: target,
      onLog: async (_stream: string, line: string) => { logs.push(line); },
      remoteWarmRecovery: { ...recovery!, launchOwner: { bootId: controller.bootId, leaseOwner, generation: 0 },
        revalidate: () => recovery!.revalidate(leaseOwner), onExitedIdlePredecessor: () => undefined,
        onLostBoxCustody: (capture: { directory: string }) => { kept = capture; } } } as never); };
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

  // CASE 3 (a real Runner and a real Pi proxy on a local box): B's real turn is cut with its box, the product's rows are written over it, and H's executor settles B under
  // the real inspection. Thread opens and resumes are counted per phase from the provider's own call log. A completion contract is bound (as every product run's is).
  const real = localSandboxPiBoxUnavailable ? it.skip : it;
  // B's server-side controller journal, as the database holds it for H's inspection: "pre-cut" = as persisted when the box was cut (the last command is the completed turn.start,
  // the shape the product's B had when its box was stopped); "post-cut" = after B's own executor, still alive in this process, reacted to the dead transport.
  const case3 = (journalAs: "pre-cut" | "post-cut" | "post-cut-maintenance-admitted", providerSession: "as_snapshotted" | "thread_id" = "as_snapshotted", finish: "backend" | "executor" = "backend") => async () => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId: ownerId, native } = await environment.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId } = native;
    const box = await createLocalSandboxPiBox({ remoteCwd: join(runtimeRoot, ownerId), providerFlags: finish === "executor" ? ["--linger-first-process-only"] : ["--linger-after-turn-start"] });
    process.stdout.write(`RUNNERD_UNDER_TEST sha256=${box.runnerdSha256} path=${box.runnerBinary}\n`);
    const logs: string[] = [];
    try {
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const prior: NativeExecutionInputV1 = {
        schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: ownerId, executionWorkspaceId: ownerId },
        provider: { kind: "pi_rpc", model: "example/model" },
        workspace: { cwd: box.remoteCwd, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
        task: { identifier: issueId, title: "Cut turn", prompt: "First", description: null, workMode: "standard" },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      };
      const controller = await currentNativeControllerIdentity();
      const environmentId = randomUUID(), ownerLeaseId = randomUUID(), providerLeaseId = randomUUID();
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { nativeExecutionInput: prior,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } }).where(eq(heartbeatRuns.id, ownerId));
      // B is executing: its finalization row is owned by this server process, as the executor's checkpoint persistence requires.
      await db.update(nativeRunFinalizations).set({ leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 600_000), controllerBootId: controller.bootId,
        controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: (await currentControllerProcess()).hostHash })
        .where(eq(nativeRunFinalizations.runId, ownerId));
      await db.insert(environments).values({ id: environmentId, name: `Local box ${environmentId}`, driver: "sandbox" });
      await db.insert(environmentLeases).values({ id: ownerLeaseId, companyId, issueId, environmentId, heartbeatRunId: ownerId, status: "active",
        provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd: box.remoteCwd } });
      // B's real turn: open (thread/start), start the turn (the fake lingers), then the box is cut under it.
      const identity = { companyId, issueId, agentId, runId: ownerId, sessionId: normalizedSessionId };
      const bBackend = await createRunnerdBackend({ db, execution: prior, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath,
        runnerExecutionTarget: box.target({ environmentId, leaseId: ownerLeaseId, providerLeaseId, outcome: "created" }),
        controllerPersistence: { bootId: controller.bootId, onOwnerLost: async () => undefined },
        onLog: async (_stream: string, line: string) => { logs.push(line); } } as never);
      await box.phase("B-turn");
      const bSession = await bBackend.openSession({ identity, workingDirectory: box.remoteCwd });
      await bSession.startTurn({ message: { role: "user", text: "First" } });
      for (let i = 0; i < 100 && ((await box.calls("turn/start"))["B-turn"] ?? 0) < 1; i++) await new Promise(done => setTimeout(done, 100));
      process.stdout.write(`CASE3 B-turn thread/start=${JSON.stringify(await box.calls("thread/start"))} turn/start=${JSON.stringify(await box.calls("turn/start"))}\n`);
      const taken = await bSession.snapshot();
      // The real snapshot names the provider's ACCOUNT session in providerSessionId and the thread in sessionId; "thread_id" gives the checkpoint the thread as its provider session.
      const snapshot = providerSession === "thread_id" ? { ...taken, providerSessionId: taken.sessionId } : taken;
      process.stdout.write(`CASE3 snapshot activeTurnId=${String(snapshot.activeTurnId)} providerSessionId=${String(snapshot.providerSessionId)}\n`);
      const preCutRows = await db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, ownerId));
      await box.cut();
      process.stdout.write(`CASE3 cut: live=${box.liveProcesses().length} logsTail=${logs.join("").slice(-300).replace(/\n/g, "|")}\n`);
      const runnerStateDir = join(box.runtime, "sessions", hash(normalizedSessionId), "runner");
      const state = JSON.parse(await readFile(join(runnerStateDir, "runner-state.json"), "utf8"));
      const providerState = JSON.parse(await readFile(join(runnerStateDir, "codex-provider-state.json"), "utf8").catch(() => "null"));
      process.stdout.write(`CASE3 real runner state: lifecycle=${state.lifecycle} outbox=${(state.outbox ?? []).length} types=${(state.outbox ?? []).map((item: { eventType: string }) => item.eventType).join(",")} processedCommands=${Object.values(state.processedCommands ?? {}).map(command => (command as { status: string }).status).join(",")} provider.lifecycle=${providerState?.lifecycle} activeProviderTurnId=${String(providerState?.activeProviderTurnId)} toolBridge.pending=${JSON.stringify(providerState?.toolBridge?.pending)} provider.threadId=${String(providerState?.threadId)} provider.providerSessionId=${String(providerState?.providerSessionId)} snapshot.providerSessionId=${String(snapshot.providerSessionId)} snapshot.sessionId=${String(snapshot.sessionId)} providerIdentity=${JSON.stringify(snapshot.providerIdentity)?.slice(0, 200)}\n`);

      await new Promise(done => setTimeout(done, 2_000));
      if (journalAs === "pre-cut") {
        await db.delete(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, ownerId));
        if (preCutRows.length > 0) await db.insert(nativeRunnerCheckpoints).values(preCutRows);
      }
      process.stdout.write(`CASE3 journal=${journalAs} rows=${preCutRows.length}\n`);
      // The product's rows over B: failed with no result, its box stopped (stop receipt, lease expired), the persisted recovery; and H, the continuation on a new lease of the box.
      const hash2 = (value: string) => createHash("sha256").update(value).digest("hex");
      void hash2;
      const { configDigest } = nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc"));
      const nativeControllerRecovery = createNativeControllerRecovery(snapshot, { configDigest, processConfigDigest: null }, { runId: ownerId, runnerInstanceId, normalizedSessionId });
      const keptId = randomUUID(), keptLeaseId = randomUUID(), leaseOwner = randomUUID(), now = Date.now(), at = (minutesAgo: number) => new Date(now - minutesAgo * 60_000);
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_provider_terminal_failed", createdAt: at(180), startedAt: at(180), finishedAt: at(120),
        nativeSessionId: normalizedSessionId, runnerInstanceId, responsibleUserId: "person-a", contextSnapshot: { issueId },
        runnerProfileJson: { nativeExecutionInput: prior, sessionCheckpoint: snapshot, nativeControllerRecovery } }).where(eq(heartbeatRuns.id, ownerId));
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "session.failed", seq: 10,
        payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } });
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt: 1, resultId: null, failureCode: "native_provider_terminal_failed",
        failureDetail: { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false }, recoveryState: "blocked",
        leaseOwner: null, leaseExpiresAt: at(120) }).where(eq(nativeRunFinalizations.runId, ownerId));
      const ownerLease = { companyId, id: ownerLeaseId, issueId, heartbeatRunId: ownerId, provider: "boat", providerLeaseId };
      const receipt = { ...remoteTerminationReceipt(ownerLease, { providerLeaseId, state: "stopped" })!, confirmedAt: at(100).toISOString() };
      // A lease the product expired carries releasedAt (the release path stamps it): here the instant H's lease was acquired.
      await db.update(environmentLeases).set({ status: "expired", createdAt: at(180), updatedAt: at(1), releasedAt: at(1), metadata: { remoteCwd: box.remoteCwd, remoteExecutionTermination: receipt } })
        .where(eq(environmentLeases.id, ownerLeaseId));
      const execution = { ...prior, binding: { ...prior.binding, runId: keptId, executionWorkspaceId: keptId }, task: { ...prior.task, prompt: "Second" } };
      await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native", nativeSessionId: normalizedSessionId,
        runnerInstanceId, driverKind: "pi_rpc", createdAt: at(1), responsibleUserId: null, contextSnapshot: { issueId, retryOfRunId: ownerId, keptSessionContinuation: true },
        completionContractId: contract.id, completionContractSha256: contract.canonicalSha256,
        runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: snapshot, nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } });
      await db.update(issues).set({ executionRunId: keptId }).where(eq(issues.id, issueId));
      await db.insert(environmentLeases).values({ id: keptLeaseId, companyId, issueId, environmentId, heartbeatRunId: keptId, status: "active", provider: "boat", providerLeaseId,
        leasePolicy: "reuse_by_environment", createdAt: at(1), metadata: { remoteCwd: box.remoteCwd } });
      await db.insert(nativeRunFinalizations).values({ runId: keptId, companyId, issueId, phase: "observed", leaseOwner, leaseExpiresAt: new Date(now + 600_000),
        controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: (await currentControllerProcess()).hostHash });

      // H's executor: the real inspection, then the settle under it (the box is restored: a new lease of the same box).
      box.restore();
      await box.phase("settle");
      const hTarget = box.target({ environmentId, leaseId: keptLeaseId, providerLeaseId, outcome: "resumed" });
      if (finish === "executor") {
        // H's real path: ONE executePaperclipNativeSession(H) on the restored box does the inspection, the settle, the restore of B's suspended checkpoint, the rotation to H, and H's own turn.
        const events: string[] = [];
        // With --linger-first-process-only the fake lingers in B's process (the cut needs it) and ONLY there: the settle's process and H's complete their turns, so the executor call runs to
        // its end. What is measured: the settle, the restore, the rotation, H's resume and H's turn, per provider process, and H's turn FINISHING.
        let ended: { error?: Error; result?: unknown } | undefined;
        const running = executePaperclipNativeSession({ db, execution, runnerInstanceId, useRunnerd: true, runnerIngressAuthorized: true, leaseOwner,
          runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath, runnerExecutionTarget: hTarget,
          runnerEnvironment: { PATH: "/usr/local/bin:/usr/bin:/bin" },
          onEvent: async (event: { eventType?: string }) => { events.push(String(event.eventType)); },
          onLog: async (_stream: string, line: string) => { logs.push(line); } } as never).then(result => { ended = { result }; }, (error: Error) => { ended = { error }; });
        transportOptions.built.length = 0;
        void running;
        const sampleCounts = async () => ({ start: await box.callsByProcess("thread/start"), resume: await box.callsByProcess("thread/resume"), turn: await box.callsByProcess("turn/start") });
        let perProcess = await sampleCounts();
        for (let i = 0; i < 1_800 && !ended; i++) {
          await new Promise(done => setTimeout(done, 100));
          perProcess = await sampleCounts();
        }
        perProcess = await sampleCounts();
        const hAccounting = events.filter(type => ["session.reconciled", "run.result.proposed", "turn.failed", "run.terminal"].includes(type));
        process.stdout.write(`CASE4 ended=${ended ? (ended.error ? `ERROR ${ended.error.message.slice(0, 300)}` : `returned ${JSON.stringify(ended.result).slice(0, 200)}`) : "STILL RUNNING after 180 s"} perProcess=${JSON.stringify(perProcess)} H events=${events.filter(type => type !== "run.performance.span").join(",").slice(0, 600)}\n`);
        const owned = await db.select({ runId: nativeRunResults.runId }).from(nativeRunResults).where(eq(nativeRunResults.issueId, issueId));
        process.stdout.write(`CASE4 native run results by run: ${owned.map(row => (row.runId === keptId ? "H" : row.runId === ownerId ? "B" : "other")).join(",") || "none"}\n`);
        expect(ended, "H's executor call ended (its turn finished on the box)").toBeDefined();
        // COMPLETION and receipts, not only starts: H's own turn completed, the executor returned success, H holds a native result row and B (already finalized as a failure) holds none:
        // the owner's fallback closure was never filed as a result.
        expect(events, "H's own turn completed").toContain("turn.completed");
        expect((ended!.result as { exitCode?: number } | undefined)?.exitCode, "H's executor call succeeded").toBe(0);
        expect(owned.map(row => row.runId), "only H has a native result; B's fallback was never filed").toEqual([keptId]);
        expect(ended?.error?.message, "H's executor call did not fail").toBeUndefined();
        expect(perProcess.start).toEqual([1, 0, 0]);
        expect(perProcess.resume).toEqual([0, 1, 1]);
        expect(perProcess.turn).toEqual([1, 0, 1]);
        expect(hAccounting, "none of the owner's closure is H's").toEqual([]);
        // The guard's wiring at the executor's call site: the settle's own transport carries no predecessor (it IS the owner's relaunch), the answering backend's transport after the
        // settle receives the owner and its vanished provider turn, and the legitimate path is not refused (H's resume and turn start above).
        const settleTransport = transportOptions.built.find(options => options.recoveryPurpose === "settle_only");
        const answeringTransport = transportOptions.built.find(options => options.recoveryPurpose !== "settle_only" && options.lostBoxPredecessor !== undefined);
        process.stdout.write(`CASE4 transports built=${transportOptions.built.length} settle_only=${String(!!settleTransport)} settle.lostBoxPredecessor=${JSON.stringify(settleTransport?.lostBoxPredecessor)} answering.lostBoxPredecessor=${JSON.stringify(answeringTransport?.lostBoxPredecessor)}\n`);
        expect(settleTransport, "the settle runs on a settle_only transport").toBeDefined();
        expect(settleTransport!.lostBoxPredecessor, "the settle's own transport carries no predecessor").toBeUndefined();
        expect(answeringTransport, "H's answering transport receives the predecessor").toBeDefined();
        expect(answeringTransport!.lostBoxPredecessor).toEqual({ runId: ownerId, providerTurnId: snapshot.activeTurnId });
        expect(snapshot.activeTurnId, "B's vanished provider turn is named").toBeTruthy();
        return;
      }
      // As the executor does before the inspection: B's controller checkpoint, from the database rows, is restored into the scoped root.
      const scopedRoot = nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc")).root;
      process.stdout.write(`CASE3 restored B checkpoint=${String(!!await restoreNativeRunnerCheckpoint(db, prior.binding, scopedRoot, normalizedSessionId))}\n`);
      const control = JSON.parse(await readFile(join(nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc")).root, "control-plane", "control-plane-state.json"), "utf8"));
      process.stdout.write(`CASE3 control-plane dir=${(await readdir(join(nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc")).root, "control-plane"))).join(",")} keys=${Object.keys(control).join(",")}\n`);
      process.stdout.write(`CASE3 real journal: commands=${(control.commands ?? []).map((command: { type: string; status: string }) => `${command.type}:${command.status}`).join(",")} committedEvents=${(control.committedEvents ?? []).map((event: { eventType: string }) => event.eventType).join(",")} ackedSourceSeq=${control.ackedSourceSeq}\n`);
      // "post-cut-maintenance-admitted": B's journal is the real one after B's executor closed its dead transport (a trailing pending turn.stop / runner.suspend). The inspection
      // reads the journal without that maintenance suffix, standing for an inspection that admits it; the settle itself (transport, accounting) still runs on the real rows.
      process.stdout.write(`CASE3 journal tail=${JSON.stringify((control.commands ?? []).slice(-3).map((command: Record<string, unknown>) => ({ type: command.type, status: command.status, controllerSeq: command.controllerSeq, id: String(command.commandId).slice(0, 18), keys: Object.keys(command).join(","), payload: command.type === "turn.start" ? undefined : command.payload })))} deliveryCounts=${JSON.stringify(control.commandDeliveryCounts)}\n`);
      const MAINTENANCE = new Set(["turn.stop", "runner.suspend", "runner.drain", "session.snapshot"]);
      const inspected = journalAs === "post-cut-maintenance-admitted"
        ? { ...control, commands: (() => { const commands = [...control.commands]; while (commands.length > 0 && MAINTENANCE.has(commands[commands.length - 1].type) && commands[commands.length - 1].status === "pending") commands.pop(); return commands; })() }
        : control;
      const recovery = await inspectRemoteWarmSessionRecovery({ db, execution, target: hTarget, identity: { runId: state.runId, normalizedSessionId: state.normalizedSessionId, runnerInstanceId: state.runnerInstanceId,
        environmentLeaseId: state.environmentLeaseId, turnId: state.turnId, itemId: state.itemId } as never, readControlState: () => inspected,
        matchesExecution: saved => saved.binding.runId === ownerId && saved.session.normalizedSessionId === normalizedSessionId,
        loadCheckpoint: () => snapshot, canReuseProcess: () => false, lostBoxKeptRunId: keptId });
      process.stdout.write(`CASE3 inspection=${recovery ? `recovery lostBoxOwner=${String(recovery.lostBoxOwner)}` : "null"}\n`);
      expect(recovery).not.toBeNull();
      // The settle: H's backend under the recovery relaunches B's Runner (settle only), suspends it and saves; no turn is started and the provider session is not resumed by H.
      const accounting: string[] = [];
      logs.push("\n=== SETTLE ===\n");
      let kept: { directory: string } | undefined;
      await persistLostBoxPreimagesFirst({ db, execution, useRunnerd: true, runnerExecutionTarget: hTarget } as never);
      const hBackend = await createRunnerdBackend({ db, execution, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath, runnerExecutionTarget: hTarget,
        controllerPersistence: { bootId: controller.bootId, onOwnerLost: async () => undefined },
        // As the executor builds the settle backend (the custody log of the owner's events, written before each ACK):
        lostBoxSettle: { ownerRunId: ownerId, eventsFile: resolve(scopedRunnerdStateRoot(execution), LOST_BOX_CUSTODY_ENTRY, `events-${ownerId}.jsonl`) },
        onAccountingEvent: async (event: { eventType?: string }) => { accounting.push(String(event.eventType)); },
        onLog: async (_stream: string, line: string) => { logs.push(line); },
        remoteWarmRecovery: { ...recovery!, launchOwner: { bootId: controller.bootId, leaseOwner, generation: 0 },
          revalidate: () => recovery!.revalidate(leaseOwner), onExitedIdlePredecessor: () => undefined,
          onLostBoxCustody: (capture: { directory: string }) => { kept = capture; } } } as never);
      process.stdout.write(`CASE3 settle backend built; custody kept=${String(!!kept)} sent=${box.sent.map(entry => entry.label).slice(-12).join(",")}\n`);
      const recovered = await hBackend.recoverSession!(snapshot, { signal: new AbortController().signal });
      process.stdout.write(`CASE3 recoverSession recovered=${String(recovered.recovered)} reason=${String((recovered as { reason?: unknown }).reason ?? "")} cause=${String((recovered as { cause?: unknown }).cause ?? "").slice(0, 200)}\n`);
      process.stdout.write(`CASE3 H accounting during the settle: [${accounting.join(",")}]\n`);
      expect(accounting.filter(type => ["session.reconciled", "run.result.proposed", "turn.failed", "run.terminal"].includes(type)), "none of the owner's closure is charged to H's accounting").toEqual([]);
      expect(recovered.recovered, "the settle's recovery recovered the cut session").toBe(true);
      if (!recovered.recovered || !recovered.session) throw new Error("unreachable: asserted above");
      await recovered.session.close({ reason: "settle the stopped box's owner" });
      const after = JSON.parse(await readFile(join(runnerStateDir, "runner-state.json"), "utf8"));
      // The custody log of the owner's events: kept, never delivered. It holds the owner's closure (the settle's reconcile of the vanished turn) and none of it is H's.
      const eventsFile = resolve(scopedRunnerdStateRoot(execution), LOST_BOX_CUSTODY_ENTRY, `events-${ownerId}.jsonl`);
      const kept2 = existsSync(eventsFile) ? (await readFile(eventsFile, "utf8")).split("\n").filter(Boolean) : [];
      const keptRows = kept2.map(line => JSON.parse(line) as { sourceEventId: string; frameDigest: string; envelope: { kind: string; runId: string; payload: { eventType?: string; payload?: Record<string, unknown> } } });
      const keptTypes = keptRows.map(row => String(row.envelope.payload.eventType));
      process.stdout.write(`CASE3 owner custody log: ${keptTypes.join(",")}\n`);
      if (journalAs !== "post-cut") {
        expect(kept2.length, "the owner's events were kept in the custody log").toBeGreaterThan(0);
        expect(keptRows.every(row => row.envelope.kind === "event" && row.envelope.runId === ownerId && /^[0-9a-f]{64}$/.test(row.frameDigest)), "each is a whole owner frame with its digest").toBe(true);
        for (const type of ["session.reconciled", "run.result.proposed", "turn.failed", "run.terminal"]) expect(keptTypes, `the owner's ${type} is kept`).toContain(type);
        // The Runner's own fallback closure: a claim of nothing (not satisfied, needs review), never a business result.
        const proposed = keptRows.find(row => row.envelope.payload.eventType === "run.result.proposed")!.envelope.payload.payload as { runnerFallback?: boolean; reportedWorkDisposition?: string };
        expect(proposed).toMatchObject({ runnerFallback: true, reportedWorkDisposition: "needs_review" });
      }
      const calls = { start: await box.calls("thread/start"), resume: await box.calls("thread/resume"), turn: await box.calls("turn/start") };
      if (journalAs !== "post-cut") {
        const copyAt = box.sent.findIndex(entry => entry.label === "paperclip-lost-box-custody" && (entry.args[1] ?? "").includes("cp -p"));
        const reapAt = box.sent.findIndex(entry => entry.label === "paperclip-runner-predecessor-reap");
        expect(copyAt, "the Pi session was copied").toBeGreaterThanOrEqual(0);
        expect(reapAt, "the reap ran after the custody copy").toBeGreaterThan(copyAt);
        expect(kept, "the original of the stopped box was kept").toBeDefined();
        expect(verifyLostBoxCustody(kept!.directory)).toMatchObject({ ok: true });
        expect(calls.turn.settle ?? 0, "the settle starts no turn").toBe(0);
        expect(calls.start.settle ?? 0, "the settle opens no new thread").toBe(0);
        expect(after.lifecycle).toBe("suspended");
        expect(after.outbox).toEqual([]);
        expect(accounting.filter(type => ["session.reconciled", "run.result.proposed", "turn.failed", "run.terminal"].includes(type)), "none of the owner's closure is charged to H's accounting").toEqual([]);
        expect(calls.start["B-turn"]).toBe(1);
        expect(calls.turn["B-turn"]).toBe(1);
      }
      process.stdout.write(`CASE3 after settle: lifecycle=${after.lifecycle} outbox=${(after.outbox ?? []).length} thread/start=${JSON.stringify(await box.calls("thread/start"))} thread/resume=${JSON.stringify(await box.calls("thread/resume"))} turn/start=${JSON.stringify(await box.calls("turn/start"))}\n`);
    } catch (error) {
      try {
        const st = JSON.parse(await readFile(join(box.runtime, "sessions", hash(normalizedSessionId), "runner", "runner-state.json"), "utf8"));
        process.stdout.write(`CASE3_STATE lifecycle=${st.lifecycle} runId=${st.runId === ownerId ? "owner" : st.runId} warmTransition=${JSON.stringify(st.warmTransition)} pendingTerminalDelivery=${JSON.stringify(st.pendingTerminalDelivery)} pendingProviderCleanup=${JSON.stringify(st.pendingProviderCleanup)} outbox=${JSON.stringify((st.outbox ?? []).map((item: { eventType: string }) => item.eventType))} processedCommands=${JSON.stringify(Object.fromEntries(Object.entries(st.processedCommands ?? {}).map(([id, c]) => [id.slice(0, 40), (c as { status?: string }).status])))}\n`);
      } catch (readError) { process.stdout.write(`CASE3_STATE unreadable: ${(readError as Error).message}\n`); }
      try { process.stdout.write(`CASE3_CALLLOG ${(await box.callLog()).join(" | ")}\n`); } catch { /* box closed */ }
      process.stdout.write(`CASE3_FAILED ${(error as Error).message}\nlogs=${logs.join("").split("=== SETTLE ===").pop()!.slice(-2500)}\nstack=${((error as Error).stack ?? "").split("\n").slice(0, 6).join(" | ")}\nsent=${box.sent.map(entry => entry.label).join(",")}\n`);
      throw error;
    } finally { await box.close(); }
  };
  // The fake runs with --account-session-is-thread: its provider session id is its thread id, as a real Pi box's two ids are (providerSessionId === threadId).
  // The H-resume phase is NOT here: H's own resume runs through the executor's warm-resume path (its own run identity and attach), which this case does not drive; a bare
  // recoverSession of the settled snapshot is not that path (tried: run.attach refused it for unexpected active work, which says nothing about H).
  real("settles a really cut Pi turn: custody before the reap, a suspend-only relaunch (no turn start), the box left suspended with an empty outbox", case3("pre-cut"), 240_000);
  real("settles a really cut Pi turn whose journal B's own executor extended after the cut (a trailing pending maintenance command admitted): nothing of the owner reaches H's accounting", case3("post-cut-maintenance-admitted"), 240_000);
  real("admits a really cut Pi turn whose controller journal B's own executor extended after the cut", case3("post-cut"), 240_000);
  // CASE 4: H's real path, one executePaperclipNativeSession(H), per provider process [B-turn, settle, H].
  real("H settles B and runs its own turn in one executor call: threads started and resumed once each, no turn of B's repeated", case3("post-cut", "as_snapshotted", "executor"), 300_000);
});

import { execFileSync, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { copyFile, cp, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns,
  issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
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

const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
async function put(path: string, value: unknown) {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  await writeFile(path, typeof value === "string" ? value : JSON.stringify(value), { mode: 0o600 });
}

/** What stands unanswered behind the finished turn, in order. A probe is the barrier that a relaunch queues for itself. */
const BEHIND_THE_TURN: Record<string, string[]> = {
  "owed nothing": [], "owed close": ["close"], "owed close, then a probe": ["close", "probe"], "owed probe, then a close": ["probe", "close"],
  "owed probe alone": ["probe"], "owed close behind an answered probe": ["probe answered", "close"], "owed close, stopped by a person": ["close", "probe"],
  "refused: two closes": ["close", "close"], "refused: a probe between two closes": ["close", "probe", "close"],
  "refused: a close passed over": ["close", "probe answered"], "refused: an open turn": ["turn", "close", "probe"],
  "refused: a waiting Stop before the probe": ["close", "stop", "probe"], "refused: a waiting Stop behind the probe": ["close", "probe", "stop"],
  "refused: another conversation": ["close", "probe"],
};

// The boundary under test is admission of the suspend-only relaunch, before the provider connects.
// The sandbox uses real files and processes in the disposable workspace, including runnerd reap-lineage.
const suite = process.platform === "linux" && existsSync(defaultCapabilityRunnerdBinary()) ? describeEmbeddedPostgres : describe.skip;
suite("published idle turn after a failed transfer", () => {
  const environment = nativeRestartFixture();

  it.each(["ready long foreign", "ready long matching", "ready short", "ready rewrite", "ready append",
    "ready private newer", "ready published newer",
    "rotation private", "rotation published", "rotation private repeat", "rotation published repeat",
    "rotation older", "rotation older repeat", "rotation foreign current", "rotation foreign previous",
    "rotation replaced current", "rotation replaced previous", "rotation replaced previous repeat", "rotation replaced previous torn",
    "rotation published older replaced",
    "exact repeat", "shorter repeat", "shorter transfer only", "shorter private repeat", "older private repeat",
    "exact", "stamp", "provider", "cursor", "newer work", "archive", "changed journal",
    "changed transcript", "truncated transcript", "foreign header", "one turn behind", "local setup error",
    "generation changed after admission", "reconnected", "reconnected with other work", "reconnect count regressed",
    ...Object.keys(BEHIND_THE_TURN)])(
    "admits only the matching predecessor: %s", async fault => {
      const { companyId, agentId, runtimeRoot } = environment.current;
      const { db, issueId, runId: priorId, native } = await environment.seedRun(randomUUID());
      const { normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId } = native;
      const identity = { runId: priorId, normalizedSessionId, runnerInstanceId, environmentLeaseId, turnId, itemId };
      const runId = randomUUID(), environmentId = randomUUID(), providerLeaseId = randomUUID();
      const priorLeaseId = randomUUID(), leaseId = randomUUID(), leaseOwner = randomUUID(), thread = randomUUID();
      const remoteCwd = join(runtimeRoot, priorId), runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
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
      const behind = BEHIND_THE_TURN[fault] ?? [];
      behind.forEach((step, index) => step === "turn" || step === "stop" ? plane.queueCommand(`turn.${step === "turn" ? "start" : "stop"}`, {})
        : plane.queueCommand("runner.drain", {}, `command_${step === "close" ? "close_drain" : "resume_probe"}_${index}`));
      const control = { ...plane.store.state, ackedSourceSeq: fault === "cursor" ? 2 : 1,
        commands: plane.store.state.commands.map((command, index) => index > 0 && !behind[index - 1]!.endsWith("answered")
          ? command : { ...command, status: "completed" }),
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
      const idle = { ...identity, schema: "paperclip.runner.durable.state.v1", lifecycle: "ready",
        reconnectCount: 1, diagnostics: ["earlier"], nextSourceSeq: 2, ackedSourceSeq: 1, outbox: [],
        processedCommands: {}, pendingTerminalDelivery: null, pendingProviderCleanup: null };
      await put(join(stateDir, "runner-state.json"), idle);
      const providerState = { schema: "paperclip.runner.codex-provider-state.v1", config: { provider: "pi_rpc", driver: "pi_rpc" },
        threadId: thread, lifecycle: "session_open", pendingEvents: [], queuedEvents: [], activeProviderTurnId: null,
        completedProviderTurnId: randomUUID(), toolBridge: { pending: {}, turnClosed: true } };
      await put(join(stateDir, "codex-provider-state.json"), providerState);
      const transcript = join("pi-sessions", hash(normalizedSessionId), "session.jsonl");
      const header = JSON.stringify({ type: "session", version: 3,
        ...(fault.startsWith("ready long") ? { note: "x".repeat(70_000) + `\"id\":\"${thread}\"`, nested: [{ id: thread }] } : {}),
        id: fault === "foreign header" || fault === "ready long foreign" ? randomUUID() : thread });
      const previousHistory = `${header}\n${JSON.stringify({ type: "message", message: { role: "assistant", content: "Previous" } })}\n`;
      const history = `${previousHistory}${JSON.stringify({ type: "message", message: { role: "assistant", content: "First" } })}\n`;
      const liveHistory = fault === "changed transcript" ? history.replace("First", "Other")
        : fault === "truncated transcript" ? `${header}\n` : history;
      await put(join(stateDir, transcript), history);
      const backupRoot = join(root, "failover-backups", "current"), captureRoot = join(root, "failover-backups", "warm", "current");
      await cp(stateDir, join(captureRoot, "runner"), { recursive: true });
      const rotation = fault.startsWith("rotation ");
      const publishedBehind = fault.startsWith("rotation private") || fault === "one turn behind" || fault === "shorter transfer only" || fault === "shorter private repeat"
        || fault === "ready append" || fault === "ready private newer";
      if (publishedBehind) {
        // A valid archive and receipt for this provider session, but for its previous turn.
        await put(join(captureRoot, "runner", transcript), previousHistory);
        await put(join(captureRoot, "runner", "codex-provider-state.json"), { ...providerState, completedProviderTurnId: randomUUID() });
      }
      const manifest = await stageWarmCustodyBackup({ captureRoot, backupRoot, execution: prior, runnerInstanceId,
        providerSessionIdentity: providerSessionIdentityFromDurableProviderState({ execution: prior, providerState }),
        sourceProviderLeaseId: providerLeaseId, completedAt: new Date(+finishedAt + 100).toISOString() });
      const stamp = createNativeHarnessBackupStamp({ manifestPath: join(backupRoot, "manifest.json"),
        sessionScopeId: canonicalNativeJson({ schema: "paperclip.native-session-scope.v2", companyId, agentId,
          workspace: nativeSessionWorkspaceScope(prior), provider: { driverKind: "pi_rpc", identity: { kind: "pi_rpc" } }, normalizedSessionId }),
        authorizedProviderLeaseId: providerLeaseId, normalizedSessionId, runnerInstanceId, completedAt: manifest.completedAt });
      // Either root can be one turn ahead of the other.
      if (fault === "ready private newer" || fault === "shorter private repeat") await put(join(captureRoot, "runner", transcript), history);
      if (fault === "ready published newer" || fault === "older private repeat") await put(join(captureRoot, "runner", transcript), previousHistory);
      // A cut between the two renames leaves the only complete copy in previous.
      const rotating = fault.startsWith("rotation published") ? backupRoot : captureRoot;
      const previous = join(dirname(rotating), "previous");
      const otherThread = randomUUID(), foreign = history.replace(thread, otherThread);
      // Another conversation's copy counts as replaced only by the receipt that this session started the live one after it.
      const replaced = fault.includes("replaced"), another = replaced || fault.includes("foreign");
      const elsewhere = { ...manifest, providerSessionIdentity: { ...manifest.providerSessionIdentity as object, providerSessionId: otherThread } };
      if (replaced) await db.insert(heartbeatRunEvents).values({ companyId, runId: priorId, agentId, seq: 1, stream: "system",
        eventType: "session.started", sourceInstanceId: runnerInstanceId, sourceEventId: `${runnerInstanceId}:${priorId}:1`, sourceSeq: 1,
        payload: { prpEvent: { payload: { driverSessionId: thread } } }, createdAt: new Date(+finishedAt + 200) });
      if (rotation) {
        if (fault.startsWith("rotation older")) {
          await cp(rotating, previous, { recursive: true });
          await put(join(previous, "runner", transcript), previousHistory);
        } else if (fault === "rotation published older replaced") {
          // After the live conversation's first save, the replaced one is in previous.
          await cp(rotating, previous, { recursive: true });
          await put(join(previous, "runner", transcript), foreign);
          await put(join(previous, "manifest.json"), elsewhere);
        } else {
          if (rotating === backupRoot) await put(join(captureRoot, "runner", transcript), previousHistory);
          await put(join(rotating, "runner", transcript), another ? foreign : history);
          if (another) await put(join(rotating, "manifest.json"), elsewhere);
          if (!fault.endsWith("current")) await rename(rotating, previous);
        }
      }
      if (fault.startsWith("reconnect")) {
        await put(join(stateDir, "runner-state.json"), { ...idle, reconnectCount: fault === "reconnect count regressed" ? 0 : 2,
          diagnostics: [...idle.diagnostics, "connection closed"],
          ...(fault === "reconnected with other work" ? { processedCommands: { next: { status: "completed" } } } : {}) });
      }
      if (fault === "stamp") stamp.manifestSha256 = `sha256:${hash("other generation")}`;
      await db.insert(environments).values({ id: environmentId, name: `Warm ${environmentId}`, driver: "sandbox" });
      await db.insert(environmentLeases).values([
        { id: priorLeaseId, companyId, issueId, environmentId, heartbeatRunId: priorId, status: "expired", releasedAt: new Date(),
          cleanupStatus: "success", provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd, nativeHarnessBackup: stamp } },
        { id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId, status: "active",
          provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } },
      ]);
      if (fault === "newer work") await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1,
        stream: "system", eventType: "turn.submitted" });

      // A retained pack with a real executable and digests. No model call is made in backend preparation.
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

      let verifiedExit = false, transfers = 0, admissions = 0, launches = 0, changedGeneration = false;
      let transferError: string | undefined;
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd, environmentId, leaseId,
        providerKey: "boat", sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId },
        effectiveCapabilities: { reusableLeases: true, nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false,
          independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false,
          runnerWebSocketIngress: true },
        async getRunnerIngressEndpoint({ path }) {
          if (!fault.startsWith("owed ")) await db.update(nativeRunFinalizations).set({ controllerGeneration: 1 }).where(eq(nativeRunFinalizations.runId, runId));
          changedGeneration = true;
          return { kind: "authenticated_websocket", websocketUrl: `wss://example.invalid${path}`, generation: randomUUID(),
            secretHeaders: [], refresh: async () => { throw new Error("unexpected connection"); }, close: async () => {} };
        },
        runner: {
          async execute({ command, args = [], timeoutMs }) {
            if (args[2] === "paperclip-runner-launch") {
              launches++;
              throw new Error("unexpected dispatch");
            }
            if (command !== "sh" && !command.startsWith(`${runtime}/`)) throw new Error("unexpected executable");
            const startedAt = new Date().toISOString();
            const result = spawnSync(command, args, { cwd: remoteCwd, timeout: timeoutMs, encoding: "utf8" });
            if (result.error) throw result.error;
            if (args[1]?.includes("reap-lineage")) verifiedExit = JSON.parse(result.stdout).verified;
            return { pid: result.pid, startedAt, exitCode: result.status, signal: result.signal,
              timedOut: false, stdout: result.stdout, stderr: result.stderr };
          },
          async syncOut(operations) {
            transfers++;
            const file = operations[0].files[0];
            if (!resolve(file.sourcePath).startsWith(`${runtime}/`) ||
                !resolve(file.targetPath).startsWith(`${root}/failover-backups/warm/.pending-`)) throw new Error("outside fixture");
            if (rotation) {
              if (transfers === 1 && fault.endsWith("repeat")) throw new Error("Boat signed download failed");
              if (!fault.includes("older") && !another) await put(join(stateDir, transcript), previousHistory);
              await cp(stateDir, file.targetPath, { recursive: true });
              // The box still has every byte of the live conversation's own save, and nothing of the replaced one.
              if (transfers === 1 && fault.endsWith("torn")) await put(join(file.targetPath, transcript), previousHistory);
              return { operations: [] };
            }
            if (fault.endsWith("repeat") || fault === "shorter transfer only") {
              if (transfers === 1) {
                if (fault === "shorter repeat" || fault === "shorter private repeat") await put(join(stateDir, transcript), previousHistory);
                throw new Error("Boat signed download failed");
              }
              await cp(stateDir, file.targetPath, { recursive: true });
              if (fault === "shorter transfer only") await put(join(file.targetPath, transcript), previousHistory);
              return { operations: [] };
            }
            if (fault.startsWith("ready ")) {
              await cp(stateDir, file.targetPath, { recursive: true });
              if (fault === "ready short") await put(join(file.targetPath, transcript), `${header}\n`);
              if (fault.endsWith(" newer")) await put(join(file.targetPath, transcript), previousHistory);
              if (fault === "ready rewrite") await put(join(file.targetPath, transcript), history.replace("First", "Other"));
              return { operations: [] };
            }
            if (fault === "archive") await put(join(backupRoot, "runner", "extra"), "unverified");
            if (fault === "changed journal") await put(join(stateDir, "codex-provider-state.json"), { ...providerState, completedProviderTurnId: randomUUID() });
            if (liveHistory !== history) await put(join(stateDir, transcript), liveHistory);
            // A target occupied by a file makes both local setup and the Boat archive command fail.
            await put(file.targetPath, "occupied");
            if (fault === "local setup error") {
              await mkdir(join(file.targetPath, "stage")).catch((error: NodeJS.ErrnoException) => {
                transferError = error.code;
                throw error;
              });
            }
            const result = spawnSync("tar", ["-cf", join(file.targetPath, "transfer.tar"), "-C", file.sourcePath, "."]);
            if (result.error) throw result.error;
            if (result.status !== 0) {
              transferError = `Boat sync command failed (exit ${result.status}, timedOut false)`;
              throw new Error(transferError);
            }
            return { operations: [] };
          },
        },
      };
      const inspection = inspectRemoteWarmSessionRecovery({ db, execution, target, identity,
        readControlState: () => fault.endsWith("another conversation") ? { ...control, identity: { ...identity, normalizedSessionId: randomUUID() } } : control,
        matchesExecution: saved => saved.binding.runId === priorId && saved.session.normalizedSessionId === normalizedSessionId,
        loadCheckpoint: () => checkpoint, canReuseProcess: () => true });
      if (fault.startsWith("refused: ")) {
        await expect(inspection).rejects.toThrow("warm_recovery_refused=journal_unsettled");
        return;
      }
      const recovery = await inspection;
      expect(recovery).not.toBeNull();
      const prepare = createRunnerdBackend({ db, execution, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: binary, runnerRemoteProviderPackPath: pack, runnerExecutionTarget: target,
        remoteWarmRecovery: { ...recovery!, checkpoint: fault === "provider" ? { ...checkpoint, providerSessionId: randomUUID() } : checkpoint,
          launchOwner: { bootId: controller.bootId, leaseOwner, generation: 0 },
          revalidate: () => recovery!.revalidate(leaseOwner), onExitedIdlePredecessor: () => { admissions++; } } });
      if (rotation) {
        const keep = fault.startsWith("rotation older") || replaced;
        if (keep) await expect(prepare).resolves.toHaveProperty("recoverSession");
        else await expect(prepare).rejects.toThrow("runner_remote_process_identity_unavailable");
        expect(transfers).toBe(fault.endsWith("repeat") || fault.endsWith("torn") ? 2 : 1);
        expect(admissions).toBe(keep ? 1 : 0);
        const retained = replaced ? captureRoot : keep || fault === "rotation foreign current" ? rotating : previous;
        expect(await readFile(join(retained, "runner", transcript), "utf8")).toBe(fault.includes("foreign") ? foreign : history);
        return;
      }
      if (fault.endsWith("repeat") || fault === "shorter transfer only") {
        const keep = fault === "exact repeat" || fault === "older private repeat";
        if (keep) await expect(prepare).resolves.toHaveProperty("recoverSession");
        else await expect(prepare).rejects.toThrow("runner_remote_process_identity_unavailable");
        expect(transfers).toBe(2);
        expect(admissions).toBe(keep ? 1 : 0);
        expect(await readFile(join(backupRoot, "runner", transcript), "utf8")).toBe(publishedBehind ? previousHistory : history);
        expect(await readFile(join(captureRoot, "runner", transcript), "utf8")).toBe(fault === "shorter transfer only" ? previousHistory : history);
        return;
      }
      if (fault.startsWith("ready ")) {
        const keep = fault === "ready append" || fault === "ready long matching";
        if (keep) await expect(prepare).resolves.toHaveProperty("recoverSession");
        else await expect(prepare).rejects.toThrow("runner_remote_process_identity_unavailable");
        // A transfer that hides live history gets one more read, not a
        // publication. A foreign thread fails without a second transfer.
        const tornView = !keep && fault !== "ready long foreign";
        expect({ admissions, transfers }).toEqual({ admissions: keep ? 1 : 0, transfers: tornView ? 2 : 1 });
        expect(await readFile(join(captureRoot, "runner", transcript), "utf8")).toBe(fault === "ready published newer" ? previousHistory : history);
        expect(await readFile(join(backupRoot, "runner", transcript), "utf8")).toBe(publishedBehind ? previousHistory : history);
        return;
      }
      if (fault === "generation changed after admission") {
        const backend = await prepare;
        const result = await backend.recoverSession!(checkpoint, { signal: new AbortController().signal });
        expect(changedGeneration).toBe(true);
        expect(result.recovered).toBe(false);
        expect(String(result.cause)).toContain("native_runner_checkpoint_owner_lost");
        expect(launches).toBe(0);
      } else if (fault.startsWith("owed ")) {
        // The relaunch queues its own probe behind what is owed, and the journal is read once more right at the launch.
        expect(recovery!.reuseProcess).toBe(behind.length === 0);
        const backend = await prepare, stopped = fault.endsWith("stopped by a person");
        if (stopped) await db.update(heartbeatRuns).set({ resultJson: { nativeCancellation: { requested: true } } }).where(eq(heartbeatRuns.id, runId));
        const result = await backend.recoverSession!(checkpoint, { signal: new AbortController().signal });
        expect(launches, String(result.cause)).toBe(stopped ? 0 : 1);
        if (stopped) expect(String(result.cause)).toContain("current_run_not_admitted");
      } else if (fault === "exact" || fault === "reconnected") await expect(prepare).resolves.toHaveProperty("recoverSession");
      else await expect(prepare).rejects.toThrow("runner_remote_process_identity_unavailable");
      expect(verifiedExit).toBe(true);
      expect(transfers).toBe(1);
      expect(transferError).toBe(fault === "local setup error" ? "ENOTDIR" : "Boat sync command failed (exit 2, timedOut false)");
      expect(admissions).toBe(fault === "exact" || fault === "reconnected" || fault === "generation changed after admission" || fault.startsWith("owed ") ? 1 : 0);
      expect(await readFile(join(backupRoot, "runner", transcript), "utf8")).toBe(fault === "one turn behind" ? previousHistory : history);
      expect(await readFile(join(stateDir, transcript), "utf8")).toBe(liveHistory);
    }, 30_000);
});

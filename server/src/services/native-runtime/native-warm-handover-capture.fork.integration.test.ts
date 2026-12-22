import { createHash, randomUUID } from "node:crypto";
import { watch, type FSWatcher } from "node:fs";
import { chmod, mkdir, readFile, readdir, readlink, rename, stat, symlink, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, vi } from "vitest";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "@paperclipai/adapter-utils";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { ingress, installProvider, sandbox } from "../../__tests__/helpers/warm-pi-box.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { canonicalNativeRuntimeContextDigest, defaultCapabilityRunnerdBinary, DurablePrpControlPlane,
  inspectDurablePrpCheckpointHeader } from "../../vendor/paperclip-runner/index.js";
import { logger } from "../../middleware/logger.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { loadNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { buildNativeHarnessBackupManifestStreamed, closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession,
  idleWarmNativeSessionOwners, readNativeSessionIdleWork, resolveNativeHarnessPersistenceProfile,
  scopedRunnerdStateRoot, syncRemoteRunnerDirectoryOut, verifyNativeHarnessBackupStreamed, WARM_IDLE_CLOSE_RETRY_MS } from "./native-session-executor.js";
import { verifyNativeHarnessBackupStampAsync } from "./native-harness-backup-stamp.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { sha256FileStreamed } from "./off-loop-file-work.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const hash = (value: string) => createHash("sha256").update(value).digest("hex");

async function treeBytes(root: string) {
  let bytes = 0;
  for (const file of await readdir(root, { recursive: true, withFileTypes: true })) {
    if (file.isFile()) bytes += (await stat(join(file.parentPath, file.name))).size;
  }
  return bytes;
}

describeEmbeddedPostgres("warm Pi capture during hand-over", () => {
  const environment = nativeRestartFixture();
  realProcessIt.each(["overlap", "changed journal", "changed history", "changed mode", "changed link", "new empty directory",
    "checksum unavailable", "new owner", "after", "mapped overlap", "mapped changed mode", "mapped after",
    "one transfer capacity", "slow cleanup"])(
    "hands over the exact suspended tree: %s", async variant => {
    const mapped = variant.startsWith("mapped "), scenario = variant.replace(/^mapped /, "");
    const providerKey = mapped ? "boat" : "test-container";
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(randomUUID());
    const workspace = join(runtimeRoot, runId), remoteCwd = join(workspace, "box");
    const runtime = join(remoteCwd, ".paperclip-runtime", "paperclip-runner");
    const pack = join(runtime, "provider-pack");
    const remoteState = join(runtime, "sessions", hash(native.normalizedSessionId), "runner");
    const environmentId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const history = join("pi-sessions", hash(native.normalizedSessionId), "session.jsonl");
    await installProvider(pack, workspace, join(remoteState, history), mapped);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Finish only the fixture.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "pi_rpc", model: "example/model",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: "Finish the fixture.", workspace: { id: runId, cwd: workspace, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await writeFile(join(workspace, "result.json"), JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Finished.", completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })),
        remainingWork: [] }, evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.insert(environments).values({ id: environmentId, name: `Box ${runId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: providerKey, providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution,
      nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, runId));
    // A real run.attach must retain the exact listener address negotiated with Runner.
    const tunnel = await ingress(workspace, scenario === "new owner" ? PAPERCLIP_RUNNER_INGRESS_PORT : 0);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(workspace, "state"));
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
    const root = scopedRunnerdStateRoot(execution);
    const backups = join(root, "failover-backups");
    const captures: string[] = [], failures: string[] = [];
    let release!: () => void, staged: string | undefined, watcher: FSWatcher | undefined;
    let capacity = 0, rejectedCopies = 0, advancedDuringCleanup = false;
    const proceed = new Promise<void>(resolve => { release = resolve; });
    const runner = sandbox(tunnel.runnerPort, scenario === "checksum unavailable", mapped, async target => {
      const warm = target.includes("/warm/.pending-");
      captures.push(warm ? "warm" : "suspended");
      if (warm) { staged = target; await proceed; }
    }, async source => {
      if (scenario !== "one transfer capacity") return;
      const incoming = await treeBytes(source);
      // Allow one full copy plus growth of the suspension journal, not two histories.
      if (!capacity) capacity = incoming + 16_384;
      if (incoming + await treeBytes(backups) > capacity) {
        rejectedCopies++;
        throw new Error("ENOSPC: no space for a second checkpoint");
      }
    });
    const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", providerKey,
      environmentId, leaseId, remoteCwd, runner, effectiveCapabilities: { runnerWebSocketIngress: true, reusableLeases: true,
        nativeSyncIn: true, nativeSyncOut: true, persistentProcessSessions: false, independentControlCommands: true,
        incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: false },
      sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
      async getRunnerIngressEndpoint({ path }) {
        const endpoint = { kind: "authenticated_websocket" as const, websocketUrl: `${tunnel.url}${path}`, secretHeaders: [],
          generation: providerLeaseId, refresh: async () => endpoint, close: async () => {} };
        return endpoint;
      } };
    try {
      const run = (turn: typeof execution, runnerInstanceId: string) => executePaperclipNativeSession({ db, execution: turn, useRunnerd: true, runnerInstanceId,
        runnerIngressAuthorized: true, runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteProviderPackPath: pack,
        runnerEnvironment: { PATH: process.env.PATH! }, runnerExecutionTarget: target, turnTimeoutMs: 30_000,
        instructionWorkingCopy: scenario !== "slow cleanup" ? undefined : {
          hasChanges: async () => false, collectStopped: async () => {},
          retirementFailed: async () => {
            // The first suspended save failed before it could consume the transfer. Repair
            // the directory, then let a full retry interval pass inside the real cleanup.
            await chmod(backups, 0o700);
            vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
            watcher = watch(dirname(staged!));
            watcher.once("change", () => {
              watcher!.close();
              advancedDuringCleanup = !idleWarmNativeSessionOwners().some(owner => owner.runId === runId);
              vi.advanceTimersByTime(WARM_IDLE_CLOSE_RETRY_MS + 1);
            });
          },
        },
        onLog: async (stream, line) => {
          if (stream === "stderr" && line.includes("remote checkpoint failed")) failures.push(line.trim());
        } });
      expect(await run(execution, native.runnerInstanceId)).toMatchObject({ exitCode: 0, timedOut: false });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const binding = { companyId, issueId, runId };
      const before = await loadNativeRunnerCheckpoint(db, binding);
      expect(before?.records.size).toBeGreaterThan(0);
      await waitForCondition("idle capture", () => staged !== undefined);
      if (mapped) {
        expect((await stat(dirname(staged!))).mode & 0o777).toBe(0o700);
        expect((await stat(staged!)).mode & 0o777).toBe(0o700);
        expect((await stat(join(staged!, history))).mode & 0o777).toBe(0o600);
      }
      // The owner listens on this database for a committed company/run/boot hint.
      const requestHandover = (ownerRunId: string) => db.transaction(tx => notifyDeliveryWork(tx,
        DELIVERY_QUEUES.nativeWarmOwnerHandover,
        warmOwnerHandoverHint({ companyId, runId: ownerRunId, controllerBootId: currentControllerBootId() })));
      let closingRun = runId;
      if (scenario === "new owner") {
        // A local continuation can take the owner token before the timer fires. The old
        // capture must refuse even if a hand-over is then requested for the new turn.
        const nextId = randomUUID();
        const [next] = await db.insert(heartbeatRuns).values({ id: nextId, companyId, agentId, status: "running", runtimeMode: "native",
          nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
          nativeSessionId: native.normalizedSessionId }).returning();
        await db.update(issues).set({ executionRunId: nextId }).where(eq(issues.id, issueId));
        const prepared = await prepareNativeHeartbeatRun({ db, run: next!, issue: { id: issueId, title: issue!.title,
          description: null, reviewPolicy: null }, environmentLeaseId: native.environmentLeaseId });
        await db.insert(nativeRunFinalizations).values({ runId: nextId, companyId, issueId, phase: "observed" });
        const followUp = { ...execution, binding: { ...execution.binding, runId: nextId, executionWorkspaceId: nextId } };
        await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: followUp,
          nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", execution.provider.kind) } }).where(eq(heartbeatRuns.id, nextId));
        expect(await run(followUp, prepared.runnerInstanceId)).toMatchObject({ exitCode: 0, timedOut: false });
        const armed = vi.spyOn(logger, "info");
        try {
          const handoverArmed = () => armed.mock.calls.some(([fields]) =>
            (fields as { armOrigin?: string })?.armOrigin === "handover");
          await requestHandover(runId);
          expect(handoverArmed()).toBe(false);
          await requestHandover(nextId);
          expect(handoverArmed()).toBe(true);
        } finally { armed.mockRestore(); }
        await waitForCondition("new owner closing", () => !idleWarmNativeSessionOwners().some(owner => owner.runId === nextId));
        release();
        await waitForCondition("new owner closed", () => readNativeSessionIdleWork() === "none", 20_000);
        const prior = await loadNativeRunnerCheckpoint(db, binding);
        for (const key of before!.records.keys()) expect(prior?.records.has(key), key).toBe(true);
        closingRun = nextId;
      } else {
        if (scenario === "after") {
          release();
          await waitForCondition("idle save", async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]?.metadata?.nativeHarnessBackup != null);
        }
        await requestHandover(runId);
        await waitForCondition("hand-over claimed the idle owner", () => !idleWarmNativeSessionOwners().some(owner => owner.runId === runId));
      }
      if (scenario !== "after" && scenario !== "new owner") {
        // The hand-over has claimed the owner, but cannot have started suspension yet.
        for (const file of ["runner-state.json", "codex-provider-state.json", history]) {
          expect(await sha256FileStreamed(join(remoteState, file))).toBe(await sha256FileStreamed(join(staged!, file)));
        }
        if (scenario === "changed journal") {
          const path = join(remoteState, "runner-state.json");
          const journal = JSON.parse(await readFile(path, "utf8"));
          await writeFile(path, JSON.stringify({ ...journal, reconnectCount: journal.reconnectCount + 1 }));
        }
        if (scenario === "slow cleanup") await chmod(backups, 0o500);
        if (scenario === "changed history" || scenario === "one transfer capacity") await writeFile(join(remoteState, history), '{"turn":2}\n');
        if (scenario === "new empty directory") await mkdir(join(remoteState, dirname(history), "another"));
        if (scenario === "changed mode") {
          const file = join(remoteState, history);
          await chmod(file, ((await stat(file)).mode & 0o777) ^ 0o100);
        }
        if (scenario === "changed link") {
          const directory = join(remoteState, dirname(history));
          await symlink("./session.jsonl", join(directory, "replacement"));
          await rename(join(directory, "replacement"), join(directory, "latest"));
        }
        release();
      }
      if (scenario === "slow cleanup") {
        await vi.waitFor(() => {
          expect(advancedDuringCleanup).toBe(true);
          expect(idleWarmNativeSessionOwners().some(owner => owner.runId === runId)).toBe(true);
        }, { timeout: 10_000 });
        vi.advanceTimersByTime(WARM_IDLE_CLOSE_RETRY_MS);
        vi.useRealTimers();
        expect(idleWarmNativeSessionOwners().some(owner => owner.runId === runId), "retry took the owner").toBe(false);
      }
      await waitForCondition("suspended owner released", () => readNativeSessionIdleWork() === "none", 20_000);
      expect(rejectedCopies, "enough space for the first suspended transfer").toBe(0);
      const restart = join(workspace, "restart");
      await mkdir(restart, { mode: 0o700 });
      const restored = await restoreNativeRunnerCheckpoint(db, { ...binding, runId: closingRun }, restart, native.normalizedSessionId);
      if (closingRun === runId) for (const key of before!.records.keys()) expect(restored?.records.has(key), key).toBe(true);
      const identity = inspectDurablePrpCheckpointHeader(restored!.records.get("header")!);
      expect(identity?.runId).toBe(closingRun);
      const plane = new DurablePrpControlPlane({ identity: identity!, stateDirectory: join(restart, "control-plane"),
        expectedRunnerVersion: restored!.runnerVersion, expectedRunnerDigest: restored!.runnerDigest });
      try {
        await plane.start();
        expect(plane.semanticToolResultsSettled()).toBe(true);
        expect(plane.store.state.commands.filter(command => command.type === "runner.suspend").map(command => command.status)).toEqual(["completed"]);
      } finally { await plane.stop(); }
      const saved = join(backups, "current", "runner");
      expect(await readdir(backups)).toEqual(["current"]);
      const verified = await verifyNativeHarnessBackupStreamed({ db, root, execution, runnerInstanceId: native.runnerInstanceId });
      expect(verified?.root).toEqual(join(backups, "current"));
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
      expect(await verifyNativeHarnessBackupStampAsync(lease?.metadata?.nativeHarnessBackup, providerLeaseId,
        new AbortController().signal, verified!.root)).toBe(true);
      for (const name of ["runner-state.json", "codex-provider-state.json", history]) {
        expect(await readFile(join(saved, name), "utf8")).toEqual(await readFile(join(remoteState, name), "utf8"));
      }
      if (mapped) {
        for (const file of ["runner-state.json", "codex-provider-state.json", history]) {
          expect((await stat(join(saved, file))).mode & 0o777).toBe(0o700);
        }
      } else expect((await stat(join(saved, history))).mode).toBe((await stat(join(remoteState, history))).mode);
      expect(await readlink(join(saved, dirname(history), "latest"))).toBe(await readlink(join(remoteState, dirname(history), "latest")));
      expect((await readdir(saved, { recursive: true })).sort()).toEqual((await readdir(remoteState, { recursive: true })).sort());
      expect(captures).toEqual(scenario === "overlap" ? ["warm"] : ["warm", "suspended"]);
      if (mapped && scenario === "overlap") {
        // Independently transfer the same suspended box with the original mapping. Use the
        // publication's timestamp and identity, not its tree digest, to build the control.
        const stock = join(workspace, "stock");
        const [directory] = resolveNativeHarnessPersistenceProfile(execution).directories;
        await syncRemoteRunnerDirectoryOut({ runner, sourcePath: remoteState, targetPath: join(stock, "runner"),
          mode: 0o700, excludeEntries: directory!.excludeEntries });
        const { completedAt, providerSessionIdentity, providerArtifacts } = verified!.manifest;
        const control = await buildNativeHarnessBackupManifestStreamed({ backupRoot: stock, execution,
          runnerInstanceId: native.runnerInstanceId, sourceProviderLeaseId: providerLeaseId, completedAt, providerSessionIdentity });
        if (providerArtifacts) control.providerArtifacts = providerArtifacts;
        expect(control).toEqual(verified!.manifest);
        expect(JSON.stringify(control)).toBe(await readFile(join(backups, "current", "manifest.json"), "utf8"));
      }
      if (scenario === "changed journal" || scenario === "new owner") expect(failures).toEqual([expect.stringContaining("runner_warm_checkpoint_state_changed")]);
      else if (scenario === "slow cleanup") expect(failures).toEqual([expect.stringContaining("EACCES")]);
      else if (!scenario.startsWith("changed")) expect(failures).toEqual([]);
    } finally {
      watcher?.close();
      vi.useRealTimers();
      if (scenario === "slow cleanup") await chmod(backups, 0o700).catch(() => undefined);
      release();
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      await tunnel.close();
      vi.unstubAllEnvs();
      // Unseal the fixture's own runtime-context directories for the fixture cleanup.
      for (const item of await readdir(workspace, { recursive: true, withFileTypes: true })) {
        if (item.isDirectory()) await chmod(join(item.parentPath, item.name), 0o700);
      }
    }
  }, 90_000);
});

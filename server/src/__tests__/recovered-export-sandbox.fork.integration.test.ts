import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { getStorageService } from "../storage/index.js";
import { completionContracts, environmentLeases, environments, heartbeatRuns, issueRecoveryActions, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, plugins, sandboxCreationOperations } from "@paperclipai/db";
import type { Environment, EnvironmentLease, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { attentionService } from "../services/attention.js";
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { assertNativeRetainedSandboxBinding } from "../services/native-runtime/native-controller-recovery.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { withNativeWorkspaceFinalizationOwnership } from "../services/native-runtime/native-workspace-finalization-ownership.js";
import { resumePreservedResultFinalization } from "../services/preserved-result-finalization.js";
import { finalizeNativeRun, recordNativeFinalizationFailure } from "../services/native-runtime/native-run-finalizer.js";
import { restoreRemoteSuspendedRunnerCheckpoint } from "../services/native-runtime/native-session-executor.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace, RemoteWorkspaceWriterActiveError } from "../services/remote-workspaces.js";
import { adoptSystemRecovery } from "../services/system-recovery.js";
import { recoverRetainedWorkspace } from "../services/workspace-recovery.js";
import { verifiedWorkspaceRepairReceipt } from "../services/workspace-recovery-receipt.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { runExportTurn } from "./helpers/settled-export-runner.fork.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";

describeEmbeddedPostgres("the first message after a sandbox file save recovers", () => {
  const fixture = nativeRestartFixture();

  async function setup(monitor: boolean, processTurn = false, fault?: string) {
    const seeded = await fixture.seedRun(randomUUID());
    const { db, runId, issueId, native } = seeded;
    const { companyId, agentId, runtimeRoot, temporary } = fixture.current;
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    onTestFinished(() => { vi.unstubAllEnvs(); });
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    const endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
    if (endpoint) {
      if (new URL(endpoint).hostname !== "127.0.0.1" || !process.env.PAPERCLIP_TEST_S3_BUCKET) throw new Error("Isolated bucket required");
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", endpoint);
      vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", process.env.PAPERCLIP_TEST_S3_BUCKET);
      vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
    } else {
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
      vi.stubEnv("PAPERCLIP_STORAGE_LOCAL_DIR", join(runtimeRoot, "objects"));
    }
    // The isolated bucket exercises durable harness verification. CI without
    // one uses the workspace suite's private disk for the real snapshot bytes.
    const storage = endpoint ? getStorageService() : { ...getStorageService(), provider: "s3" as const };
    const pluginId = randomUUID(), provider = `test-${pluginId}`, worker = "stopped-box-copyback-provider.fork.mjs";
    const manifest: PaperclipPluginManifestV1 = {
      id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Directory sandbox",
      description: "Stop and recover a directory", author: "Paperclip", categories: ["automation"],
      capabilities: ["environment.drivers.register"], entrypoints: { worker },
      environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "Directory", supportsReusableLeases: true,
        configSchema: { type: "object", properties: { reuseLease: { type: "boolean" } } } }],
    };
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "directory-sandbox",
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
    const stateDir = join(runtimeRoot, pluginId);
    const state = async () => JSON.parse(await readFile(join(stateDir, "state.json"), "utf8"));
    const manager = createPluginWorkerManager();
    onTestFinished(() => manager.stopAll());
    await manager.startWorker(pluginId, { entrypointPath: join(import.meta.dirname, "fixtures", worker), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")], env: { STOPPED_BOX_PROVIDER_STATE_DIR: stateDir,
        STOPPED_BOX_LOSE_SECOND_REPLY: String(fault === "lost reply") },
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {} });
    const [env] = await db.insert(environments).values({ name: runId, driver: "sandbox", status: "active",
      config: { provider, reuseLease: true } }).returning();
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const scope = { companyId, agentId, issueId, environmentId: env.id, projectId: null, projectWorkspaceId: null, source: { kind: "empty" as const } };
    const acquire = async (id: string, existingWorkspaceId: string | null) => {
      const workspace = await reserveRemoteWorkspace({ db, storage, ...scope, runId: id, existingWorkspaceId });
      const acquired = await runtime.acquireRunLease({ companyId, agentId, issueId, environment: env as Environment,
        heartbeatRunId: id, adapterType: "paperclip_runner", requestedExpiresAt: fault === "no expiry" || fault === "neither" ? undefined : new Date(Date.now() + 3_600_000),
        persistedExecutionWorkspace: { id: workspace.id, mode: "isolated_workspace" } });
      let lease = acquired.lease;
      // The fixture worker executes locally. Every new allocation lives under the private test root.
      if (lease.metadata?.remoteCwd === "/workspace") {
        // Each real box exposes the same /workspace mount. Move the old
        // mount out of view and give the next allocation an empty directory.
        const remoteCwd = join(runtimeRoot, pluginId, "mount");
        if (existingWorkspaceId) await rename(remoteCwd, remoteCwd + ".stopped");
        await mkdir(remoteCwd);
        const [updated] = await db.update(environmentLeases).set({ metadata: { ...lease.metadata, remoteCwd } })
          .where(eq(environmentLeases.id, lease.id)).returning();
        lease = updated as EnvironmentLease;
      }
      const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "paperclip_runner", environment: env,
        leaseId: lease.id, leaseMetadata: lease.metadata, lease, environmentRuntime: runtime });
      if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.remoteCwd.startsWith(runtimeRoot + "/")) throw new Error("missing private sandbox");
      const prepared = await prepareRemoteWorkspace({ db, workspace, runId: id, lease, target });
      return { ...prepared, target };
    };
    const first = await acquire(runId, null);
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const root = join(runtimeRoot, runId);
    const common = { db, runId, issueId, companyId, agentId, runtime, first, acquire, root, native, contract, state };
    if (processTurn) {
      const calls = await runExportTurn({ ...common, monitor, target: first.target, sessionId: native.normalizedSessionId,
        runnerInstanceId: native.runnerInstanceId, workspaceId: first.workspace.id });
      expect(calls.map(c => c.method)).toEqual(["thread/start", "turn/start"]);
      return common;
    }
    await writeFile(join(first.remoteRoot, "answer.txt"), "previous work\n");
    const resultJson = {
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: {
        ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: native.completionContract.revision,
        criteria: native.completionContract.criterionIds.map(criterionId => ({ criterionId, status: "satisfied", evidenceRefs: ["event:2"] })),
      } },
    };
    const canonicalSha256 = `sha256:${nativeSha256({ ...resultJson, turnId: null })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: contract.canonicalSha256, canonicalSha256 })}`;
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: contract.id,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson }).returning();
    await db.update(nativeRunFinalizations).set({ phase: "result_accepted", resultId: result.id }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(heartbeatRuns).set({ nativePhase: "result_accepted" }).where(eq(heartbeatRuns.id, runId));
    const controller = new DurablePrpControlPlane({ stateDirectory: join(root, "control-plane"),
      identity: { ...fixture.transportOptions(seeded, root).prpIdentity, environmentLeaseId: first.lease.id },
      expectedRunnerVersion: "admitted-version", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    await controller.stop();
    return common;
  }

  async function finishSource(f: Awaited<ReturnType<typeof setup>>, phase: string) {
    const { db, runId, issueId, companyId, runtime, first } = f;
    // Make the source unavailable during finalization, then restore access to it.
    const direct = phase === "monitor after direct save";
    const save = async (retainedRepairActionId?: string) => {
      const attempt = await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId,
        liveHeartbeat: !retainedRepairActionId, retainedRepairActionId }, ownership =>
        saveRemoteWorkspace({ db, workspace: first.workspace, lease: first.lease, target: first.target,
          runId, assertOwned: ownership.assertHeld }).catch((error: unknown) => error));
      if (!attempt.acquired) throw new Error(attempt.reason);
      return attempt.value;
    };
    const offline = first.remoteRoot + ".offline";
    await rename(first.remoteRoot, offline);
    for (let pass = 1; pass <= (direct ? 1 : 3); pass++) {
      const error = await save();
      expect(error).toBeInstanceOf(Error);
      await recordNativeFinalizationFailure({ db, runId, error, failureScope: "workspace", projectRunStatus: true });
    }
    if (phase !== "without files") await rename(offline, first.remoteRoot);
    if (direct) {
      expect(await save()).toMatchObject({ snapshotId: expect.any(String) });
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await runtime.releaseRunLeases(runId, "released", undefined, "stop_and_retain");
      const [monitor] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(monitor).toMatchObject({ phase: "retryable_failure", failureCode: "monitor_wait_authority_lost" });
      return;
    }
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(owner).toMatchObject({ phase: "terminal_failure", failureCode: "native_workspace_sync_out_retry_exhausted",
      failureDetail: { workspaceFinalizeAttempt: 3 } });
    const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted")));
    await runtime.releaseRunLeases(runId, "released", undefined, "stop_and_retain");
    const repair = { db, companyId, issueId, runId, actionId: action.id, environmentRuntime: runtime };
    await adoptSystemRecovery(db, repair);
    // A committed snapshot alone does not complete the adopted repair.
    if (phase === "receipt pending") expect(await save(action.id)).toMatchObject({ snapshotId: expect.any(String) });
    else if (phase !== "pending") await recoverRetainedWorkspace(repair);
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [settled] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id));
    if (phase === "pending" || phase === "without files" || phase === "receipt pending") {
      expect(await verifiedWorkspaceRepairReceipt(db, saved)).toBeNull();
      return;
    }
    expect(settled.evidence).toMatchObject({ systemRecovery: { state: "complete" }, workspaceRecovery: { status: "recovered" } });
    expect(await verifiedWorkspaceRepairReceipt(db, saved)).toBeTruthy();
    if (phase === "other snapshot") {
      const remoteWorkspace = saved.runnerProfileJson!.remoteWorkspace as Record<string, unknown>;
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...saved.runnerProfileJson,
        remoteWorkspace: { ...remoteWorkspace, snapshotId: randomUUID() } } }).where(eq(heartbeatRuns.id, runId));
    }
    if (phase === "retryable_failure" || phase === "committed") {
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
      expect(await resumePreservedResultFinalization(db, companyId, runId)).toBe(true);
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded" });
      const [after] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(after).toMatchObject({ phase, failureCode: phase === "committed" ? null : "monitor_wait_authority_lost" });
    }
  }

  realProcessIt.each(["terminal_failure", "retryable_failure", "monitor after direct save"])(
    "resumes the same provider thread with the saved file and preserves the accepted result: %s", async phase => {
    const f = await setup(phase !== "terminal_failure", true);
    const { db, companyId, agentId, issueId, runId, first, native } = f;
    const result = async (id: string) => (await db.select().from(nativeRunResults).where(and(eq(nativeRunResults.companyId, companyId),
      eq(nativeRunResults.issueId, issueId), eq(nativeRunResults.runId, id))))[0];
    const accepted = await result(runId);
    expect(accepted.schemaStatus).toBe("accepted");
    await finishSource(f, phase);
    const [stopped] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, first.lease.id));
    expect(stopped.metadata?.nativeHarnessBackup).toMatchObject({ authorizedProviderLeaseId: first.lease.providerLeaseId,
      normalizedSessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId });
    expect(stopped.expiresAt?.getTime()).toBeGreaterThan(Date.now());
    const stamp = stopped.metadata?.nativeHarnessBackup as { completedAt: string; manifestSha256: string };
    expect(Date.parse(stamp.completedAt)).toBeGreaterThanOrEqual(accepted.createdAt.getTime());
    if (process.env.PAPERCLIP_TEST_S3_ENDPOINT) {
      const backups = await db.select({ manifest: nativeHarnessBackups.manifestSha256 }).from(nativeHarnessBackups).where(and(
        eq(nativeHarnessBackups.companyId, companyId), eq(nativeHarnessBackups.issueId, issueId),
        eq(nativeHarnessBackups.runId, runId), eq(nativeHarnessBackups.status, "current")));
      expect(backups).toEqual([{ manifest: stamp.manifestSha256 }]);
    }
    const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
      invocationSource: "assignment", runtimeMode: "native", status: "running", contextSnapshot: { issueId, wakeReason: "issue_commented" } }).returning();
    const [issue] = await db.update(issues).set({ status: "in_progress", executionRunId: next.id, executionWorkspaceId: first.workspace.id })
      .where(eq(issues.id, issueId)).returning();
    await prepareNativeHeartbeatRun({ db, run: next, issue, environmentLeaseId: native.environmentLeaseId });
    await db.insert(nativeRunFinalizations).values({ runId: next.id, companyId, issueId, phase: "observed" });
    const successor = await f.acquire(next.id, first.workspace.id);
    expect(successor.lease.providerLeaseId).not.toBe(first.lease.providerLeaseId);
    expect(await readFile(join(successor.remoteRoot, "answer.txt"), "utf8")).toBe("previous work\n");
    expect(successor.target.sandboxLeaseAcquisition?.outcome).toBe("replacement");
    const [kept] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, first.lease.id));
    expect(kept).toMatchObject({ status: "released", expiresAt: stopped.expiresAt, cleanupStatus: "success", metadata: {
      sandboxStopAndRetainReceipt: stopped.metadata!.sandboxStopAndRetainReceipt,
      reusableSandboxKeptAfterReplacement: { runId: next.id, replacementLeaseId: successor.lease.id },
    } });
    const calls = await runExportTurn({ ...f, runId: next.id, previousRunId: runId, target: successor.target,
      sessionId: native.normalizedSessionId, runnerInstanceId: native.runnerInstanceId, workspaceId: first.workspace.id });
    expect(calls.map(c => c.method)).toEqual(["thread/start", "turn/start", "thread/resume", "turn/start"]);
    expect(calls[1].thread).toBeTruthy();
    expect(calls[2].thread).toBe(calls[1].thread);
    expect(calls[3].thread).toBe(calls[1].thread);
    expect(await result(runId)).toEqual(accepted);
    expect(await result(next.id)).toMatchObject({ schemaStatus: "accepted", issueId });
    expect(await f.state()).toMatchObject({ acquireCalls: 2 });
    const [after] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(after.status).toBe("in_progress");
    const cards = (await attentionService(db).list(companyId, { userId: "board", view: "company" })).items;
    expect(cards.filter(item => item.relatedIssue?.id === issueId && item.sourceKind === "recovery_action")).toHaveLength(0);
  }, 90_000);

  realProcessIt.each(["no expiry", "no backup", "neither", "bad manifest", "wrong conversation", "lost reply"])(
    "does not spend another allocation: %s", async fault => {
    const f = await setup(false, fault !== "no backup" && fault !== "neither", fault);
    const { db, companyId, agentId, issueId, first } = f;
    await finishSource(f, "terminal_failure");
    const prior = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, first.lease.id)))[0]!;
    const stopped = await prior();
    if (fault === "wrong conversation") {
      await db.update(heartbeatRuns).set({ nativeSessionId: randomUUID() }).where(eq(heartbeatRuns.id, f.runId));
    }
    if (fault === "bad manifest") {
      const backup = stopped.metadata?.nativeHarnessBackup as Record<string, unknown>;
      expect(backup.manifestSha256).toBeTruthy();
      await db.update(environmentLeases).set({ metadata: { ...stopped.metadata,
        nativeHarnessBackup: { ...backup, manifestSha256: `sha256:${"0".repeat(64)}` } } }).where(eq(environmentLeases.id, stopped.id));
    }
    const attempt = async () => {
      const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
        runtimeMode: "native", status: "running", invocationSource: "assignment", contextSnapshot: { issueId } }).returning();
      await db.update(issues).set({ executionRunId: next.id, status: "in_progress" }).where(eq(issues.id, issueId));
      try { return await f.acquire(next.id, first.workspace.id); }
      finally { await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.id)); }
    };
    if (fault === "lost reply") {
      await expect(attempt()).rejects.toThrow("allocation result unconfirmed");
      expect((await f.state()).allocations).toEqual([first.lease.providerLeaseId, expect.any(String)]);
    }
    const error = await attempt().then(() => null, (failure: unknown) => failure);
    expect.soft(error).toMatchObject({ code: "reusable_sandbox_resume_failed" });
    expect(await f.state()).toMatchObject({ acquireCalls: fault === "lost reply" ? 2 : 1 });
    if (fault === "lost reply") {
      const reservation = (await prior()).metadata?.savedExportReplacement as { operationId: string; runId: string };
      expect(reservation).toMatchObject({ sourceRunId: f.runId, operationId: expect.any(String), runId: expect.any(String) });
      const attempts = await db.select({ operationId: sandboxCreationOperations.id, runId: sandboxCreationOperations.runId })
        .from(sandboxCreationOperations).where(and(eq(sandboxCreationOperations.companyId, companyId), eq(sandboxCreationOperations.issueId, issueId)));
      expect(attempts.filter(row => row.runId !== f.runId)).toEqual([{ operationId: reservation.operationId, runId: reservation.runId }]);
    }
    expect(await prior()).toMatchObject({ status: "released", expiresAt: stopped.expiresAt,
      metadata: { sandboxStopAndRetainReceipt: stopped.metadata!.sandboxStopAndRetainReceipt } });
  }, 90_000);

  it.each(["pending", "without files", "receipt pending", "other snapshot", "committed"])(
    "uses the saved files and only binds a committed Runner: %s", async phase => {
    const f = await setup(false);
    await finishSource(f, phase);
    const { db, runId, issueId, companyId, agentId, first, acquire, root, native, contract } = f;
    const next = randomUUID();
    await db.insert(heartbeatRuns).values({ id: next, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", invocationSource: "assignment", contextSnapshot: { issueId, wakeReason: "issue_commented" } });
    const [issue] = await db.update(issues).set({ status: "in_progress", executionRunId: next }).where(eq(issues.id, issueId)).returning();
    if (phase === "pending" || phase === "without files") {
      await expect(acquire(next, first.workspace.id)).rejects.toBeInstanceOf(RemoteWorkspaceWriterActiveError);
      return;
    }
    const sourceResults = () => db.select().from(nativeRunResults).where(and(eq(nativeRunResults.companyId, companyId),
      eq(nativeRunResults.runId, runId), eq(nativeRunResults.issueId, issueId)));
    const before = await sourceResults();
    const successor = await acquire(next, first.workspace.id);
    if (phase === "committed") {
      expect(before).toMatchObject([{ schemaStatus: "accepted" }]);
      expect(await sourceResults()).toEqual(before);
      expect(await readFile(join(successor.remoteRoot, "answer.txt"), "utf8")).toBe("previous work\n");
      expect(await f.state()).toMatchObject({ acquireCalls: 1 });
      const [prior] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, first.lease.id));
      expect(prior).toMatchObject({ status: "expired", cleanupStatus: "success" });
      expect(successor.lease.providerLeaseId).toBe(first.lease.providerLeaseId);
      expect(await assertNativeRetainedSandboxBinding(db, { companyId, issueId, runId, target: successor.target }))
        .toMatchObject({ remoteCwd: first.remoteRoot });
      return;
    }
    const execution = buildNativeExecutionInput({ companyId, agentId, issue, runId: next, taskPrompt: "Continue the task", provider: "codex",
      workspace: { id: first.workspace.id, cwd: successor.remoteRoot, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue, { revision: contract.revision }) } });
    const restore = () => restoreRemoteSuspendedRunnerCheckpoint({ db, execution, runnerExecutionTarget: successor.target }, root);
    await expect(restore()).rejects.toThrow("native_controller_recovery_missing_evidence:retained_sandbox_binding");
  }, 60_000);
});

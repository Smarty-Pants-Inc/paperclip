import type { NativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { completionContracts, controllerInstances, nativeHarnessBackups } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeRunIdentity, NativeSession, NativeSessionBackend, PrpEvent } from "@paperclipai/paperclip-runner";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "./controller-instance-lease.js";
import { registerEnvironmentCleanupWork } from "./environment-cleanup-work.js";
import { ENVIRONMENT_LEASE_CONTROLLER_KEY } from "./environment-lease-controller.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService, warmSessionBackupOwed } from "./environment-runtime.js";
import { registerOwnershipReconciliationWork } from "./native-runtime/native-finalization-reconciler.js";
import { recordWarmSessionOwnerClosed } from "./native-runtime/native-restart-recovery.js";
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, warmNativeSessionHeldOnSandbox } from "./native-runtime/native-session-executor.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { hasConfirmedSandboxStopAndRetain, prepareSandboxStopAndRetain, settleStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { LEASE_RELEASE_DEFERRAL_KEY } from "./environment-lease-release-deferral.js";
import { WARM_CLOSE_HOLD_MS, WARM_CLOSE_OWED_KEY } from "./warm-close-owed.js";
import { WARM_SANDBOX_IDLE_TIMEOUT_KEY } from "./warm-sandbox-expiry.js";
import { inspectWorkspaceSource } from "./workspace-source-inspection.js";
import { adapterExecutionControls, createAdapterExecutionControl } from "./adapter-execution-control.js";
import { resolveExternalTestDatabaseUrl } from "../__tests__/helpers/external-test-database.js";
import { environmentService } from "./environments.js";
import { executionWorkspaceService } from "./execution-workspaces.js";
import * as nativeWorkspaceSync from "./native-runtime/native-workspace-sync.js";
import { nativeWorkspaceSyncStateRoot, prepareNativeWorkspaceSync, resumeNativeWorkspaceSync } from "./native-runtime/native-workspace-sync.js";
import { readSystemRecovery, createSystemRecovery, failSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "./system-recovery-state.js";
import { adoptSystemRecovery } from "./system-recovery.js";
import { verifiedWorkspaceSnapshotReceipt } from "./workspace-recovery-snapshot.js";
import { requestTaskRetry } from "./task-retry.js";
import { readFreshWorkspaceReadiness } from "./fresh-workspace-continuation.js";
import { randomBytes, randomUUID } from "node:crypto";
import { cp, mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, applyPendingMigrations, environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, agentWakeupRequests, executionWorkspaces } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { nativeWorkspaceFinalizationLockKey } from "./native-runtime/native-workspace-finalization-ownership.js";
import { recoverRetainedWorkspace, requestWorkspaceRecovery, reconcileRetainedWorkspaces, retainedWorkspaceCandidates } from "./workspace-recovery.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { registerWorkspaceRecoveryWork } from "./workspace-recovery-work.js";
import { heartbeatService } from "./heartbeat.js";
import { hasVerifiedWorkspaceRepair, readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { claimNativeSessionResumptions } from "./native-runtime/native-finalization-reconciler.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { legacyShutdownWorkspaceResourceProtected } from "./legacy-shutdown-workspace-settlement.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { useWorkspaceRecoveryFixture, acceptedRemoteExport, action, connectionString, db, failedWarmSource, receiptOnlyRecoveryApp, recoverRunHolds, replaceFixtureState, root, run, seed, warmHandoffSource } from "./__tests__/workspace-recovery-fixture.js";
import { finalizeNativeRun } from "./native-runtime/native-run-finalizer.js";
import { readRemoteWorkspaceAuthority } from "./remote-workspaces.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
import { holdAgentStarts } from "../__tests__/helpers/hold-agent-starts.fork.js";
const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

// What a lease says about the save of its session.
const saveStamp = (providerLeaseId: string, completedAt: Date): NativeHarnessBackupStamp => ({
  schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId: randomUUID(), runnerInstanceId: randomUUID(),
  sourceProviderLeaseId: providerLeaseId, authorizedProviderLeaseId: providerLeaseId,
  sessionScopeSha256: randomBytes(32).toString("hex"), manifestSha256: `sha256:${randomBytes(32).toString("hex")}`,
  completedAt: completedAt.toISOString(),
});

describe("automatic retained workspace recovery", () => {
  useWorkspaceRecoveryFixture(targets);

  describe("a finished run whose own server still saves its session (fork)", () => {
    // This process is the second server: it holds no session. The first one is a live row of the server list.
    async function onAnotherServer(options: { status?: "failed" | "cancelled"; mark?: number | null; finishedAt?: number; peerUp?: boolean; savedAt?: number } = {}) {
      const f = await failedWarmSource(true);
      const boot = randomUUID(), now = Date.now(), finishedAt = new Date(options.finishedAt ?? now);
      await db.insert(controllerInstances).values({ bootId: boot, processSpace: "peer", pid: 4_194_303,
        leaseExpiresAt: new Date(now + (options.peerUp === false ? -1_000 : 120_000)) });
      const [run] = await db.update(heartbeatRuns).set({ status: options.status ?? "failed", startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, processPid: 4_194_303 })
        .where(eq(heartbeatRuns.id, f.runId)).returning();
      const mark = options.mark === undefined ? now : options.mark;
      const stamp = options.savedAt === undefined ? undefined : saveStamp(f.providerLeaseId, new Date(finishedAt.getTime() + options.savedAt));
      const metadata = { [WARM_SANDBOX_IDLE_TIMEOUT_KEY]: 300_000,
        [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: boot, pid: 4_194_303, hostHash: "peer", processStartedAt: null },
        ...(mark === null ? {} : { [WARM_CLOSE_OWED_KEY]: { leaseId: f.lease.id, since: new Date(mark).toISOString(), failedCloses: 0 },
          [LEASE_RELEASE_DEFERRAL_KEY]: { reason: "release_skipped", attempts: 1, retryAt: new Date(now + 30_000).toISOString(),
            failingSince: new Date(now).toISOString(), attemptedByBootIds: [boot], providerResourceDisposition: "stop_and_retain" } }),
        ...(stamp ? { nativeHarnessBackup: stamp } : {}) };
      await db.update(environmentLeases).set({ status: "active", releasedAt: null, cleanupStatus: null,
        metadata: sql`(${environmentLeases.metadata} - 'remoteExecutionTermination') || ${JSON.stringify(metadata)}::jsonb` }).where(eq(environmentLeases.id, f.lease.id));
      const heartbeat = heartbeatService(db, { environmentRuntime: f.environmentRuntime });
      const leaseNow = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id)))[0]!;
      const deadlines: number[] = [];
      const sweep = () => heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, leaseId: f.lease.id, onDeferredDeadline: at => deadlines.push(at) });
      const release = () => heartbeat.releaseEnvironmentLeasesForRun({ runId: f.runId, companyId: f.companyId, agentId: run!.agentId,
        status: run!.status, providerResourceDisposition: "stop_and_retain" });
      return { ...f, leaseNow, sweep, release, deadlines, stamp, finishedAt };
    }

    it("leaves the sandbox up, looks again soon, and does not count that as an attempt", async () => {
      const f = await onAnotherServer();
      for (let pass = 0; pass < 8; pass++) await f.sweep();
      expect(await f.leaseNow()).toMatchObject({ status: "active", metadata: { [LEASE_RELEASE_DEFERRAL_KEY]: { attempts: 1 } } });
      expect(f.deadlines).toHaveLength(8);
      expect(Math.max(...f.deadlines)).toBeLessThanOrEqual(Date.now() + 30_000);
    });

    it.each([["after its hold is recorded", undefined], ["before its hold is recorded", null]] as const)("a release on another server does not stop it %s", async (_name, mark) => {
      const f = await onAnotherServer({ mark });
      await f.release();
      expect(await f.leaseNow()).toMatchObject({ status: "active" });
    });

    // With PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT a finished turn is saved in the background while its session stays open; the
    // close saves once more, and reads the agent's files after that. So no save says that the run's own server is done.
    it.each([
      ["the early save came before the run's end", { savedAt: -160 }],
      ["the early save came before the run's end, and the hold is not recorded yet", { savedAt: -160, mark: null }],
      ["the early save came after the run's end, and the hold is not recorded yet", { savedAt: 160, mark: null }],
      ["the closing save is there, and the close still runs", { savedAt: 3_000 }],
    ] as const)("leaves the sandbox to its own server when %s", async (_name, options) => {
      const f = await onAnotherServer(options);
      await f.release();
      await f.sweep();
      expect(await f.leaseNow()).toMatchObject({ status: "active" });
      expect(f.deadlines).toHaveLength(1);
    });

    it.each([
      ["the hold is over", { mark: Date.now() - WARM_CLOSE_HOLD_MS - 1_000, finishedAt: Date.now() - WARM_CLOSE_HOLD_MS - 1_000 }],
      ["that server is gone", { peerUp: false }],
      ["that server is gone after its save", { peerUp: false, savedAt: 3_000 }],
      ["a person stopped the run", { status: "cancelled" }],
    ] as const)("stops and keeps the sandbox at once when %s", async (_name, options) => {
      const f = await onAnotherServer(options);
      await f.sweep();
      const stopped = await f.leaseNow();
      expect(stopped).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      expect(hasConfirmedSandboxStopAndRetain(stopped)).toBe(true);
      if ("status" in options) return;
      // Stopped and kept: the work is still there to be saved.
      await recoverRetainedWorkspace(f.input);
      expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    });

    it("does not take a save from before the run's end for the close's own, until the release has closed the session", async () => {
      const early = await onAnotherServer({ savedAt: -160, mark: null }), closed = await onAnotherServer({ savedAt: 0, mark: null });
      const lease = await early.leaseNow();
      expect(await warmSessionBackupOwed(db, lease)).toBe(true);
      expect(await warmSessionBackupOwed(db, { ...lease, status: "retained" })).toBe(false);
      expect(await warmSessionBackupOwed(db, await closed.leaseNow())).toBe(false);

      // A close can vouch for an early capture, but only for that exact copy.
      const { sessionScopeSha256, manifestSha256, completedAt, normalizedSessionId, runnerInstanceId } = early.stamp!;
      await db.insert(nativeHarnessBackups).values({ companyId: early.companyId, issueId: early.issueId, runId: early.runId,
        scopeDigest: sessionScopeSha256, manifestSha256, status: "current", reference: { close: { at: early.finishedAt.toISOString() } } });
      expect(await warmSessionBackupOwed(db, lease)).toBe(false);
      const owed = (nativeHarnessBackup: unknown) => warmSessionBackupOwed(db, { ...lease, metadata: { ...lease.metadata, nativeHarnessBackup } });
      expect(await owed({ ...early.stamp, manifestSha256: closed.stamp!.manifestSha256 })).toBe(true);
      expect(await owed({ schema: "paperclip.native-harness-backup-stamp.v1", normalizedSessionId, runnerInstanceId, manifestSha256, completedAt })).toBe(true);
      expect(await owed({ completedAt })).toBe(true);
    });
  });

  // Every way another server can come to the sandbox of a turn that has ended. This process is that other server, unless a case
  // says otherwise. PostgreSQL, sweep, release, workers and saved files are real; the sandbox's provider answers from the
  // fixture, the other servers are rows of the server list, and only the clock (Date) is moved.
  describe("a turn's sandbox belongs to the server that ran it last until that server is done (fork)", () => {
    const stops: Array<() => Promise<unknown>> = [], workerErrors: unknown[] = [];
    afterEach(async () => {
      for (const stop of stops.splice(0).reverse()) await stop();
      resetControllerInstanceLeaseForTests();
      vi.useRealTimers();
      expect(workerErrors.splice(0)).toEqual([]);
    });

    type Server = "up" | "run out" | "stopped in good order" | "fenced";
    async function server(state: Server = "up") {
      const bootId = randomUUID(), now = Date.now();
      await db.insert(controllerInstances).values({ bootId, processSpace: "peer", pid: 4_194_303,
        startedAt: new Date(now - 3_600_000), leaseExpiresAt: new Date(now + (state === "run out" ? -600_000 : 120_000)),
        ...(state === "stopped in good order" ? { stoppedAt: new Date(now) } : {}), ...(state === "fenced" ? { fencedAt: new Date(now) } : {}) });
      return bootId;
    }

    async function endedTurn(options: {
      first?: Server | "this"; ranLastBy?: "the first" | "this" | "a third"; third?: Server; heldHere?: boolean; closeHere?: () => Promise<void>;
      status?: "failed" | "cancelled" | "succeeded"; note?: boolean; putOff?: boolean; borrowed?: boolean; endedMsAgo?: number; savedAt?: number;
      filesSaved?: boolean; result?: boolean; runnerLease?: boolean;
    } = {}) {
      const f = await failedWarmSource(true);
      if (options.heldHere) await holdSessionHere(f, options.closeHere);
      const here = currentControllerBootId(), first = options.first === "this" ? here : await server(options.first);
      const ranLast = options.ranLastBy === "this" ? here : options.ranLastBy === "a third" ? await server(options.third) : first;
      const now = Date.now(), finishedAt = new Date(now - (options.endedMsAgo ?? 0));
      const runner = await run(f.runId);
      const profile = { ...runner.runnerProfileJson };
      if (options.filesSaved) { delete profile.nativeWorkspaceSync; delete profile.remoteWorkspace; }
      await db.update(heartbeatRuns).set({ status: options.status ?? "failed", startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
        processPid: 4_194_303, resultJson: {}, runnerProfileJson: profile }).where(eq(heartbeatRuns.id, f.runId));
      await db.update(nativeRunFinalizations).set({ controllerBootId: ranLast, phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null,
        failureDetail: { workspaceFinalizeAttempt: 1 }, ...(options.result === false ? { resultId: null } : {}) }).where(eq(nativeRunFinalizations.runId, f.runId));
      const note = options.note ?? true;
      const stamp = options.savedAt === undefined ? undefined : saveStamp(f.providerLeaseId, new Date(finishedAt.getTime() + options.savedAt));
      const metadata = { [WARM_SANDBOX_IDLE_TIMEOUT_KEY]: 300_000,
        [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: first, pid: 4_194_303, hostHash: "peer", processStartedAt: null },
        ...(note ? { [WARM_CLOSE_OWED_KEY]: { leaseId: f.lease.id, since: finishedAt.toISOString(), failedCloses: 0,
          ...(options.borrowed ? { borrowedCloseBootId: first } : {}) } } : {}),
        ...(options.putOff ?? note ? { [LEASE_RELEASE_DEFERRAL_KEY]: { reason: "release_skipped", attempts: 1, retryAt: new Date(now + 30_000).toISOString(),
          failingSince: finishedAt.toISOString(), attemptedByBootIds: [ranLast], providerResourceDisposition: "stop_and_retain" } } : {}),
        ...(options.runnerLease ? { reusableSandboxLease: { adapterType: "paperclip_runner" }, sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: f.providerLeaseId } } : {}),
        ...(stamp ? { nativeHarnessBackup: stamp } : {}) };
      await db.update(environmentLeases).set({ status: "active", releasedAt: null, cleanupStatus: null, updatedAt: finishedAt,
        metadata: sql`(${environmentLeases.metadata} - 'remoteExecutionTermination') || ${JSON.stringify(metadata)}::jsonb` }).where(eq(environmentLeases.id, f.lease.id));
      // Only the provider is a stand-in: it answers a stop as the fixture says, and a destroy with its receipt.
      const destroys = vi.fn(async (lease: { id: string }) => lease.id);
      const environmentRuntime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", acquireRunLease: vi.fn(), releaseRunLease: vi.fn(),
        ...f.runtime, resolveCapabilities: async () => classifyEnvironmentCapabilities({ verifiedMethods: [], declared: null, narrowing: null }),
        destroyRunLease: async input => {
          await destroys(input.lease);
          return environmentService(db).releaseLease(input.lease.id, "expired", { cleanupStatus: "success",
            ...(input.ownedCleanupAttemptId ? { expectedPendingCleanupAttemptId: input.ownedCleanupAttemptId } : {}),
            remoteExecutionTermination: remoteTerminationReceipt(input.lease, { providerLeaseId: input.lease.providerLeaseId, state: "destroyed" }) });
        } }] });
      const heartbeat = heartbeatService(db, { environmentRuntime });
      const at = { leaseId: f.lease.id, runId: f.runId, status: options.status ?? "failed" };
      const leaseNow = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, at.leaseId)))[0]!;
      const looks: number[] = [];
      const sweep = async () => {
        looks.length = 0;
        return heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, leaseId: at.leaseId, onDeferredDeadline: next => looks.push(next) });
      };
      // With nothing said it stops and keeps; an undefined that is passed on really leaves the field out.
      const release = async (...said: ["stop_and_retain" | "destroy" | undefined] | []) => {
        const disposition = said.length ? said[0] : "stop_and_retain";
        return heartbeat.releaseEnvironmentLeasesForRun({ runId: at.runId, companyId: f.companyId, agentId: runner.agentId, status: at.status,
          ...(disposition ? { providerResourceDisposition: disposition } : {}) });
      };
      const filesDone = async () => options.filesSaved && db.update(issueRecoveryActions)
        .set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      const finishTask = async () => {
        await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));
        await filesDone();
        await environmentRuntime.destroyReusableSandboxLeases({ companyId: f.companyId, issueId: f.issueId, failureReason: "issue_terminal_done" });
      };
      const closeWorkspace = async (remote = false) => {
        const id = randomUUID();
        await db.insert(executionWorkspaces).values({ id, companyId: f.companyId, sourceIssueId: f.issueId, name: "Closed", mode: "isolated_workspace",
          strategyType: "project_primary", cwd: f.host, status: "archived" });
        await db.update(environmentLeases).set({ executionWorkspaceId: id }).where(eq(environmentLeases.id, f.lease.id));
        // Its task goes on, and stays bound to it.
        await db.update(issues).set({ executionWorkspaceId: id }).where(eq(issues.id, f.issueId));
        await filesDone();
        if (remote) await environmentRuntime.destroyRemoteWorkspaceLease({ companyId: f.companyId, workspaceId: id, leaseId: f.lease.id,
          environmentId: f.lease.environmentId!, providerLeaseId: f.providerLeaseId });
        else await environmentRuntime.destroyReusableSandboxLeases({ companyId: f.companyId, executionWorkspaceId: id, failureReason: "execution_workspace_closed" });
      };
      const closeRemoteWorkspace = () => closeWorkspace(true);
      const providerStops = f.runtime.retryPendingSandboxTeardown;
      const expectLeftAlone = async () => {
        expect((await leaseNow()).status).toBe("active");
        expect(providerStops).not.toHaveBeenCalled();
        expect(destroys).not.toHaveBeenCalled();
      };
      const expectStoppedAndKept = async () => {
        const lease = await leaseNow();
        expect(lease).toMatchObject({ status: "released", cleanupStatus: "success",
          metadata: { remoteExecutionTermination: { state: "stopped", leaseId: at.leaseId, runId: at.runId } } });
        expect(hasConfirmedSandboxStopAndRetain(lease)).toBe(true);
        expect(providerStops).toHaveBeenCalledOnce();
        expect(destroys).not.toHaveBeenCalled();
      };
      // The next run took the sandbox to wait for the session in it, and was stopped before it started a Runner. From here on the
      // case is about that run's lease. It names the server that took it.
      const borrow = async (takenBy: string, note = false) => {
        const borrower = randomUUID(), leaseId = randomUUID(), earlier = await leaseNow();
        await db.update(environmentLeases).set({ status: "released", createdAt: new Date(now - 60_000) }).where(eq(environmentLeases.id, earlier.id));
        await db.insert(heartbeatRuns).values({ id: borrower, companyId: f.companyId, agentId: runner.agentId, issueId: f.issueId, nativeIssueId: f.issueId,
          runtimeMode: "native", status: "cancelled", startedAt: new Date(now - 30_000), finishedAt, invocationSource: "assignment", contextSnapshot: { issueId: f.issueId } });
        await db.insert(environmentLeases).values({ ...earlier, id: leaseId, heartbeatRunId: borrower, status: "active", createdAt: finishedAt, metadata: { ...earlier.metadata,
          [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: takenBy, pid: 4_194_303, hostHash: "peer", processStartedAt: null },
          ...(note ? { [WARM_CLOSE_OWED_KEY]: { leaseId, since: finishedAt.toISOString(), failedCloses: 0, borrowedCloseBootId: ranLast, borrowedCloseRunId: f.runId } } : {}) } });
        Object.assign(at, { leaseId, runId: borrower, status: "cancelled" });
      };
      // Moves only Date; the database keeps its own clock, by which the servers of the list are up or not.
      const passTime = (ms: number) => { vi.useFakeTimers({ toFake: ["Date"], now: now + ms }); };
      return { ...f, first, ranLast, here, now, environmentRuntime, heartbeat, leaseNow, sweep, release, looks, finishTask, closeWorkspace, closeRemoteWorkspace,
        providerStops, destroys, expectLeftAlone, expectStoppedAndKept, borrow, passTime, stamp };
    }

    // The real executor runs one turn with a scripted agent, and keeps its session warm in this process.
    async function holdSessionHere(f: Awaited<ReturnType<typeof failedWarmSource>>, onClose: () => Promise<void> = async () => {}) {
      const source = await run(f.runId), runnerInstanceId = randomUUID(), sessionId = randomUUID();
      const contract = { revision: "1", objective: "Finish", criteria: [{ id: "objective", requirement: "Finish" }] };
      const [saved] = await db.update(completionContracts).set({ contractJson: contract }).where(eq(completionContracts.id, source.completionContractId!)).returning();
      const execution = { schema: "paperclip.native-execution-input.v1",
        binding: { companyId: f.companyId, agentId: source.agentId, issueId: f.issueId, runId: f.runId, executionWorkspaceId: f.issueId },
        provider: { kind: "codex", model: "test-model" }, task: { identifier: "HELD-1", title: "Held", description: null, prompt: "Finish.", workMode: "standard" },
        workspace: { cwd: f.host, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: sessionId, driverKind: "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 900_000 } },
        completionContract: { id: saved!.id, sha256: saved!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1", contract },
        interactionResponses: [], credentialBindings: [] } as unknown as NativeExecutionInputV1;
      await db.update(nativeRunFinalizations).set({ phase: "observed", resultId: null }).where(eq(nativeRunFinalizations.runId, f.runId));
      await db.delete(nativeRunResults).where(eq(nativeRunResults.runId, f.runId));
      await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, startedAt: new Date(), runnerInstanceId, nativeSessionId: sessionId,
        completionContractSha256: saved!.canonicalSha256, runnerProfileJson: { ...source.runnerProfileJson, nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, f.runId));
      await db.update(issues).set({ status: "in_progress", executionRunId: f.runId }).where(eq(issues.id, f.issueId));
      // The agent program is the only stand-in here: one turn, one accepted result.
      const turnId = randomUUID(), capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
      let identity: NativeRunIdentity;
      const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({ schema: "paperclip.prp.event.v1",
        sourceKind: "runner", sourceInstanceId: runnerInstanceId, sourceEventId: `${runnerInstanceId}:${sourceSeq}`, sourceSeq, runId: f.runId,
        normalizedSessionId: sessionId, turnId, schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload });
      const session: NativeSession = { identity: () => identity, capabilities: async () => capabilities, attachRun: async input => { identity = input.identity; },
        startTurn: async () => ({ turnId }), close: onClose,
        async *events() {
          yield event(1, "turn.started", {});
          yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: "Done." });
          yield event(3, "turn.completed", { status: "completed" });
        },
        result: async () => ({ turnId, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, completionClaim: {
          ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: contract.revision,
          criteria: [{ criterionId: "objective", status: "satisfied" as const, evidenceRefs: ["event:2"] }] } } }),
        snapshot: async () => ({ backendKind: "mock", sessionId, identity, providerSessionId: "held", cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }) };
      const backend: NativeSessionBackend = { descriptor: async () => ({ kind: "mock", name: "held-session", version: "1", capabilities }),
        openSession: async input => { identity = input.identity; return session; } };
      const outcome = await executePaperclipNativeSession({ db, execution, runnerInstanceId, backend,
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId: f.lease.environmentId!, remoteCwd: f.remote,
          sandboxLeaseAcquisition: { outcome: "created", providerLeaseId: f.providerLeaseId } } });
      expect(outcome.exitCode).toBe(0);
      expect(warmNativeSessionHeldOnSandbox({ environmentId: f.lease.environmentId!, providerLeaseId: f.providerLeaseId, ownerRunId: f.runId })).toBe(true);
      stops.push(() => closeWarmNativeSessionsForEnvironment({ environmentId: f.lease.environmentId!, reason: "test cleanup" }));
    }

    function workers(register: (coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) => unknown) {
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: error => { workerErrors.push(error); } });
      register(coordinator);
      stops.push(() => coordinator.stop());
      return coordinator;
    }

    const held = [["with its note", {}], ["before its note", { note: false }]] as const;
    // Only a release leaves a word, and only if nobody had put it off yet: it has to come back. That is no try.
    const expectOnlyAWait = (f: { now: number }, before: { metadata: Record<string, unknown> | null }, after: { metadata: Record<string, unknown> | null }) => {
      if (before.metadata![LEASE_RELEASE_DEFERRAL_KEY]) return expect(after).toEqual(before);
      const { [LEASE_RELEASE_DEFERRAL_KEY]: putOff, ...rest } = after.metadata!;
      expect({ ...after, metadata: rest }).toEqual(before);
      expect(putOff).toMatchObject({ attempts: 0, attemptedByBootIds: [], retryAt: new Date(f.now + WARM_CLOSE_HOLD_MS).toISOString() });
    };

    it.each(held)("1: counts no try when it comes eight times through the sweep and eight times through a release, %s", async (_name, options) => {
      const f = await endedTurn(options);
      const before = await f.leaseNow();
      for (let n = 0; n < 8; n++) {
        await f.sweep();
        expect(f.looks).toHaveLength(1);
        expect(f.looks[0]).toBeLessThanOrEqual(Date.now() + 30_000);
      }
      for (let n = 0; n < 8; n++) await f.release();
      expectOnlyAWait(f, before, await f.leaseNow());
      await f.expectLeftAlone();
    });

    it.each(["destroy", undefined] as const)("1: a release that would remove the sandbox waits as well (disposition %s)", async disposition => {
      const f = await endedTurn({ filesSaved: true, savedAt: -160 });
      const before = await f.leaseNow();
      for (let n = 0; n < 8; n++) await f.release(disposition);
      expect(await f.leaseNow()).toEqual(before);
      await f.expectLeftAlone();
    });

    it("1, 2: the settlement that comes by itself waits without a trace, and stops the sandbox when the wait is over", async () => {
      const f = await endedTurn({ filesSaved: true });
      const before = await f.leaseNow(), releases = vi.spyOn(f.environmentRuntime, "releaseRunLeases");
      const settle = () => workers(coordinator => f.heartbeat.registerNativeEnvironmentSettlementWork(coordinator, () => true));
      const first = settle();
      await expect.poll(() => releases.mock.settledResults.filter(result => result.type === "fulfilled").length, { timeout: 20_000 }).toBeGreaterThan(0);
      await first.stop();
      expect(await f.leaseNow()).toEqual(before);
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS + 1_000);
      settle();
      await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("released");
      await f.expectStoppedAndKept();
    });

    it.each(["sweep", "release"] as const)("2: stops and keeps the sandbox at the next look once the five minutes are over, however often it had come (%s)", async way => {
      const f = await endedTurn({ savedAt: -160 });
      for (let n = 0; n < 8; n++) { await f.sweep(); await f.release(); }
      f.passTime(WARM_CLOSE_HOLD_MS - 10_000);
      await f.sweep();
      expect(f.looks).toEqual([f.now + WARM_CLOSE_HOLD_MS]);
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS);
      await f[way]();
      await f.expectStoppedAndKept();
    });

    it.each((["run out", "stopped in good order", "fenced"] as const).flatMap(first => [true, false].map(putOff => [first, putOff] as const)))(
      "3: the first server is gone (%s): stops and keeps the sandbox at once, and the files can still be saved (its release was put off: %s)", async (first, putOff) => {
      const f = await endedTurn({ first, putOff });
      // An accepted result whose release was never put off comes back through the settlement, not through the sweep.
      if (putOff) await f.sweep();
      else {
        workers(coordinator => f.heartbeat.registerNativeEnvironmentSettlementWork(coordinator, () => true));
        await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("released");
      }
      await f.expectStoppedAndKept();
      await recoverRetainedWorkspace(f.input);
      expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    });

    it.each(["run out", "stopped in good order", "fenced"] as const)("3: a note of a server that is gone holds up nobody, also when it never put its release off (%s)", async first => {
      const f = await endedTurn({ first, putOff: false, result: false, filesSaved: true, savedAt: -160 });
      await db.update(environmentLeases).set({ updatedAt: new Date(f.now - 600_000) }).where(eq(environmentLeases.id, f.lease.id));
      // Whether a server is gone is proven by the server list; one that ran out is fenced by a server that is up.
      registerControllerInstanceDb(db);
      if (first === "run out") {
        const coordinator = workers(() => {});
        await registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => {} }).ready;
      }
      await f.sweep();
      expect((await f.leaseNow()).metadata).toHaveProperty("sandboxStopAndRetain");
      await f.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await f.expectStoppedAndKept();
    });

    it.each([-160, 0, 160, 3_000].flatMap(savedAt => [true, false].map(note => [savedAt, note] as const)))(
      "4: a save %i ms from the end of the run does not end the wait (its note is there: %s)", async (savedAt, note) => {
      const f = await endedTurn({ savedAt, note });
      const before = await f.leaseNow();
      await f.release();
      await f.sweep();
      expectOnlyAWait(f, before, await f.leaseNow());
      await f.expectLeftAlone();
    });

    const cleanUp = (f: Awaited<ReturnType<typeof endedTurn>>) => workers(coordinator => {
      registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true, minimumSpacingMs: 100,
        sweepPending: () => f.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }) });
      registerOwnershipReconciliationWork(db, coordinator, () => true);
    });

    describe.each(["finishTask", "closeWorkspace", "closeRemoteWorkspace"] as const)("5: %s during the close", way => {
      // What the first server's release does once its close has saved.
      const firstServerStops = async (f: Awaited<ReturnType<typeof endedTurn>>) => {
        const stopping = await prepareSandboxStopAndRetain(db, await f.leaseNow());
        await settleStopOnlyCleanup(db, stopping!, { attemptId: String(stopping!.metadata!.pendingCleanupAttemptId),
          receipt: { providerLeaseId: f.providerLeaseId, state: "stopped" } });
      };

      it.each(["this server, after the wait", "the first server itself"] as const)("leaves the sandbox alone, and removes it by itself once %s has stopped it", async by => {
        const f = await endedTurn({ filesSaved: true, savedAt: -160 });
        await f[way]();
        await f.sweep();
        await f.expectLeftAlone();
        if (by === "the first server itself") await firstServerStops(f);
        else {
          f.passTime(WARM_CLOSE_HOLD_MS);
          await f.sweep();
          await f.expectStoppedAndKept();
        }
        cleanUp(f);
        await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("expired");
        expect((await f.leaseNow()).metadata).toMatchObject({ remoteExecutionTermination: { state: "destroyed" } });
        expect(f.destroys).toHaveBeenCalledOnce();
      });

      it("removes the sandbox by itself also when the first server was still saving its files at that moment", async () => {
        const f = await endedTurn({ savedAt: -160 });
        await f[way]();
        await f.expectLeftAlone();
        expect(await resumeNativeWorkspaceSync({ db, runId: f.runId, target: targets.get(f.lease.id)! })).toBe(true);
        expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
        await firstServerStops(f);
        await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
        cleanUp(f);
        await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("expired");
        expect((await f.leaseNow()).metadata).toMatchObject({ remoteExecutionTermination: { state: "destroyed" } });
      });

      it("removes the sandbox by itself also when its close kept an older save, because nothing had changed since", async () => {
        const f = await endedTurn({ filesSaved: true, savedAt: -90_000 });
        await db.insert(nativeHarnessBackups).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, scopeDigest: f.stamp!.sessionScopeSha256,
          manifestSha256: f.stamp!.manifestSha256, status: "current", reference: { close: { at: new Date(f.now).toISOString() } } });
        await f[way]();
        await f.expectLeftAlone();
        await firstServerStops(f);
        cleanUp(f);
        await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("expired");
        expect((await f.leaseNow()).metadata).toMatchObject({ remoteExecutionTermination: { state: "destroyed" } });
      });

      it.each(["the task (or workspace) was opened again", "its session was never saved"] as const)("keeps the stopped sandbox when %s", async reason => {
        const f = await endedTurn({ filesSaved: true, ...(reason === "its session was never saved" ? {} : { savedAt: -160 }) });
        await f[way]();
        f.passTime(WARM_CLOSE_HOLD_MS);
        await f.sweep();
        await f.expectStoppedAndKept();
        if (reason !== "its session was never saved") {
          await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
          await db.update(executionWorkspaces).set({ status: "active" }).where(eq(executionWorkspaces.companyId, f.companyId));
        }
        const report = vi.fn();
        workers(coordinator => registerOwnershipReconciliationWork(db, coordinator, () => true, { onReport: report }));
        await expect.poll(() => report.mock.calls.length, { timeout: 20_000 }).toBeGreaterThan(0);
        await f.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await f.expectStoppedAndKept();
      });
    });

    it.each((["sweep", "release"] as const).flatMap(way => [true, false].map(note => [way, note] as const)))(
      "6: a person's Stop is not waited for (%s; the note is there: %s)", async (way, note) => {
      const f = await endedTurn({ status: "cancelled", note, filesSaved: true });
      await f[way]();
      await f.expectStoppedAndKept();
    });

    it("7: a stopped run that had borrowed the sandbox does not cut off the other conversation's close", async () => {
      const f = await endedTurn({ status: "cancelled", borrowed: true, filesSaved: true, savedAt: -160 });
      await f.sweep();
      expect(f.looks.length).toBeGreaterThan(0);
      for (const disposition of ["stop_and_retain", "destroy", undefined] as const) await f.release(disposition);
      await f.finishTask();
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS);
      await f.sweep();
      await f.expectStoppedAndKept();
    });

    it("8: a stop the provider does not answer is not told as one, and is tried again", async () => {
      const f = await endedTurn();
      f.passTime(WARM_CLOSE_HOLD_MS);
      f.providerStops.mockRejectedValueOnce(new Error("provider unavailable"));
      await f.sweep();
      const owed = await f.leaseNow();
      expect(owed).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed", failureReason: "sandbox_stop_pending" });
      expect(owed.metadata).not.toHaveProperty("remoteExecutionTermination");
      expect(hasConfirmedSandboxStopAndRetain(owed)).toBe(false);
      f.providerStops.mockClear();
      workers(coordinator => registerEnvironmentCleanupWork(db, coordinator, { canRun: () => true,
        sweepPending: () => f.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }) }));
      await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("released");
      await f.expectStoppedAndKept();
    });

    it.each(["release", "sweep"] as const)("9: comes back by itself when it is the only other server there is, after it had come through a %s", async way => {
      const f = await endedTurn({ endedMsAgo: WARM_CLOSE_HOLD_MS - 4_000 });
      // Known to the worker only through what this server itself did: its first scan saw no ended turn.
      await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.runId));
      const coordinator = workers(() => {});
      await f.heartbeat.registerResidualRecoveryWork(coordinator, () => true).ready;
      await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, f.runId));
      if (way === "release") await f.release();
      else await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.orphanActiveLeases, JSON.stringify({ companyId: f.companyId, leaseId: f.lease.id })));
      await f.expectLeftAlone();
      await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("released");
      expect(Date.now()).toBeGreaterThanOrEqual(f.now + 4_000);
      await f.expectStoppedAndKept();
    });

    // The conversation is really held by this process, and really closed by the release.
    async function closesAtOnce(options: Parameters<typeof endedTurn>[0]) {
      const scene: { leaseNow?: () => Promise<typeof environmentLeases.$inferSelect>; closing?: typeof environmentLeases.$inferSelect } = {};
      const f = await endedTurn({ ...options, heldHere: true, note: false, closeHere: async () => { scene.closing = await scene.leaseNow?.(); } });
      scene.leaseNow = f.leaseNow;
      await f.release();
      await f.expectStoppedAndKept();
      expect(warmNativeSessionHeldOnSandbox({ environmentId: f.lease.environmentId!, providerLeaseId: f.providerLeaseId })).toBe(false);
      expect(scene.closing).toMatchObject({ status: "active", metadata: { [WARM_CLOSE_OWED_KEY]: { leaseId: f.lease.id } } });
      return { here: f.here, closing: scene.closing! };
    }

    it("10: the turn's own server, the only one there is, closes and stops at once", async () => {
      await db.delete(controllerInstances);
      await closesAtOnce({ first: "this", ranLastBy: "this" });
    });

    it.each(["up", "stopped in good order"] as const)("11: a turn handed to this server closes and stops at once, the first server being %s", async first => {
      await closesAtOnce({ first, ranLastBy: "this" });
    });

    it("11: the server that holds the conversation never waits, also when the run's row still names another one that is up", async () => {
      await closesAtOnce({ first: "up", ranLastBy: "the first" });
    });

    it("11: while it closes, the sandbox names the server that has the turn now, which keeps that server's entry in the list up", async () => {
      const { here, closing } = await closesAtOnce({ first: "stopped in good order", ranLastBy: "this" });
      expect(closing.metadata).toMatchObject({ [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: here } });
    });

    it.each(["up", "stopped in good order", "run out"] as const)("12: a turn handed to a third server: this one leaves the sandbox to it, the first server being %s", async first => {
      const f = await endedTurn({ first, ranLastBy: "a third", result: false, filesSaved: true, savedAt: -160 });
      registerControllerInstanceDb(db);
      const before = await f.leaseNow();
      await f.sweep();
      for (const disposition of ["stop_and_retain", "destroy", undefined] as const) await f.release(disposition);
      expect(await f.leaseNow()).toEqual(before);
      await f.finishTask();
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS);
      await f.sweep();
      await f.expectStoppedAndKept();
    });

    // The first server is up, holds nothing, and the lease still names it. So no proof about the first one frees the sandbox.
    it.each((["stopped in good order", "fenced", "run out"] as const).flatMap(end => (["a release", "only the sweep"] as const).map(way => [end, way] as const)))(
      "12: the server that had the turn last goes down (%s) before it left a word: the sandbox is stopped and kept all the same, after %s had waited for it", async (end, way) => {
      const f = await endedTurn({ first: "up", ranLastBy: "a third", note: false, result: false, filesSaved: true, savedAt: -160 });
      registerControllerInstanceDb(db);
      await db.update(controllerInstances).set({ leaseExpiresAt: new Date(f.now + 7_200_000) }).where(eq(controllerInstances.bootId, f.first));
      if (way === "a release") await f.release();
      await f.sweep();
      await f.expectLeftAlone();
      await db.update(controllerInstances).set(end === "fenced" ? { fencedAt: new Date() } : end === "run out" ? { leaseExpiresAt: new Date(f.now - 1_000) } : { stoppedAt: new Date() })
        .where(eq(controllerInstances.bootId, f.ranLast));
      f.passTime(way === "a release" ? 31_000 : WARM_CLOSE_HOLD_MS);
      await f.sweep();
      await f.expectStoppedAndKept();
    });

    it("12: before the third server's note, the first one's end is no reason to stop the sandbox under it", async () => {
      const f = await endedTurn({ first: "stopped in good order", ranLastBy: "a third", note: false, result: false, filesSaved: true });
      registerControllerInstanceDb(db);
      const before = await f.leaseNow();
      await f.sweep();
      expect(await f.leaseNow()).toEqual(before);
      await f.expectLeftAlone();
    });

    it.each([[8, "its release put off", {}], [8, "a note only", { putOff: false }], [8, "neither", { note: false }],
      [0, "a note only", { putOff: false }], [0, "neither", { note: false }]] as const)(
      "13: a run without an accepted result, its session unsaved, is stopped at the end of the five minutes: another server had come %i times, the first one left %s",
      async (times, _name, left) => {
      const f = await endedTurn({ result: false, filesSaved: true, ...left });
      for (let n = 0; n < times; n++) { await f.sweep(); await f.release(); }
      f.passTime(WARM_CLOSE_HOLD_MS - 1);
      await f.sweep();
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS);
      await f.sweep();
      await f.expectStoppedAndKept();
    });

    it.each(["the five minutes are over", "its server goes down"] as const)("2: a release that waited and is put off just as %s is no try, and the next look stops the sandbox", async end => {
      const f = await endedTurn({ result: false, filesSaved: true, endedMsAgo: end === "the five minutes are over" ? WARM_CLOSE_HOLD_MS - 1 : 0 });
      f.passTime(0);
      const releaseLeases = f.environmentRuntime.releaseRunLeases.bind(f.environmentRuntime);
      f.environmentRuntime.releaseRunLeases = async (...args) => {
        const released = await releaseLeases(...args);
        if (end === "the five minutes are over") f.passTime(2);
        else await db.update(controllerInstances).set({ stoppedAt: new Date() }).where(eq(controllerInstances.bootId, f.first));
        return released;
      };
      await f.release();
      expect((await f.leaseNow()).metadata).toMatchObject({ [LEASE_RELEASE_DEFERRAL_KEY]: { attempts: 1, attemptedByBootIds: [f.ranLast] } });
      await f.expectLeftAlone();
      f.passTime(31_000);
      await f.sweep();
      await f.expectStoppedAndKept();
    });

    it("8: a task finished while its server is just stopping the sandbox still gets it removed", async () => {
      const f = await endedTurn({ filesSaved: true, savedAt: 10 });
      const row = await f.leaseNow();
      let finishing: Promise<void> | undefined;
      const stopping = await db.transaction(async tx => {
        const stopped = await prepareSandboxStopAndRetain(tx as never, row as never);
        expect(stopped?.status).toBe("pending_cleanup");
        finishing = f.finishTask();
        await expect.poll(async () => {
          await tx.execute(sql`select pg_stat_clear_snapshot()`);
          const [blocked] = await tx.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
            where datname = current_database() and pg_backend_pid() = any(pg_blocking_pids(pid)) and query ilike '%update%environment_leases%'`);
          return blocked!.waiting;
        }, { timeout: 10_000 }).toBeGreaterThan(0);
        return stopped!;
      });
      await finishing;
      await settleStopOnlyCleanup(db, stopping as never, { attemptId: String(stopping.metadata!.pendingCleanupAttemptId), receipt: { providerLeaseId: f.providerLeaseId, state: "stopped" } } as never);
      workers(coordinator => registerOwnershipReconciliationWork(db, coordinator, () => true));
      await expect.poll(async () => {
        await f.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        return (await f.leaseNow()).status;
      }, { timeout: 20_000 }).toBe("expired");
      expect(f.destroys).toHaveBeenCalledOnce();
    });

    // The session in a borrowed sandbox belongs to an earlier run, and only the server that holds it can save it.
    const borrowedFrom = async (taker: "this server" | Server) => {
      const f = await endedTurn({ status: "succeeded", note: false, result: false, filesSaved: true });
      const takenBy = taker === "this server" ? f.here : await server(taker);
      await f.borrow(takenBy);
      registerControllerInstanceDb(db);
      return { f, takenBy };
    };

    it.each(["this server", "up", "stopped in good order"] as const)(
      "14: the session in a borrowed sandbox is another server's: the note names that one, the sandbox goes on naming the server that took it (%s)", async taker => {
      const { f, takenBy } = await borrowedFrom(taker);
      await f.release();
      const noted = await f.leaseNow();
      expect(noted.metadata).toMatchObject({ [WARM_CLOSE_OWED_KEY]: { borrowedCloseBootId: f.first, borrowedCloseRunId: f.runId },
        [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: takenBy } });
      for (let n = 0; n < 8; n++) {
        await f.sweep();
        for (const disposition of ["stop_and_retain", "destroy", undefined] as const) await f.release(disposition);
      }
      const waiting = (await f.leaseNow()).metadata!, putOff = waiting[LEASE_RELEASE_DEFERRAL_KEY] as { attempts: number; retryAt: string };
      expect(waiting).toMatchObject({ [WARM_CLOSE_OWED_KEY]: noted.metadata![WARM_CLOSE_OWED_KEY], [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: takenBy } });
      expect(putOff.attempts).toBe(1);
      expect(Date.parse(putOff.retryAt)).toBeLessThanOrEqual(Date.now() + 30_000);
      await f.finishTask();
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS + 1_000);
      await f.sweep();
      await f.expectStoppedAndKept();
    });

    it.each((["closed it", "said that it holds none", "stopped in good order", "was fenced"] as const).flatMap(end => (["sweep", "release"] as const).map(way => [end, way] as const)))(
      "15: the wait for that server ends once it %s, and not only after five minutes (%s)", async (end, way) => {
      const { f } = await borrowedFrom("this server");
      await f.release();
      f.passTime(31_000);
      await f[way]();
      await f.expectLeftAlone();
      f.passTime(62_000);
      if (end === "closed it") await recordWarmSessionOwnerClosed(db, { companyId: f.companyId, runId: f.runId, controllerBootId: f.first });
      else if (end === "said that it holds none") {
        const lease = await f.leaseNow();
        await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{warmCloseOwed,ownerAbsentAt}', to_jsonb(${new Date().toISOString()}::text))` })
          .where(eq(environmentLeases.id, lease.id));
      } else await db.update(controllerInstances).set(end === "was fenced" ? { fencedAt: new Date() } : { stoppedAt: new Date() }).where(eq(controllerInstances.bootId, f.first));
      await f[way]();
      await f.expectStoppedAndKept();
    });

    it("15: a server that took the sandbox and is gone does not end that wait, but the session's own server does", async () => {
      const { f } = await borrowedFrom("stopped in good order");
      await f.release();
      f.passTime(31_000);
      const settle = () => workers(coordinator => registerOwnershipReconciliationWork(db, coordinator, () => true, { onReport: report }));
      const report = vi.fn(), first = settle();
      await expect.poll(() => report.mock.calls.length, { timeout: 20_000 }).toBeGreaterThan(0);
      await first.stop();
      await f.expectLeftAlone();
      expect((await f.leaseNow()).metadata).not.toHaveProperty("sandboxStopAndRetain");
      await recordWarmSessionOwnerClosed(db, { companyId: f.companyId, runId: f.runId, controllerBootId: f.first });
      settle();
      await expect.poll(async () => (await f.leaseNow()).metadata, { timeout: 20_000 }).toHaveProperty("sandboxStopAndRetain");
      await f.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await f.expectStoppedAndKept();
    });

    it("15: a task finished during that wait: the sandbox is removed by itself once the session was saved and the sandbox stopped", async () => {
      const { f } = await borrowedFrom("this server");
      await f.release();
      await f.finishTask();
      await f.expectLeftAlone();
      // The close stamps its save on the sandbox's newest lease.
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ nativeHarnessBackup: saveStamp(f.providerLeaseId, new Date()) })}::jsonb` })
        .where(eq(environmentLeases.id, (await f.leaseNow()).id));
      await recordWarmSessionOwnerClosed(db, { companyId: f.companyId, runId: f.runId, controllerBootId: f.first });
      f.passTime(31_000);
      await f.sweep();
      await f.expectStoppedAndKept();
      cleanUp(f);
      await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("expired");
      expect((await f.leaseNow()).metadata).toMatchObject({ remoteExecutionTermination: { state: "destroyed" } });
      expect(f.destroys).toHaveBeenCalledOnce();
    });

    it.each([["has no note yet", false], ["has the other server's note", true]] as const)(
      "16: the session in a borrowed sandbox is held here: this server closes it and stops the sandbox at once, which %s", async (_name, note) => {
      const scene: { leaseNow?: () => Promise<typeof environmentLeases.$inferSelect>; closing?: typeof environmentLeases.$inferSelect } = {};
      const f = await endedTurn({ first: "this", status: "succeeded", note: false, filesSaved: true, heldHere: true,
        closeHere: async () => { scene.closing = await scene.leaseNow?.(); } });
      const takenBy = await server();
      await f.borrow(takenBy, note);
      scene.leaseNow = f.leaseNow;
      await f.release();
      await f.expectStoppedAndKept();
      expect(warmNativeSessionHeldOnSandbox({ environmentId: f.lease.environmentId!, providerLeaseId: f.providerLeaseId })).toBe(false);
      expect(scene.closing).toMatchObject({ status: "active", metadata: {
        [WARM_CLOSE_OWED_KEY]: { borrowedCloseBootId: f.here, borrowedCloseRunId: f.runId }, [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: note ? takenBy : f.here } } });
    });

    // Here the servers of the list stay up for hours, unless a case ends one.
    const staysUp = async (...bootIds: string[]) => {
      registerControllerInstanceDb(db);
      for (const bootId of bootIds) await db.update(controllerInstances).set({ leaseExpiresAt: new Date(Date.now() + 7_200_000) }).where(eq(controllerInstances.bootId, bootId));
    };
    const goesDown = (bootId: string) => db.update(controllerInstances).set({ stoppedAt: new Date() }).where(eq(controllerInstances.bootId, bootId));
    const bothSweeps = async (f: Awaited<ReturnType<typeof endedTurn>>) => {
      await f.sweep();
      await f.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    };

    describe("17: this server holds the session, and the run's row names another one", () => {
      const firstCloseFails = async (ranLastBy: "the first" | "a third") => {
        let closes = 0;
        const f = await endedTurn({ first: "up", ranLastBy, heldHere: true, note: false, result: false, filesSaved: true, endedMsAgo: WARM_CLOSE_HOLD_MS + 1_000,
          closeHere: async () => { if (++closes === 1) throw new Error("the sandbox does not answer"); } });
        await staysUp(f.first, f.ranLast);
        return { f, closes: () => closes };
      };

      it.each(["a third", "the first"] as const)("does not stop the sandbox in the same pass in which its first close failed (the row names %s)", async ranLastBy => {
        const { f } = await firstCloseFails(ranLastBy);
        await bothSweeps(f);
        await f.expectLeftAlone();
        expect((await f.leaseNow()).metadata).not.toHaveProperty("sandboxStopAndRetain");
        expect(warmNativeSessionHeldOnSandbox({ environmentId: f.lease.environmentId!, providerLeaseId: f.providerLeaseId })).toBe(true);
      });

      it.each(["a third", "the first"] as const)("closes it at the next try, and stops and keeps the sandbox then (the row names %s)", async ranLastBy => {
        const { f, closes } = await firstCloseFails(ranLastBy);
        await bothSweeps(f);
        expect(closes()).toBe(1);
        expect((await f.leaseNow()).metadata).toMatchObject({ [WARM_CLOSE_OWED_KEY]: { failedCloses: 1 }, [ENVIRONMENT_LEASE_CONTROLLER_KEY]: { bootId: f.here } });
        expect(f.looks.length).toBeGreaterThan(0);
        f.passTime(31_000);
        await bothSweeps(f);
        expect(closes()).toBe(2);
        await f.expectStoppedAndKept();
      });

      it("the ownership pass leaves the sandbox alone as well, also before any release, and a look at the end of the wait closes and stops", async () => {
        let closes = 0;
        const f = await endedTurn({ first: "stopped in good order", ranLastBy: "this", heldHere: true, note: false, result: false, filesSaved: true, closeHere: async () => { closes++; } });
        registerControllerInstanceDb(db);
        const report = vi.fn();
        const pass = workers(coordinator => registerOwnershipReconciliationWork(db, coordinator, () => true, { onReport: report }));
        await expect.poll(() => report.mock.calls.length, { timeout: 20_000 }).toBeGreaterThan(0);
        await pass.stop();
        await bothSweeps(f);
        expect(f.looks).toEqual([f.now + WARM_CLOSE_HOLD_MS]);
        await f.expectLeftAlone();
        expect(closes).toBe(0);
        f.passTime(WARM_CLOSE_HOLD_MS);
        await bothSweeps(f);
        expect(closes).toBe(1);
        await f.expectStoppedAndKept();
      });
    });

    it.each([["a third server that is up", "a third", "up"], ["a third server that is gone", "a third", "stopped in good order"], ["this server", "this", undefined]] as const)(
      "18: the server whose release marked the sandbox is still closing, and every way here waits for it, the run's row naming %s", async (_name, ranLastBy, third) => {
      const f = await endedTurn({ first: "up", ranLastBy, third, result: false, filesSaved: true });
      await staysUp(f.first);
      await bothSweeps(f);
      for (const disposition of ["stop_and_retain", "destroy", undefined] as const) await f.release(disposition);
      await f.finishTask();
      await bothSweeps(f);
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS);
      await bothSweeps(f);
      await f.expectStoppedAndKept();
    });

    // A failed turn of a Runner whose session is in no save: its sandbox can't be removed, only stopped and kept.
    const unsaved = async () => {
      const f = await endedTurn({ first: "up", ranLastBy: "a third", note: false, result: false, filesSaved: true, runnerLease: true });
      await staysUp(f.first, f.ranLast);
      return f;
    };
    const times = <T,>(count: number, value: T): T[] => Array.from({ length: count }, () => value);
    it.each([["to remove it, eight times, then to stop and keep it", [...times(8, "destroy" as const), "stop_and_retain" as const]],
      ["nothing in particular, eight times, then to stop and keep it", [...times(8, undefined), "stop_and_retain" as const]],
      ["to stop and keep it, then to remove it, eight times", ["stop_and_retain" as const, ...times(8, "destroy" as const)]],
      ["only to remove it", times(8, "destroy" as const)], ["nothing in particular", times(8, undefined)]] as const)(
      "19: after the wait the sandbox is stopped and kept, once, whatever the releases that waited had asked: %s", async (_name, asked) => {
      const f = await unsaved();
      for (const [n, disposition] of asked.entries()) {
        f.passTime(n * 31_000);
        await f.release(disposition);
      }
      await f.expectLeftAlone();
      for (const later of [1, 31_000, 95_000, 3_300_000]) {
        f.passTime(WARM_CLOSE_HOLD_MS + later);
        await bothSweeps(f);
        await f.expectStoppedAndKept();
      }
    });

    it.each([["earlier", 30_000], ["later", 3_600_000]] as const)("19: a release that waited leaves the %s hour of the two, and takes nothing back that was noted about tries", async (_which, inMs) => {
      const f = await unsaved();
      const noted = { reason: "warm_session_busy", attempts: 7, retryAt: new Date(f.now + inMs).toISOString(), failingSince: new Date(f.now).toISOString(),
        triggers: [], attemptedByBootIds: [f.ranLast, f.here], providerResourceDisposition: "destroy" };
      await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ [LEASE_RELEASE_DEFERRAL_KEY]: noted })}::jsonb` }).where(eq(environmentLeases.id, f.lease.id));
      f.passTime(0);
      await f.release("stop_and_retain");
      const { [LEASE_RELEASE_DEFERRAL_KEY]: putOff } = (await f.leaseNow()).metadata!;
      expect(putOff).toMatchObject({ attempts: 7, attemptedByBootIds: [f.ranLast, f.here], failingSince: noted.failingSince, providerResourceDisposition: "stop_and_retain",
        retryAt: new Date(f.now + Math.min(inMs, WARM_CLOSE_HOLD_MS)).toISOString() });
    });

    it("19: a release that tries to remove the sandbox after the wait, and can't, does not take back that it is to be stopped and kept", async () => {
      const f = await unsaved();
      await f.release();
      f.passTime(WARM_CLOSE_HOLD_MS);
      await f.release("destroy");
      expect((await f.leaseNow()).metadata).toMatchObject({ [LEASE_RELEASE_DEFERRAL_KEY]: { attempts: 1, providerResourceDisposition: "stop_and_retain" } });
      await f.expectLeftAlone();
      f.passTime(WARM_CLOSE_HOLD_MS + 31_000);
      await bothSweeps(f);
      await f.expectStoppedAndKept();
    });

    describe("20: the server that had the turn last goes down shortly before the wait is over, and only the sweep had looked", () => {
      it("the next look leaves a last one for the end of the wait, which stops and keeps the sandbox", async () => {
        const f = await endedTurn({ first: "up", ranLastBy: "a third", note: false, result: false, filesSaved: true, endedMsAgo: WARM_CLOSE_HOLD_MS - 35_000 });
        await staysUp(f.first, f.ranLast);
        f.passTime(0);
        await f.sweep();
        expect(f.looks).toEqual([f.now + 30_000]);
        await goesDown(f.ranLast);
        f.passTime(30_000);
        await f.sweep();
        expect(f.looks).toEqual([f.now + 35_000]);
        await f.expectLeftAlone();
        f.passTime(35_000);
        await bothSweeps(f);
        await f.expectStoppedAndKept();
      });

      it("the worker comes back by itself at the end of the wait", async () => {
        const f = await endedTurn({ first: "up", ranLastBy: "a third", third: "stopped in good order", note: false, result: false, filesSaved: true, endedMsAgo: WARM_CLOSE_HOLD_MS - 5_000 });
        await staysUp(f.first);
        const coordinator = workers(() => {});
        await f.heartbeat.registerResidualRecoveryWork(coordinator, () => true).ready;
        await f.expectLeftAlone();
        await expect.poll(async () => (await f.leaseNow()).status, { timeout: 20_000 }).toBe("released");
        expect(Date.now()).toBeGreaterThanOrEqual(f.now + 5_000);
        await f.expectStoppedAndKept();
      });
    });
  });

  it("unblocks a pending workspace selection only after a superseded retry's real files are preserved", async () => {
    const f = await seed();
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const source = await run(f.runId);
    await db.update(heartbeatRuns).set({ resultJson: null, nativePhase: "retryable_failure",
      startedAt: new Date(1), finishedAt: new Date(2) }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", attempt: 1,
      recoveryState: "resuming_session", nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, f.runId));
    await db.update(environmentLeases).set({ status: "active", leasePolicy: "ephemeral",
      releasedAt: null, cleanupStatus: null, metadata: f.lease.metadata }).where(eq(environmentLeases.id, f.lease.id));
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: source.agentId,
      issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", status: "succeeded", nativePhase: "committed",
      startedAt: new Date(3), finishedAt: new Date(4), contextSnapshot: { previousRunId: f.runId, taskRetryRequestId: randomUUID() } });
    await db.insert(executionWorkspaces).values({ id: f.issueId, companyId: f.companyId, sourceIssueId: f.issueId,
      name: "Shared files", mode: "shared_workspace", strategyType: "project_primary", cwd: f.host });
    const actor = { type: "board" as const, source: "local_implicit" as const, isInstanceAdmin: true };
    const workspaces = executionWorkspaceService(db);
    await workspaces.selectTaskWorkspace({ companyId: f.companyId, issueId: f.issueId, actor,
      selection: { kind: "existing", workspaceId: f.issueId }, expectedBindingRevision: 0, requestKey: randomUUID() });
    const admission = { companyId: f.companyId, issueId: f.issueId, actor, runId: randomUUID() };
    await expect(workspaces.applyPendingTaskWorkspaceSelection(admission)).rejects.toThrow("Previous task run still owns workspace recovery");
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "recovery", runIds: [f.runId] })).toEqual([]);
    await expect(workspaces.applyPendingTaskWorkspaceSelection(admission)).rejects.toThrow("Previous task run still owns workspace recovery");
    const [preservation] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    await recoverRetainedWorkspace({ ...f.input, actionId: preservation.id });
    expect(readSystemRecovery((await action(preservation.id)).evidence)?.state).toBe("complete");
    expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    expect(await readFile(path.join(f.host, "newer.txt"), "utf8")).toBe("newer local work\n");
    expect(await workspaces.applyPendingTaskWorkspaceSelection(admission)).toBe(true);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task).toMatchObject({ status: "blocked", assigneeAgentId: source.agentId, executionWorkspaceId: f.issueId,
      workspacePendingSelection: null, executionWorkspaceSettings: { mode: "shared_workspace" } });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(2);
    expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.companyId, f.companyId))).toHaveLength(0);
  }, 30_000);

  it.each(["HTTP Retry", "manual admission Retry", "new comment", "automatic cleanup"] as const)("repairs a retained failure through %s without admitting work before verified stop", async entry => {
    const f = await seed("native", true, "keep_running");
    const source = await run(f.runId);
    const manual = entry === "manual admission Retry";
    await db.update(heartbeatRuns).set({ resultJson: null,
      errorCode: manual ? "native_restart_recovery_blocked" : "execution_finalization_deadline_exceeded",
      ...(manual ? { processPid: 1386, nativePhase: "terminal_failure" } : {}) })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.update(environmentLeases).set({ status: "active", leasePolicy: "reuse_by_environment",
      releasedAt: null, cleanupStatus: null, metadata: f.lease.metadata }).where(eq(environmentLeases.id, f.lease.id));
    if (manual) {
      const systemRecovery = failSystemRecovery(reserveSystemRecoveryAttempt(createSystemRecovery(f.runId))!,
        new SystemRecoveryFailure("allocation_ownership_ambiguous", "user_action_required"));
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", resultId: null,
        failureCode: "native_restart_recovery_blocked", failureDetail: { recoveryMode: "exact_checkpoint_resume", systemRecovery } })
        .where(eq(nativeRunFinalizations.runId, f.runId));
      await db.update(issues).set({ executionRunId: f.runId, checkoutRunId: f.runId }).where(eq(issues.id, f.issueId));
      await db.update(issueRecoveryActions).set({ status: "active", outcome: "blocked", cause: "native_restart_recovery_blocked",
        fingerprint: `native-restart:${f.runId}`, returnOwnerAgentId: source.agentId, wakePolicy: null, maxAttempts: 3,
        evidence: { runId: f.runId, automaticAdmissionExhausted: true, executorStopEvidence: "unverified",
          providerPid: 1386, checkpointPreserved: true },
        nextAction: "Automatic admission checks exhausted; original executor stop and state remain unverified" })
        .where(eq(issueRecoveryActions.id, f.actionId));
    } else {
      await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked",
        cause: "execution_finalization_deadline_exceeded", evidence: { runId: f.runId, providerOwnership: "unverified",
          automaticRecovery: { replay: "blocked", actionOutcome: "unknown" } } }).where(eq(issueRecoveryActions.id, f.actionId));
    }
    // Leave admission observable without substituting a fake model turn.
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: source.agentId, status: "running" });
    await holdAgentStarts(db, source.agentId);
    let releaseStop!: () => void;
    const stopped = new Promise<void>(resolve => { releaseStop = resolve; });
    f.runtime.retryPendingSandboxTeardown.mockImplementation(async () => {
      await stopped;
      return { providerLeaseId: f.providerLeaseId, state: "stopped" };
    });
    const errors = vi.fn(), heartbeat = heartbeatService(db, { environmentRuntime: f.environmentRuntime });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: errors });
    const worker = registerWorkspaceRecoveryWork(db, coordinator, f.environmentRuntime, heartbeat.resumeRemoteStopComments);
    const successors = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    try {
      await worker.ready;
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board" }; next(); });
      app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      let requestId: string | undefined;
      let commentId: string | undefined;
      if (manual) expect((await request(app).get(`/api/issues/${f.issueId}`).expect(200)).body.interruption)
        .toMatchObject({ state: "failed", canRetry: true, observedRunId: f.runId });
      if (entry === "HTTP Retry" || manual) {
        const body = { idempotencyKey: randomUUID(), observedRunId: f.runId };
        const retry = await request(app).post(`/api/issues/${f.issueId}/retry`).send(body).expect(202);
        requestId = retry.body.requestId;
        expect((await request(app).post(`/api/issues/${f.issueId}/retry`).send(body).expect(202)).body.requestId).toBe(requestId);
      } else if (entry === "new comment") {
        const response = await request(app).post(`/api/issues/${f.issueId}/comments`)
          .send({ body: "Is this fixed?" }).expect(201);
        commentId = response.body.id;
        expect(await successors()).toHaveLength(0);
      } else {
        const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
          authorType: "user", authorUserId: "board", body: "Is this fixed?" }).returning();
        commentId = comment.id;
        const wake = { source: "automation" as const, triggerDetail: "system" as const,
          reason: "issue_reopened_via_comment", requestedByActorType: "user" as const, requestedByActorId: "board",
          payload: { issueId: f.issueId, commentId: comment.id, mutation: "comment" },
          contextSnapshot: { source: "issue.comment.reopen", issueId: f.issueId, wakeCommentId: comment.id },
        };
        await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: source.agentId,
          source: wake.source, triggerDetail: wake.triggerDetail, reason: wake.reason,
          requestedByActorType: "user", requestedByActorId: "board", status: "deferred_issue_execution",
          payload: { ...wake.payload, _paperclipWakeContext: { ...wake.contextSnapshot, wakeReason: wake.reason,
            wakeSource: wake.source, wakeTriggerDetail: wake.triggerDetail, wakeCommentIds: [comment.id] } },
        });
        expect(await successors()).toHaveLength(0);
        if (entry === "automatic cleanup") await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0 });
      }
      await expect.poll(() => f.runtime.retryPendingSandboxTeardown.mock.calls.length, { timeout: 20_000 }).toBe(1);
      if (!manual) {
        if (requestId) await heartbeat.resumeTaskRetry(f.companyId, requestId);
        else await heartbeat.resumeQueuedRuns();
      }
      expect(await successors()).toHaveLength(0);
      expect(await hasVerifiedWorkspaceRepair(db, await run(f.runId))).toBe(false);
      expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id)))[0].metadata)
        .not.toHaveProperty("remoteExecutionTermination");
      if (manual) expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0])
        .toMatchObject({ executionRunId: f.runId, checkoutRunId: f.runId });
      await expect(readFile(path.join(f.host, "saved.txt"), "utf8")).rejects.toMatchObject({ code: "ENOENT" });
      releaseStop();
      await expect.poll(async () => (await successors()).length, { timeout: 20_000 }).toBe(1);
      const [successor] = await successors();
      if (commentId) expect(successor.contextSnapshot?.wakeCommentIds).toContain(commentId);
      expect(await hasVerifiedWorkspaceRepair(db, await run(f.runId))).toBe(true);
      expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
      expect(await readFile(path.join(f.host, "newer.txt"), "utf8")).toBe("newer local work\n");
      if (requestId) expect(await readFreshWorkspaceReadiness(db, successor)).toMatchObject({ mode: "resume_preserved_workspace" });
      else expect(successor.contextSnapshot?.previousRunId).toBe(f.runId);
      await Promise.all([requestId ? heartbeat.resumeTaskRetry(f.companyId, requestId) : heartbeat.resumeQueuedRuns(),
        heartbeat.resumeRemoteStopComments(await run(f.runId))]);
      expect(await successors()).toHaveLength(1);
      expect(f.runtime.resumeRunLease).toHaveBeenCalledOnce();
      expect((await run(f.runId)).status).toBe("failed");
      const reloaded = await request(app).get(`/api/issues/${f.issueId}/recovery-actions`).expect(200);
      expect(reloaded.body.active).toBeNull();
      const records = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect(records.some(record => readSystemRecovery(record.evidence)?.state === "complete")).toBe(true);
      expect(errors).not.toHaveBeenCalled();
    } finally { releaseStop(); await coordinator.stop(); await worker.stop(); }
  }, 40_000);

  it("wakes physical preservation from HTTP Retry before passive history without replaying the provider", async () => {
    for (let index = 0; index < 5; index++) {
      const old = await seed();
      await recoverRetainedWorkspace(old.input);
      await db.update(issueRecoveryActions).set({
        id: `00000000-000${index}-4000-8000-${randomUUID().slice(-12)}`,
      }).where(eq(issueRecoveryActions.id, old.actionId));
    }
    const f = await seed();
    await adoptSystemRecovery(db, f);
    const before = await action(f.actionId);
    const exhausted = failSystemRecovery(readSystemRecovery(before.evidence)!,
      new SystemRecoveryFailure("source_binding_invalid", "service_required"));
    await db.update(issueRecoveryActions).set({ cause: "native_workspace_sync_out_retry_exhausted",
      evidence: { ...before.evidence, systemRecovery: exhausted } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    const errors = vi.fn();
    const competingCleanup = await retainedWorkspaceCandidates(db, undefined, false, true);
    expect(competingCleanup).toHaveLength(5);
    expect(competingCleanup.every(row => row.action.id.startsWith("00000000"))).toBe(true);
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: errors });
    const recovered = vi.fn(async () => {});
    const worker = registerWorkspaceRecoveryWork(db, coordinator, f.environmentRuntime, recovered);
    try {
      await worker.ready;
      await db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, f.companyId));
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board" }; next(); });
      app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      const body = { idempotencyKey: randomUUID(), observedRunId: f.runId };
      const retry = await request(app).post(`/api/issues/${f.issueId}/retry`).send(body).expect(202);
      const repeated = await request(app).post(`/api/issues/${f.issueId}/retry`).send(body).expect(202);
      const coalesced = await request(app).post(`/api/issues/${f.issueId}/retry`)
        .send({ ...body, idempotencyKey: randomUUID() }).expect(202);
      expect(repeated.body.requestId).toBe(retry.body.requestId);
      expect(coalesced.body.requestId).toBe(retry.body.requestId);
      await expect.poll(async () => readSystemRecovery((await action(f.actionId)).evidence)?.state,
        { timeout: 20_000 }).toBe("complete");
      expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
      expect(f.runtime.resumeRunLease.mock.calls.filter(([input]) => input.lease.id === f.lease.id)).toHaveLength(1);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(1);
      expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.companyId, f.companyId))).toHaveLength(0);
      const reloaded = await request(app).get(`/api/issues/${f.issueId}/recovery-actions`).expect(200);
      expect(JSON.stringify(reloaded.body)).toContain('"state":"complete"');
      expect(errors).not.toHaveBeenCalled();
    } finally { await coordinator.stop(); await worker.stop(); }
  }, 60_000);

  it("hands an exhausted system export repair to the board instead of leaving it system-owned", async () => {
    // Regression: the bounded export budget ran out, but the action stayed active and
    // system-owned for hours. The board saw no owner, and replies started nothing.
    const f = await seed();
    await adoptSystemRecovery(db, f);
    const before = await action(f.actionId);
    const adopted = readSystemRecovery(before.evidence)!;
    const now = Date.now();
    await db.update(issueRecoveryActions).set({ cause: "native_workspace_sync_out_retry_exhausted",
      nextAction: "Finalization retry budget exhausted. Retry workspace export and merge from the retained sandbox; do not submit another provider turn.",
      evidence: { ...before.evidence, systemRecovery: { ...adopted, revision: adopted.revision + 1, phase: "preserve_files",
        state: "scheduled", attempts: 6, retriesUsed: 5, firstFailureAt: now - 3_600_000, deadlineAt: now - 1_000, nextAttemptAt: null,
        failure: { code: "export_interrupted", retryClass: "retry_transient", evidenceFingerprint: "f".repeat(64) } } } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await recoverRetainedWorkspace(f.input);
    const exhausted = await action(f.actionId);
    expect(readSystemRecovery(exhausted.evidence)?.state).toBe("exhausted");
    expect(exhausted).toMatchObject({ status: "active", ownerType: "board" });
    expect(exhausted.nextAction).toMatch(/after 6 tries/);
    expect(exhausted.nextAction).not.toContain("export_interrupted");
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    expect(blocker?.workspaceRecovery).toMatchObject({ status: "blocked", canRetry: true });
    expect(blocker?.nextAction).toMatch(/Retry to try again/);
    expect(blocker?.nextAction).not.toMatch(/send a (new )?message/i);
    // Nothing physical or provider-facing ran after the budget was spent.
    expect(f.runtime.resumeRunLease).not.toHaveBeenCalled();
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(1);
    // The board's Retry starts one new bounded system generation.
    await requestWorkspaceRecovery({ ...f.input, idempotencyKey: randomUUID(), actorId: "board" });
    const retried = await action(f.actionId);
    expect(retried.ownerType).toBe("system");
    expect(readSystemRecovery(retried.evidence)).toMatchObject({ state: "scheduled", attempts: 0 });
  }, 30_000);

  it("hands a repair that was already exhausted and system-owned to the board without another attempt", async () => {
    const f = await seed();
    await adoptSystemRecovery(db, f);
    const before = await action(f.actionId);
    const spent = failSystemRecovery({ ...readSystemRecovery(before.evidence)!, attempts: 6, retriesUsed: 5 },
      new SystemRecoveryFailure("export_interrupted", "retry_transient"));
    expect(spent.state).toBe("exhausted");
    await db.update(issueRecoveryActions).set({ cause: "native_workspace_sync_out_retry_exhausted", ownerType: "system",
      evidence: { ...before.evidence, systemRecovery: spent,
        workspaceRecovery: { ...readWorkspaceRecovery(before.evidence)!, status: "blocked", attempt: 6, retryable: true } } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await recoverRetainedWorkspace(f.input);
    const handed = await action(f.actionId);
    expect(handed).toMatchObject({ status: "active", ownerType: "board" });
    expect(readSystemRecovery(handed.evidence)).toEqual(spent);
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.nextAction).toMatch(/Retry to try again/);
    expect(f.runtime.resumeRunLease).not.toHaveBeenCalled();
    // Repeat sweeps are idempotent and still grant no attempt.
    await recoverRetainedWorkspace(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)).toEqual(spent);
  }, 30_000);

  it("reconstructs a resolved files-only preservation obligation at startup without replay", async () => {
    const f = await seed("legacy");
    await adoptSystemRecovery(db, f);
    const before = await action(f.actionId);
    const automaticRecovery = { policy: "preserve_without_replay_v1", runId: f.runId, replay: "blocked" };
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked",
      evidence: { ...before.evidence, automaticRecovery } }).where(eq(issueRecoveryActions.id, f.actionId));
    const errors = vi.fn();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, canReconcile: () => true, onError: errors });
    const worker = registerWorkspaceRecoveryWork(db, coordinator, f.environmentRuntime, async () => {});
    try {
      await worker.ready;
      await expect.poll(async () => readSystemRecovery((await action(f.actionId)).evidence)?.state,
        { timeout: 20_000 }).toBe("complete");
      expect((await action(f.actionId)).evidence.automaticRecovery).toEqual(automaticRecovery);
      expect(f.runtime.resumeRunLease.mock.calls.filter(([input]) => input.lease.id === f.lease.id)).toHaveLength(1);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(1);
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).toHaveLength(0);
      expect(errors).not.toHaveBeenCalled();
    } finally { await coordinator.stop(); await worker.stop(); }
  }, 30_000);

  it("fills a free export slot across the candidate cursor while another export is held and joins both at shutdown", async () => {
    const orderedSeed = async (position: number) => {
      const fixture = await seed();
      const id = `00000002-000${position}-4000-8000-${randomUUID().slice(-12)}` as const;
      await db.update(issueRecoveryActions).set({ id }).where(eq(issueRecoveryActions.id, fixture.actionId));
      fixture.actionId = id; fixture.input.actionId = id;
      return fixture;
    };
    const held = await orderedSeed(2);
    const fixtures = [held];
    const runtimeFor = (runId: string) => fixtures.find(fixture => fixture.runId === runId)!.environmentRuntime;
    const runtime = { ...held.environmentRuntime,
      resumeWorkspaceRecoveryLease: (input: Parameters<typeof held.environmentRuntime.resumeWorkspaceRecoveryLease>[0]) =>
        runtimeFor(input.source.runId).resumeWorkspaceRecoveryLease(input),
      retryPendingSandboxTeardown: (input: Parameters<typeof held.environmentRuntime.retryPendingSandboxTeardown>[0]) =>
        runtimeFor(input.lease.heartbeatRunId!).retryPendingSandboxTeardown(input),
    };
    let active = 0, maximum = 0, release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const countExport = (fixture: typeof held, pause = false) => {
      const resume = fixture.runtime.resumeRunLease.getMockImplementation()!;
      fixture.runtime.resumeRunLease.mockImplementation(async input => {
        active += 1; maximum = Math.max(maximum, active);
        try { if (pause) await gate; return await resume(input); } finally { active -= 1; }
      });
    };
    countExport(held, true);
    const errors = vi.fn();
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: errors });
    const worker = registerWorkspaceRecoveryWork(db, coordinator, runtime, async () => {});
    try {
      await expect.poll(() => held.runtime.resumeRunLease.mock.calls.length, { timeout: 20_000 }).toBe(1);
      // Start the middle candidate only after the highest candidate occupies
      // one slot. The next producer then sorts before that saved cursor.
      const fast = await orderedSeed(1); fixtures.push(fast); countExport(fast);
      await requestTaskRetry({ db, companyId: fast.companyId, issueId: fast.issueId, actorId: "board",
        observedRunId: fast.runId, idempotencyKey: randomUUID() });
      await expect.poll(async () => readSystemRecovery((await action(fast.actionId)).evidence)?.state,
        { timeout: 20_000 }).toBe("complete");
      const third = await orderedSeed(0); fixtures.push(third); countExport(third);
      await requestTaskRetry({ db, companyId: third.companyId, issueId: third.issueId, actorId: "board",
        observedRunId: third.runId, idempotencyKey: randomUUID() });
      await expect.poll(async () => readSystemRecovery((await action(third.actionId)).evidence)?.state,
        { timeout: 20_000 }).toBe("complete");
      expect(readSystemRecovery((await action(held.actionId)).evidence)?.state).toBe("running");
      expect(maximum).toBeLessThanOrEqual(2);
      expect(await readFile(path.join(third.host, "saved.txt"), "utf8")).toBe("finished work\n");
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, third.companyId))).toHaveLength(1);
      let stopped = false;
      const stopping = Promise.all([coordinator.stop(), worker.stop()]).then(() => { stopped = true; });
      await Promise.resolve(); expect(stopped).toBe(false);
      release(); await stopping;
      expect(readSystemRecovery((await action(held.actionId)).evidence)?.state).toBe("complete");
      expect(errors).not.toHaveBeenCalled();
    } finally { release(); await coordinator.stop(); await worker.stop(); }
  }, 60_000);

  it("rotates past due sources whose physical locks belong to other workers", async () => {
    const blocked = [await seed(), await seed()], available = await seed();
    for (const [index, fixture] of [...blocked, available].entries()) {
      await adoptSystemRecovery(db, fixture);
      const id = `00000001-000${index}-4000-8000-${randomUUID().slice(-12)}` as const;
      await db.update(issueRecoveryActions).set({ id }).where(eq(issueRecoveryActions.id, fixture.actionId));
      fixture.actionId = id; fixture.input.actionId = id;
    }
    let unlock!: () => void;
    const gate = new Promise<void>(resolve => { unlock = resolve; });
    const held = blocked.map(fixture => {
      let ready!: () => void;
      const acquired = new Promise<void>(resolve => { ready = resolve; });
      const lock = db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${nativeWorkspaceFinalizationLockKey(fixture.companyId, fixture.runId)}, 0))`);
        ready(); await gate;
      });
      return { acquired, lock };
    });
    try {
      await Promise.all(held.map(item => item.acquired));
      await Promise.all(await reconcileRetainedWorkspaces(db, available.environmentRuntime, async () => {}, true) ?? []);
      expect(blocked.every(fixture => fixture.runtime.resumeRunLease.mock.calls.length === 0)).toBe(true);
      await Promise.all(await reconcileRetainedWorkspaces(db, available.environmentRuntime, async () => {}, true) ?? []);
      expect(readSystemRecovery((await action(available.actionId)).evidence)?.state).toBe("complete");
      expect(await readFile(path.join(available.host, "saved.txt"), "utf8")).toBe("finished work\n");
      expect(blocked.every(fixture => fixture.runtime.resumeRunLease.mock.calls.length === 0)).toBe(true);
    } finally { unlock(); await Promise.all(held.map(item => item.lock)); }
  }, 30_000);

  it("coalesces Retry while preservation owns its physical operation", async () => {
    const f = await seed();
    await adoptSystemRecovery(db, f);
    const resume = f.runtime.resumeRunLease.getMockImplementation()!;
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    f.runtime.resumeRunLease.mockImplementation(async input => { await gate; return resume(input); });
    const preserving = recoverRetainedWorkspace(f.input);
    let requestId: string | null | undefined;
    try {
      await expect.poll(() => f.runtime.resumeRunLease.mock.calls.length).toBe(1);
      const request = { db, companyId: f.companyId, issueId: f.issueId, actorId: "board",
        idempotencyKey: randomUUID(), observedRunId: f.runId };
      const first = await requestTaskRetry(request);
      requestId = first.requestId;
      const second = await requestTaskRetry({ ...request, idempotencyKey: randomUUID() });
      expect(second.requestId).toBe(first.requestId);
    } finally { release(); await preserving; }
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.state).toBe("complete");
    expect(readSystemRecovery((await action(f.actionId)).evidence)?.intentId).toBe(requestId);
    expect(f.runtime.resumeRunLease.mock.calls.filter(([input]) => input.lease.id === f.lease.id)).toHaveLength(1);
    expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(1);
  }, 30_000);

  it("adopts only the exact historical infrastructure notice, preserving prose and user-action notices", async () => {
    const f = await seed("legacy", false);
    const metadata = { version: 1 as const, sourceRunId: f.runId,
      sections: [{ rows: [{ type: "key_value" as const, label: "Recovery action", value: f.actionId }] }] };
    const base = { companyId: f.companyId, issueId: f.issueId, body: "Original technical history",
      authorType: "system" as const, presentation: { kind: "system_notice" as const, tone: "danger" as const,
        title: "Recovery needs attention", detailsDefaultOpen: false }, metadata };
    const comments = await db.insert(issueComments).values([
      base,
      { ...base, authorType: "user", authorUserId: "board" },
      { ...base, metadata: { ...metadata, sourceRunId: randomUUID() } },
      { ...base, metadata: { ...metadata, recoveryResponsibility: "user" as const } },
    ]).returning();
    await adoptSystemRecovery(db, f);
    await adoptSystemRecovery(db, f);
    const rows = await db.select().from(issueComments).where(eq(issueComments.companyId, f.companyId));
    expect(rows.find(row => row.id === comments[0].id)?.metadata?.recoveryResponsibility).toBe("system");
    for (const original of comments.slice(1)) {
      expect(rows.find(row => row.id === original.id)?.metadata).toEqual(original.metadata);
    }
    expect(rows.every(row => row.body === base.body)).toBe(true);
  });

  it("ends recovery at the first unfinished Git operation failure and applies the accepted result on Retry once resolved", async () => {
    const gitOpError = "remote_workspace_archive_git_operation_in_progress: finish or abort the Git operation before saving the workspace";
    const f = await acceptedRemoteExport();
    const target = targets.get(f.lease.id)!, syncOut = target.runner!.syncOut!;
    const gitState = { inProgress: true, saves: 0 };
    target.runner!.syncOut = async operations => {
      gitState.saves++;
      if (gitState.inProgress) throw new Error(gitOpError);
      return syncOut(operations);
    };
    const workspaceBefore = (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId)))[0];
    await recoverRetainedWorkspace(f.input);
    await recoverRetainedWorkspace(f.input);
    const failed = readSystemRecovery((await action(f.actionId)).evidence);
    expect(failed).toMatchObject({
      state: "exhausted",
      nextAttemptAt: null,
      attempts: 1,
      failure: {
        code: "export_interrupted",
        retryClass: "user_action_required",
        cause: { label: "git_operation_in_progress", code: null, status: null },
      },
    });
    const savesAtFailure = gitState.saves;
    expect(savesAtFailure).toBeGreaterThan(0);

    // No further automatic retries while resting for user action.
    await recoverRetainedWorkspace(f.input);
    expect(gitState.saves).toBe(savesAtFailure);

    const handedOff = await action(f.actionId);
    expect(handedOff).toMatchObject({ status: "active", ownerType: "board" });
    expect(handedOff.nextAction).toMatch(/Git operation/);
    expect(handedOff.nextAction).toMatch(/Retry/);

    // Saved snapshot and unsaved sandbox files remain intact.
    const workspaceAfter = (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId)))[0];
    expect(readRemoteWorkspaceAuthority(workspaceAfter.metadata)?.snapshotId)
      .toBe(readRemoteWorkspaceAuthority(workspaceBefore.metadata)?.snapshotId ?? null);
    expect(await readFile(path.join(f.remote, "saved.txt"), "utf8")).toBe("finished work\n");

    const issue = (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0];
    expect(await taskInterruptionPresentation(db, issue)).toMatchObject({ canRetry: true, observedRunId: f.runId });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({
      runId: f.runId,
      workspaceRecovery: { canRetry: true },
    });

    const retry = async () => (await request(receiptOnlyRecoveryApp()).post(`/api/issues/${f.issueId}/retry`)
      .send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202)).body as { requestId: string; accepted: boolean; observedRunId: string };
    const runIds = async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.companyId, f.companyId))).map(row => row.id).sort();
    const runsBefore = await runIds();

    // Retry while the Git operation is still open rests again immediately without starting a new run.
    const stillOpen = await retry();
    await recoverRunHolds(f.input);
    await heartbeatService(db).resumeTaskRetry(f.companyId, stillOpen.requestId);
    expect(readSystemRecovery((await action(f.actionId)).evidence)).toMatchObject({
      state: "exhausted",
      attempts: 1,
      failure: { retryClass: "user_action_required", cause: { label: "git_operation_in_progress", code: null, status: null } },
    });
    expect(await runIds()).toEqual(runsBefore);

    // Once the Git operation is resolved, Retry saves the workspace and applies the accepted result without a new turn.
    gitState.inProgress = false;
    const resolved = await retry();
    await recoverRunHolds(f.input);
    expect(readWorkspaceRecovery((await action(f.actionId)).evidence)?.status).toBe("recovered");
    await heartbeatService(db).resumeTaskRetry(f.companyId, resolved.requestId);
    expect(await runIds()).toEqual(runsBefore);
    const [finalizer] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect(finalizer).toMatchObject({ phase: "workspace_finalizing", resultId: f.resultId });
    await finalizeNativeRun({ db, runId: f.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0])
      .toMatchObject({ status: "done", executionRunId: null, checkoutRunId: null });
    expect((await run(f.runId)).status).toBe("succeeded");
  }, 60_000);

});

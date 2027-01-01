// Fork-only: a warm owner whose idle close fails because its ownership moved to a successor is retried on the capped
// backoff, and no retry stops the successor's Runner, changes the successor or deletes or rewrites a stored record.
// An owner whose close fails for a while and then succeeds is closed. The harness is the one of
// native-warm-successor-runner-release: the ownership fence needs a remote owner with a controller checkpoint, so the
// provider transport is a fake. The owner's Runner path is the real runnerd binary, so the cases run only where it is
// built.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, vi } from "vitest";
import { completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations,
  nativeRunnerCheckpoints } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { defaultCapabilityRunnerdBinary, DurablePrpControlPlane } from "../../vendor/paperclip-runner/index.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";

type ProviderTransport = ReturnType<NonNullable<NonNullable<Parameters<typeof import("../../vendor/paperclip-runner/index.js").createNativeSessionBackend>[1]>["codexTransportFactory"]>>;
const { FakeCodexTransport } = await import(new URL("../../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.ts", import.meta.url).href) as { FakeCodexTransport: new () => ProviderTransport };
const { runnerdRecoveryInternals } = await import(new URL("../../../../packages/paperclip-runner/src/live/runnerd-codex-transport.ts", import.meta.url).href) as {
  runnerdRecoveryInternals: { releaseRunnerProcessOwnership(input: { runnerSettled: boolean; checkpoint: typeof state.checkpoint;
    release: () => Promise<void>; forceKill: () => Promise<void> }): Promise<void> };
};

const state = vi.hoisted(() => ({ execute: vi.fn(), checkpoint: null as null | ((settlement: "settled" | "unsettled") => Promise<void>), storage: null as unknown, transport: null as unknown }));
vi.mock("./native-harness-backup-storage.js", async original => ({
  ...await original<typeof import("./native-harness-backup-storage.js")>(),
  durableNativeHarnessStorage: () => state.storage,
}));
vi.mock("./native-runner-execution-driver.js", async original => {
  const actual = await original<typeof import("./native-runner-execution-driver.js")>();
  return { ...actual, createNativeRunnerExecutionDriver: (input: Parameters<typeof actual.createNativeRunnerExecutionDriver>[0]) => {
    if (input.checkpoint) state.checkpoint = input.checkpoint as typeof state.checkpoint;
    return actual.createNativeRunnerExecutionDriver(input);
  } };
});
vi.mock("../../vendor/paperclip-runner/index.js", async original => {
  const actual = await original<typeof import("../../vendor/paperclip-runner/index.js")>();
  return { ...actual, executeNativeSession: state.execute,
    createNativeSessionBackend: (input: Parameters<typeof actual.createNativeSessionBackend>[0], options: Parameters<typeof actual.createNativeSessionBackend>[1]) => {
      options?.codexTransportFactory?.();
      return actual.createNativeSessionBackend(input, { ...options, codexTransportFactory: () => state.transport as ProviderTransport });
    } };
});
import { WARM_IDLE_CLOSE_MAX_RETRIES, closeIdleWarmNativeSessionsForRestart, closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession,
  readNativeSessionIdleWork, warmIdleCloseRetryTiming } from "./native-session-executor.js";
import { RemoteRunnerRecoveryError } from "./remote-runner-recovery-diagnostics.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { assertNativeRunnerCheckpointOwner, registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { readStoredTaskRecords, warmCloseFailureEvents, withoutWarmCloseFailureRecords } from "./native-warm-stored-records.fork.test-support.js";

type Successor = "none" | "own_runner" | "owner_clock_ahead" | "own_runner_resumed" | "own_runner_reconciled" | "other_sandbox" | "start_requested_only" | "inherited_events" | "events_before_owner_finished";

describeEmbeddedPostgres("idle warm owner whose ownership moved to a successor", () => {
  const environment = nativeRestartFixture();
  let root: string;
  beforeAll(async () => { root = await mkdtemp(join(tmpdir(), "warm-successor-runner-")); });
  afterAll(async () => { state.storage = null; await rm(root, { recursive: true, force: true }); });

  async function idleOwnerSupersededBySuccessor(label: string, successorKind: Successor, idleTimeoutMs: number,
    options: { transientCloseFailures?: number; lastingCloseFailure?: Error; successorLater?: boolean; silentOwner?: boolean } = {}) {
    const fixture = await environment.seedRun(label);
    const { companyId, agentId } = environment.current;
    const [contract] = await fixture.db.select().from(completionContracts).where(and(
      eq(completionContracts.companyId, companyId), eq(completionContracts.issueId, fixture.issueId)));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId, issueId: fixture.issueId, runId: fixture.runId, executionWorkspaceId: randomUUID() },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: "WARM-2", title: "Idle warm owner", description: null, prompt: "Finish and stay warm.", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: fixture.native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    state.storage = createStorageService(createLocalDiskStorageProvider(join(root, "objects")));
    const transport = new FakeCodexTransport();
    const request = transport.request.bind(transport);
    transport.request = async (method, params) => {
      const response = await request(method, params);
      return method === "thread/start" || method === "thread/resume"
        ? { ...response, cwd: root, thread: { ...response.thread as Record<string, unknown>, cwd: root } }
        : response;
    };
    state.transport = transport;
    const closeFailures: string[] = [];
    // release() gives up only this controller's control route. forceKill() is the close's own process
    // containment, which the real transport fences by ownership; the fake records each call.
    const routeRelease = vi.fn(async () => {}), runnerForceKill = vi.fn(async () => {});
    let transientCloseFailures = options.transientCloseFailures ?? 0;
    let closeSettles = false;
    let completedCloses = 0;
    transport.close = async () => {
      if (closeSettles) return;
      if (options.lastingCloseFailure) {
        closeFailures.push(String(options.lastingCloseFailure));
        throw options.lastingCloseFailure;
      }
      if (transientCloseFailures > 0) {
        transientCloseFailures -= 1;
        closeFailures.push("Error: injected transient close failure");
        throw new Error("injected transient close failure");
      }
      try {
        await runnerdRecoveryInternals.releaseRunnerProcessOwnership({ runnerSettled: false,
          checkpoint: state.checkpoint, release: routeRelease, forceKill: runnerForceKill });
        completedCloses++;
      } catch (error) { closeFailures.push(String(error)); throw error; }
    };
    const sandboxCommands: string[] = [];
    let ownerFinished = false;
    state.execute.mockReset().mockImplementation(async options => {
      const session = await options.backend.openSession({ identity: { companyId, agentId, issueId: fixture.issueId,
        runId: fixture.runId, sessionId: execution.session.normalizedSessionId }, workingDirectory: root });
      await options.onSession(session);
      await options.controlPlane.openRun({ identity: { companyId, agentId, issueId: fixture.issueId, runId: fixture.runId,
        sessionId: execution.session.normalizedSessionId }, backendKind: "mock", sourceInstanceId: fixture.native.runnerInstanceId });
      const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT,
        completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: execution.completionContract.contract.revision } };
      await options.controlPlane.completeRun({ result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: fixture.native.turnId });
      return { result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: fixture.native.turnId, normalizedSessionId: execution.session.normalizedSessionId,
        providerSessionId: "owner-session", driverKind: "codex_app_server", driverVersion: "fixture", nativeEventCount: 0, highestContiguousSourceSeq: 0, usage: null };
    });
    const environmentId = randomUUID();
    const providerLeaseId = randomUUID();
    await fixture.db.insert(environments).values({ id: environmentId, name: `Sandbox ${label}`, driver: "sandbox" });
    await fixture.db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution } })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, fixture.runId)));
    const owner = await executePaperclipNativeSession({ db: fixture.db, execution, runnerInstanceId: fixture.native.runnerInstanceId,
      useRunnerd: true, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteCodexPath: defaultCapabilityRunnerdBinary(),
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: root, environmentId,
        leaseId: randomUUID(), providerKey: "fixture", effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
        runner: { execute: async (command: { command?: string; args?: string[] }) => {
          if (ownerFinished) sandboxCommands.push([command.command, ...(command.args ?? [])].join(" "));
          return command.args?.[1] === "uname -s; uname -m"
          ? { exitCode: 0, timedOut: false, stdout: `${process.platform === "darwin" ? "Darwin" : "Linux"}\n${process.arch === "arm64" ? "arm64" : "x86_64"}\n`, stderr: "" }
          : command.args?.[2] === "paperclip-runner-port-holders"
            ? { exitCode: 0, timedOut: false, stdout: `END\t0\t${createHash("sha256").digest("hex")}\n`, stderr: "" }
            : { exitCode: 1, timedOut: false, stdout: "", stderr: "" };
        }, syncIn: async () => {} } } as never,
      instructionWorkingCopy: { runId: fixture.runId, root, checkpointWarm: async () => true, collectStopped: async () => {}, hasChanges: async () => false },
    });
    expect(owner.exitCode).toBe(0);
    expect(readNativeSessionIdleWork()).toBe("present");
    ownerFinished = true;
    if (!options.silentOwner) await fixture.db.insert(heartbeatRunEvents).values({ companyId, runId: fixture.runId, agentId, seq: 1_000_000, eventType: "turn.completed",
      sourceInstanceId: fixture.native.runnerInstanceId, sourceEventId: `owner-terminal-${fixture.runId}`, sourceSeq: 1_000_000 });
    // The higher sequence has an earlier transaction timestamp, before the successor's launch.
    if (successorKind === "events_before_owner_finished") await fixture.db.insert(heartbeatRunEvents).values({
      companyId, runId: fixture.runId, agentId, seq: 1_000_001, eventType: "session.closed", createdAt: new Date(Date.now() - 120_000),
      sourceInstanceId: fixture.native.runnerInstanceId, sourceEventId: `owner-close-${fixture.runId}`, sourceSeq: 1_000_001 });
    const ownerFinishedAt = new Date(Date.now() + (successorKind === "owner_clock_ahead" ? 10 * 60_000 : -1_000));
    await fixture.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: ownerFinishedAt })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, fixture.runId)));
    const [finalized] = await fixture.db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
      .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, fixture.runId))).returning();
    expect(finalized.resultId).not.toBeNull();
    const successorRunId = randomUUID(), successorRunner = randomUUID();
    if (successorKind !== "none" && !options.successorLater) await insertSuccessor();
    async function insertSuccessor() {
    await fixture.db.insert(heartbeatRuns).values({ id: successorRunId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: fixture.issueId, invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId: fixture.issueId },
      runnerInstanceId: successorRunner, startedAt: new Date() });
    await fixture.db.update(issues).set({ executionRunId: successorRunId })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, fixture.issueId)));
    await fixture.db.insert(nativeRunFinalizations).values({ runId: successorRunId, companyId, issueId: fixture.issueId, phase: "observed",
      controllerBootId: randomUUID() });
    await fixture.db.insert(environmentLeases).values({ companyId, environmentId, issueId: fixture.issueId, heartbeatRunId: successorRunId,
      status: "active", leasePolicy: "reuse_by_environment", provider: "fixture",
      providerLeaseId: successorKind === "other_sandbox" ? randomUUID() : providerLeaseId });
    const eventAt = successorKind === "events_before_owner_finished" ? new Date(Date.now() - 60_000) : undefined;
    await fixture.db.insert(heartbeatRunEvents).values([
      { companyId, runId: successorRunId, agentId, seq: 1, createdAt: eventAt,
        eventType: successorKind === "start_requested_only" ? PROCESS_START_REQUESTED : PROCESS_IDENTITY_RECORDED,
        sourceEventId: successorKind === "inherited_events" ? `inherited-${randomUUID()}` : null },
      { companyId, runId: successorRunId, agentId, seq: 2, createdAt: eventAt,
        eventType: successorKind === "own_runner_resumed" ? "session.resumed" : successorKind === "own_runner_reconciled" ? "session.reconciled" : "session.started",
        sourceInstanceId: successorRunner, sourceEventId: `session-${successorRunId}`, sourceSeq: 1 },
    ]);
    }
    const binding = (runId: string) => ({ companyId, issueId: fixture.issueId, runId });
    const sessionId = execution.session.normalizedSessionId!;
    return {
      db: fixture.db, closeFailures, get completedCloses() { return completedCloses; }, runnerForceKill, sandboxCommands, ownerRunId: fixture.runId,
      storedRecords: () => readStoredTaskRecords(fixture.db, { companyId, issueId: fixture.issueId }),
      /** The successor saves a checkpoint, as its own controller does once its Runner reports. */
      saveSuccessorCheckpoint: async () => {
        const bootId = randomUUID();
        await fixture.db.update(nativeRunFinalizations).set({ controllerBootId: bootId, leaseOwner: randomUUID(),
          leaseExpiresAt: new Date(Date.now() + 10 * 60_000) })
          .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, successorRunId)));
        const authority = new DurablePrpControlPlane({ stateDirectory: join(root, `successor-${successorRunId}`),
          identity: { runnerInstanceId: successorRunner, environmentLeaseId: providerLeaseId, runId: successorRunId,
            normalizedSessionId: sessionId, turnId: `turn-${successorRunId}`, itemId: `item-${successorRunId}` },
          expectedRunnerVersion: "successor-fixture", expectedRunnerDigest: `sha256:${"b".repeat(64)}` });
        try { await registerNativeRunnerCheckpoint({ db: fixture.db, binding: binding(successorRunId), bootId, authority }); }
        finally { await authority.stop(); }
      },
      /** What a restart reads back and restores to replay the successor. */
      replaySuccessor: async () => {
        const checkpoint = await restoreNativeRunnerCheckpoint(fixture.db, binding(successorRunId),
          await mkdtemp(join(root, "restart-")), sessionId);
        return checkpoint && { runId: checkpoint.runId, predecessor: checkpoint.predecessor,
          recoveryEvidence: checkpoint.recoveryEvidence, records: Object.fromEntries(checkpoint.records) };
      },
      successorRunId, startSuccessor: insertSuccessor,
      saveStopReceipt: async () => {
        const lease = { id: randomUUID(), companyId, heartbeatRunId: fixture.runId, provider: "fixture", providerLeaseId };
        await fixture.db.insert(environmentLeases).values({ ...lease, environmentId, issueId: fixture.issueId, status: "expired",
          leasePolicy: "reuse_by_environment", releasedAt: new Date(), cleanupStatus: "success",
          metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId, state: "stopped" }) } });
      },
      successorLease: () => fixture.db.select().from(environmentLeases).where(and(
        eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, successorRunId))),
      successorRun: () => fixture.db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, successorRunId))),
      ownerCheckpoints: () => fixture.db.select().from(nativeRunnerCheckpoints).where(and(
        eq(nativeRunnerCheckpoints.companyId, companyId), eq(nativeRunnerCheckpoints.runId, fixture.runId))),
      assertOwner: () => fixture.db.transaction(tx => assertNativeRunnerCheckpointOwner(tx, { companyId, issueId: fixture.issueId,
        runId: fixture.runId, authorityRunId: fixture.runId, bootId: finalized.controllerBootId!, generation: finalized.controllerGeneration,
        leaseOwner: "" }, false)),
      release: async () => {
        // An owner whose ownership moved is still registered here and still retried: let its last close settle.
        closeSettles = true;
        await fixture.db.update(issues).set({ executionRunId: null, status: "done" })
          .where(and(eq(issues.companyId, companyId), eq(issues.id, fixture.issueId)));
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
        await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
      },
    };
  }

  realProcessIt("checks only the owner's run and keeps it when the Runner has no sourced events", async () => {
    const owner = await idleOwnerSupersededBySuccessor("WARM-PORT-SILENT", "own_runner", 60_000, { silentOwner: true });
    const { options } = owner.db.$client;
    const debug = options.debug;
    const queries: string[] = [];
    options.debug = (_connection, query) => { queries.push(query); };
    try {
      expect(await closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 0, failed: 1 });
      expect(readNativeSessionIdleWork()).toBe("present");
      expect(queries.some(query => query.includes("launch.created_at"))).toBe(false);
      expect(queries.find(query => query.includes("owner_event"))).toMatch(/group by owner_event\.run_id/i);
    } finally {
      options.debug = debug;
      await owner.release();
    }
  }, 45_000);

  const timing = { ...warmIdleCloseRetryTiming };
  afterAll(() => { Object.assign(warmIdleCloseRetryTiming, timing); });

  realProcessIt.each<Successor>(["start_requested_only", "other_sandbox", "inherited_events", "events_before_owner_finished", "own_runner_reconciled"])(
    "keeps retrying on the backoff an owner whose ownership moved, and never disturbs the successor: %s", async successor => {
      Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 500, backoffMaxMs: 2_000 });
      const owner = await idleOwnerSupersededBySuccessor(`WARM-LOST-OWNER-${successor}`, successor, 3_000);
      try {
        await owner.saveSuccessorCheckpoint();
        const stored = await owner.storedRecords();
        expect(stored.checkpoints.map(row => row.runId)).toContain(owner.successorRunId);
        const replayed = await owner.replaySuccessor();
        expect(replayed).toMatchObject({ runId: owner.successorRunId });
        // The owner's idle close meets the fence: its ownership moved. It is retried past its fast retries, on the
        // backoff, and stays registered for them.
        await vi.waitFor(() => expect(owner.closeFailures.length).toBeGreaterThanOrEqual(1 + WARM_IDLE_CLOSE_MAX_RETRIES + 2),
          { timeout: 20_000, interval: 100 });
        expect(new Set(owner.closeFailures)).toEqual(new Set(["Error: native_runner_checkpoint_owner_lost"]));
        expect(readNativeSessionIdleWork()).toBe("present");
        // Never-OK: no retry sends the sandbox a command to stop the Runner, which is now the successor's. Nothing is
        // written for the owner, and the successor is untouched.
        expect(owner.sandboxCommands.filter(command => /kill|stop|retire|port-holders/.test(command))).toEqual([]);
        expect(await owner.ownerCheckpoints()).toEqual([]);
        await expect(owner.assertOwner()).rejects.toThrow("native_runner_checkpoint_owner_lost");
        expect(await owner.successorRun()).toMatchObject([{ status: "running" }]);
        expect(await owner.successorLease()).toMatchObject([{ status: "active" }]);
        // The failed close records its failure on the owner run once; its retries add nothing. No other stored record
        // is deleted or rewritten, and a restart restores the successor's checkpoint exactly as it was saved.
        const retried = await owner.storedRecords();
        expect(warmCloseFailureEvents(retried, owner.ownerRunId)).toMatchObject([{ payload: {
          closeAttempt: 1, failureCode: "native_runner_checkpoint_owner_lost" } }]);
        expect(withoutWarmCloseFailureRecords(retried, owner.ownerRunId))
          .toEqual(withoutWarmCloseFailureRecords(stored, owner.ownerRunId));
        expect(await owner.replaySuccessor()).toEqual(replayed);
      } finally {
        await owner.release();
      }
    }, 45_000);

  realProcessIt.each(["a later run's own Runner", "a stop receipt"])("asks only the database for an owner whose close returns its first failure again, once the retries are over: %s ends the wait", async ending => {
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 300, backoffMaxMs: 400 });
    // As the real transport does: the same failure each time, whatever happens in the sandbox.
    const lastingCloseFailure = new RemoteRunnerRecoveryError({ stage: "process_verification", reason: "process_runner_id_missing" });
    const owner = await idleOwnerSupersededBySuccessor(`WARM-ASKS-DATABASE-${ending === "a stop receipt"}`, "own_runner", 1_000, { lastingCloseFailure, successorLater: true });
    const closes = (count: number) => vi.waitFor(() => expect(owner.closeFailures.length).toBeGreaterThanOrEqual(count),
      { timeout: 20_000, interval: 20 });
    try {
      await vi.waitFor(() => expect(owner.sandboxCommands.join("\n")).toContain("paperclip-runner-session-inspect"), { timeout: 10_000 });
      // The first close, its three fast retries and one round more: from then on the sandbox is left alone.
      await closes(1 + WARM_IDLE_CLOSE_MAX_RETRIES + 1);
      const before = owner.sandboxCommands.length;
      await closes(1 + WARM_IDLE_CLOSE_MAX_RETRIES + 5);
      expect(owner.sandboxCommands.slice(before)).toEqual([]);
      expect(readNativeSessionIdleWork(), "nothing gives the owner up").toBe("present");
      // What the database learns still ends the wait.
      await (ending === "a stop receipt" ? owner.saveStopReceipt() : owner.startSuccessor());
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 50 });
      expect(owner.sandboxCommands.slice(before)).toEqual([]);
    } finally {
      await owner.release();
    }
  }, 45_000);

  realProcessIt("closes an owner whose idle close failed past its fast retries once the fault clears", async () => {
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 500, backoffMaxMs: 2_000 });
    // The first close and its three fast retries fail, and so does the first backoff retry. The next one succeeds.
    const owner = await idleOwnerSupersededBySuccessor("WARM-TRANSIENT-CLOSE", "none", 1_000, { transientCloseFailures: 5 });
    try {
      const stored = await owner.storedRecords();
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 15_000, interval: 100 });
      expect(owner.closeFailures).toEqual(Array(5).fill("Error: injected transient close failure"));
      expect(owner.completedCloses).toBe(1);
      // Only the controller that owned the turn can record a successful close for a waiting peer.
      const closed = await owner.storedRecords();
      expect(warmCloseFailureEvents(closed, owner.ownerRunId)).toHaveLength(1);
      const before = stored.finalizations.find(row => row.runId === owner.ownerRunId);
      expect(before?.controllerBootId).toEqual(expect.any(String));
      expect(before?.failureDetail?.warmSessionClosed).toBeUndefined();
      expect(withoutWarmCloseFailureRecords(closed, owner.ownerRunId)).toEqual({
        ...withoutWarmCloseFailureRecords(stored, owner.ownerRunId),
        finalizations: stored.finalizations.map(row => row !== before ? row : {
          ...row,
          failureDetail: { ...row.failureDetail, warmSessionClosed: { controllerBootId: row.controllerBootId, at: expect.any(String) } },
        }),
      });
    } finally {
      await owner.release();
    }
  }, 45_000);

});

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
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, vi } from "vitest";
import { completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations,
  nativeRunnerCheckpoints } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { defaultCapabilityRunnerdBinary, DurablePrpControlPlane, NativeSessionCloseUnrecoverableError } from "../../vendor/paperclip-runner/index.js";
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
import { WARM_IDLE_CLOSE_MAX_RETRIES, closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession,
  readNativeSessionIdleWork, warmIdleCloseRetryTiming } from "./native-session-executor.js";
import { assertNativeRunnerCheckpointOwner, registerNativeRunnerCheckpoint, restoreNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { readStoredTaskRecords, warmCloseFailureEvents, withoutWarmCloseFailureRecords } from "./native-warm-stored-records.fork.test-support.js";

type Successor = "none" | "own_runner" | "owner_clock_ahead" | "own_runner_resumed" | "own_runner_reconciled" | "other_sandbox" | "start_requested_only" | "inherited_events" | "events_before_owner_finished";

describeEmbeddedPostgres("idle warm owner whose ownership moved to a successor", () => {
  const environment = nativeRestartFixture();
  let root: string;
  beforeAll(async () => { root = await mkdtemp(join(tmpdir(), "warm-successor-runner-")); });
  afterAll(async () => { state.storage = null; await rm(root, { recursive: true, force: true }); });

  async function idleOwnerSupersededBySuccessor(label: string, successorKind: Successor, idleTimeoutMs: number,
    options: { transientCloseFailures?: number; refusedSuspend?: { unavailableInventories: number } } = {}) {
    const fixture = await environment.seedRun(label);
    const { companyId, agentId } = environment.current;
    const [contract] = await fixture.db.select().from(completionContracts).where(eq(completionContracts.issueId, fixture.issueId));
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
    // A transport keeps a close whose suspend the Runner refused: every later close returns that same rejection.
    const refusedSuspend = new NativeSessionCloseUnrecoverableError({ runnerSuspended: false, runnerRetained: true,
      providerDrained: true, suspensionState: { commandStatus: "failed", runnerLifecycle: "ready", runnerIdentityMatches: true },
      proofWindowEnd: "suspend_not_completed" });
    transport.close = async () => {
      if (closeSettles) return;
      if (options.refusedSuspend) {
        closeFailures.push(String(refusedSuspend));
        throw refusedSuspend;
      }
      if (transientCloseFailures > 0) {
        transientCloseFailures -= 1;
        closeFailures.push("Error: injected transient close failure");
        throw new Error("injected transient close failure");
      }
      try {
        await runnerdRecoveryInternals.releaseRunnerProcessOwnership({ runnerSettled: false,
          checkpoint: state.checkpoint, release: routeRelease, forceKill: runnerForceKill });
      } catch (error) { closeFailures.push(String(error)); throw error; }
    };
    const sandboxCommands: string[] = [];
    let ownerFinished = false;
    // The sandbox of a retained Runner: its port-holder inventory is unavailable a given number of times, then lists the
    // Runner, which stops on TERM.
    const retained = { alive: true, signals: [] as string[], unavailableInventories: options.refusedSuspend?.unavailableInventories ?? 0 };
    const retainedRunnerInstanceId = "runner-instance-retained";
    const retainedStateDirectory = `${root}/.paperclip-runtime/paperclip-runner/sessions/${createHash("sha256")
      .update(fixture.native.normalizedSessionId).digest("hex")}/runner`;
    const encode = (value: string) => Buffer.from(value).toString("base64");
    const retainedSandbox = (args: string[]) => {
      const label = args[2] ?? "";
      if (label === "paperclip-runner-port-holders") {
        if (retained.unavailableInventories > 0) {
          retained.unavailableInventories -= 1;
          return { exitCode: 1, timedOut: false, stdout: "", stderr: "inventory unavailable" };
        }
        const identity = `retainednonce\n522\n2026-11-16T00:47:54.000Z\n${retainedRunnerInstanceId}\nlinux:abcd-1234:100\n`;
        const compact = { runnerInstanceId: retainedRunnerInstanceId, runId: fixture.runId, outbox: [], pendingTerminalDelivery: null };
        const rows = `${retainedStateDirectory}/runner-process.identity\t${encode(identity)}\t${encode(JSON.stringify(compact))}\n`;
        return { exitCode: 0, timedOut: false, stderr: "",
          stdout: `${rows}END\t1\t${createHash("sha256").update(rows).digest("hex")}\n` };
      }
      if (label === "paperclip-runner-port-holder-check" || label === "paperclip-runner-exit-check") {
        if (args[8]) {
          retained.signals.push(args[8]);
          retained.alive = false;
          return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
        }
        return { exitCode: retained.alive ? 0 : 45, timedOut: false, stdout: "", stderr: "" };
      }
      if (label === "paperclip-runner-session-inspect") {
        return { exitCode: 0, timedOut: false, stderr: "", stdout: JSON.stringify({
          state: { lifecycle: "ready", runId: fixture.runId, normalizedSessionId: fixture.native.normalizedSessionId,
            runnerInstanceId: retainedRunnerInstanceId, settled: true },
          markerPid: 522, markerRunnerIdMatchesState: true, procfs: true, unreadableProcesses: 0,
          processes: retained.alive ? [{ pid: 522, state: "S", carriesRunnerId: true }] : [] }) };
      }
      return { exitCode: 1, timedOut: false, stdout: "", stderr: "" };
    };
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
      .where(eq(heartbeatRuns.id, fixture.runId));
    const owner = await executePaperclipNativeSession({ db: fixture.db, execution, runnerInstanceId: fixture.native.runnerInstanceId,
      useRunnerd: true, runnerIngressAuthorized: true,
      runnerRemoteBinaryPath: defaultCapabilityRunnerdBinary(), runnerRemoteCodexPath: defaultCapabilityRunnerdBinary(),
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: root, environmentId,
        leaseId: randomUUID(), providerKey: "fixture", effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
        runner: { execute: async (command: { command?: string; args?: string[] }) => {
          if (ownerFinished) sandboxCommands.push([command.command, ...(command.args ?? [])].join(" "));
          if (ownerFinished && options.refusedSuspend) return retainedSandbox(command.args ?? []);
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
    await fixture.db.insert(heartbeatRunEvents).values({ companyId, runId: fixture.runId, agentId, seq: 1_000_000, eventType: "turn.completed",
      sourceInstanceId: fixture.native.runnerInstanceId, sourceEventId: `owner-terminal-${fixture.runId}`, sourceSeq: 1_000_000 });
    const ownerFinishedAt = new Date(Date.now() + (successorKind === "owner_clock_ahead" ? 10 * 60_000 : -1_000));
    await fixture.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: ownerFinishedAt }).where(eq(heartbeatRuns.id, fixture.runId));
    const [finalized] = await fixture.db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, fixture.runId)).returning();
    expect(finalized.resultId).not.toBeNull();
    const successorRunId = randomUUID(), successorRunner = randomUUID();
    if (successorKind !== "none") await insertSuccessor();
    async function insertSuccessor() {
    await fixture.db.insert(heartbeatRuns).values({ id: successorRunId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: fixture.issueId, invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId: fixture.issueId },
      runnerInstanceId: successorRunner, startedAt: new Date() });
    await fixture.db.update(issues).set({ executionRunId: successorRunId }).where(eq(issues.id, fixture.issueId));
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
      closeFailures, runnerForceKill, sandboxCommands, ownerRunId: fixture.runId, db: fixture.db, retained,
      storedRecords: () => readStoredTaskRecords(fixture.db, { companyId, issueId: fixture.issueId }),
      /** The successor saves a checkpoint, as its own controller does once its Runner reports. */
      saveSuccessorCheckpoint: async () => {
        const bootId = randomUUID();
        await fixture.db.update(nativeRunFinalizations).set({ controllerBootId: bootId, leaseOwner: randomUUID(),
          leaseExpiresAt: new Date(Date.now() + 10 * 60_000) }).where(eq(nativeRunFinalizations.runId, successorRunId));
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
      successorRunId,
      successorLease: () => fixture.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, successorRunId)),
      successorRun: () => fixture.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, successorRunId)),
      ownerCheckpoints: () => fixture.db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, fixture.runId)),
      assertOwner: () => fixture.db.transaction(tx => assertNativeRunnerCheckpointOwner(tx, { companyId, issueId: fixture.issueId,
        runId: fixture.runId, authorityRunId: fixture.runId, bootId: finalized.controllerBootId!, generation: finalized.controllerGeneration,
        leaseOwner: "" }, false)),
      release: async () => {
        // An owner whose ownership moved is still registered here and still retried: let its last close settle.
        closeSettles = true;
        await fixture.db.update(issues).set({ executionRunId: null, status: "done" }).where(eq(issues.id, fixture.issueId));
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
        await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
      },
    };
  }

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

  realProcessIt("closes an owner whose idle close failed past its fast retries once the fault clears", async () => {
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 500, backoffMaxMs: 2_000 });
    // The first close and its three fast retries fail, and so does the first backoff retry. The next one succeeds.
    const owner = await idleOwnerSupersededBySuccessor("WARM-TRANSIENT-CLOSE", "none", 1_000, { transientCloseFailures: 5 });
    try {
      const stored = await owner.storedRecords();
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 15_000, interval: 100 });
      expect(owner.closeFailures).toEqual(Array(5).fill("Error: injected transient close failure"));
      // The failed closes delete and rewrite no stored record. The close that succeeded records only that it closed.
      const closed = await owner.storedRecords();
      expect(withoutWarmCloseFailureRecords(closed, owner.ownerRunId, { closed: true }))
        .toEqual(withoutWarmCloseFailureRecords(stored, owner.ownerRunId, { closed: true }));
      expect(closed.finalizations.find(row => row.runId === owner.ownerRunId)?.failureDetail).toMatchObject({ warmSessionClosed: {} });
    } finally {
      await owner.release();
    }
  }, 45_000);

  realProcessIt("keeps base's bounded checks for a close that returns the same refused suspend, and stops the finished Runner once the sandbox answers", async () => {
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 500, backoffMaxMs: 2_000 });
    // Every close returns the same refused suspend. The check that stops a finished owner's retained Runner cannot read
    // the sandbox's port holders twice; the third check can.
    const owner = await idleOwnerSupersededBySuccessor("WARM-REFUSED-SUSPEND", "none", 1_000,
      { refusedSuspend: { unavailableInventories: 2 } });
    try {
      const stored = await owner.storedRecords();
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 15_000, interval: 100 });
      expect(owner.closeFailures).toHaveLength(3);
      expect(owner.retained.signals).toEqual(["TERM"]);
      const released = await owner.storedRecords();
      expect(warmCloseFailureEvents(released, owner.ownerRunId)).toHaveLength(1);
      expect(withoutWarmCloseFailureRecords(released, owner.ownerRunId).checkpoints)
        .toEqual(withoutWarmCloseFailureRecords(stored, owner.ownerRunId).checkpoints);
    } finally {
      await owner.release();
    }
  }, 45_000);

  realProcessIt("records a failed close once, on a later retry when the database refused the first record", async () => {
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 200, backoffStartMs: 500, backoffMaxMs: 2_000 });
    const owner = await idleOwnerSupersededBySuccessor("WARM-REFUSED-RECORD", "none", 3_000, { transientCloseFailures: 5 });
    // The database refuses the first failure event of a warm close, once.
    await owner.db.execute(sql.raw(`
      create sequence if not exists warm_close_event_refusal;
      create or replace function refuse_first_warm_close_event() returns trigger language plpgsql as $$
      begin
        if new.event_type = 'native.warm_session_close_failed' and nextval('warm_close_event_refusal') = 1 then
          raise exception 'warm close event refused once';
        end if;
        return new;
      end $$;
      create trigger refuse_first_warm_close_event before insert on heartbeat_run_events
        for each row execute function refuse_first_warm_close_event();`));
    try {
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 15_000, interval: 100 });
      expect(owner.closeFailures).toEqual(Array(5).fill("Error: injected transient close failure"));
      expect(warmCloseFailureEvents(await owner.storedRecords(), owner.ownerRunId)).toHaveLength(1);
    } finally {
      await owner.db.execute(sql.raw(`drop trigger if exists refuse_first_warm_close_event on heartbeat_run_events;
        drop function if exists refuse_first_warm_close_event(); drop sequence if exists warm_close_event_refusal;`));
      await owner.release();
    }
  }, 45_000);
});

import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { ownerWaitLine } from "./owner-wait-line.fork.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";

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
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork, reserveWarmNativeInstructionDirectory, warmAskedCloseRetry } from "./native-session-executor.js";
import { deferNativeControllerRecovery, warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { liveWarmSessionOwnerRetryAt } from "./native-restart-recovery.js";
import { logger } from "../../middleware/logger.js";

// The hand-over of an idle warm session between controllers. The session's next run is claimed by another controller,
// which waits on the live controller that holds the session warm; that holder must hand the session over within seconds.
describeEmbeddedPostgres("idle warm owner whose session another controller's run waits on", () => {
  const environment = nativeRestartFixture();
  let root: string;
  beforeAll(async () => { root = await mkdtemp(join(tmpdir(), "warm-owner-handover-")); });
  afterAll(async () => { state.storage = null; await rm(root, { recursive: true, force: true }); });

  async function idleOwnerWithWaitingSuccessor(label: string, idleTimeoutMs: number) {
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
    // How many closes the save of the last turn doesn't get through.
    const refusedSaves = { left: 0, at: [] as number[] };
    transport.close = async () => {
      try {
        if (refusedSaves.left > 0) { refusedSaves.left--; refusedSaves.at.push(Date.now()); throw new Error("the transfer was refused"); }
        await runnerdRecoveryInternals.releaseRunnerProcessOwnership({ runnerSettled: false,
          checkpoint: state.checkpoint, release: async () => {}, forceKill: async () => {} });
      } catch (error) { closeFailures.push(String(error)); throw error; }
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
        runner: { execute: async (command: { args?: string[] }) => command.args?.[1] === "uname -s; uname -m"
          ? { exitCode: 0, timedOut: false, stdout: `${process.platform === "darwin" ? "Darwin" : "Linux"}\n${process.arch === "arm64" ? "arm64" : "x86_64"}\n`, stderr: "" }
          : command.args?.[2] === "paperclip-runner-port-holders"
            ? { exitCode: 0, timedOut: false, stdout: `END\t0\t${createHash("sha256").digest("hex")}\n`, stderr: "" }
            : { exitCode: 1, timedOut: false, stdout: "", stderr: "" }, syncIn: async () => {} } } as never,
      instructionWorkingCopy: { runId: fixture.runId, root, checkpointWarm: async () => true, collectStopped: async () => {}, hasChanges: async () => false },
    });
    expect(owner.exitCode).toBe(0);
    expect(readNativeSessionIdleWork()).toBe("present");
    await fixture.db.insert(heartbeatRunEvents).values({ companyId, runId: fixture.runId, agentId, seq: 1_000_000, eventType: "turn.completed",
      sourceInstanceId: fixture.native.runnerInstanceId, sourceEventId: `owner-terminal-${fixture.runId}`, sourceSeq: 1_000_000 });
    const ownerFinishedAt = new Date(Date.now() - 1_000);
    await fixture.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: ownerFinishedAt }).where(eq(heartbeatRuns.id, fixture.runId));
    const [finalized] = await fixture.db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, fixture.runId)).returning();
    expect(finalized.resultId).not.toBeNull();
    const successorRunId = randomUUID(), successorRunner = randomUUID();
    const [ownerRun] = await fixture.db.select({ nativeSessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, fixture.runId));
    await fixture.db.insert(heartbeatRuns).values({ id: successorRunId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: fixture.issueId, invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId: fixture.issueId },
      runnerInstanceId: successorRunner, startedAt: new Date(),
      // The session's next run, claimed by another controller: it carries the warm session and has not started a Runner.
      nativeSessionId: ownerRun.nativeSessionId,
      runnerProfileJson: { nativeExecutionInput: { ...execution, binding: { ...execution.binding, runId: successorRunId } } } });
    await fixture.db.update(issues).set({ executionRunId: successorRunId }).where(eq(issues.id, fixture.issueId));
    const otherControllerBootId = randomUUID();
    await fixture.db.insert(nativeRunFinalizations).values({ runId: successorRunId, companyId, issueId: fixture.issueId, phase: "observed",
      controllerBootId: otherControllerBootId });
    await fixture.db.insert(environmentLeases).values({ companyId, environmentId, issueId: fixture.issueId, heartbeatRunId: successorRunId,
      status: "active", leasePolicy: "reuse_by_environment", provider: "fixture",
      providerLeaseId });
    const release = async () => {
      await fixture.db.update(issues).set({ executionRunId: null, status: "done" }).where(eq(issues.id, fixture.issueId));
      await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
    };
    return {
      closeFailures, refusedSaves, release, waiting: {
        ownerBootId: finalized.controllerBootId!,
        // The holder's run row as the waiting controller reads it: from another process, so the holder's own
        // controller identity is not its own. Its live-owner wait decides from this row.
        waitFromOtherController: async () => {
          const [row] = await fixture.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fixture.runId));
          const other = randomUUID();
          const relabel = (value: unknown): unknown => value === row.controllerBootId ? other
            : Array.isArray(value) ? value.map(relabel)
            : value !== null && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, relabel(entry)]))
            : value;
          return liveWarmSessionOwnerRetryAt({ owner: { ...row, controllerBootId: other, failureDetail: relabel(row.failureDetail) },
            finishedAt: ownerFinishedAt, idleTimeoutMs });
        },
        // The other controller's own write when its start meets this live warm owner (native-session-executor.ts,
        // NativeControllerRecoveryWaitingError): the run waits, naming this owner's run and controller.
        waitOnOwner: (controllerBootId: string, runId = fixture.runId) => deferNativeControllerRecovery(fixture.db, { companyId, agentId,
          issueId: fixture.issueId, runId: successorRunId, retryAt: new Date(Date.now() + 5_000),
          waitingForOwner: { runId, controllerBootId } }),
        // What a same-run resume claim carries forward: this run has waited on that owner since `waitedMs` ago.
        waitedSince: (controllerBootId: string, waitedMs: number) => fixture.db.update(nativeRunFinalizations).set({
          recoveryHistory: [{ disposition: "same_run_resume", at: new Date().toISOString(), controllerBootId: otherControllerBootId,
            controllerGeneration: 0, evidence: { waitingForOwner: { runId: fixture.runId, controllerBootId,
              since: new Date(Date.now() - waitedMs).toISOString() } } }],
        }).where(eq(nativeRunFinalizations.runId, successorRunId)),
        successorRunId, ownerRunId: fixture.runId, db: fixture.db,
      },
    };
  }

  // The session's next run is claimed by ANOTHER controller (this one is at its run limit, so it
  // claims nothing). That run's start meets this live warm owner and waits for it. The owner must hand the session
  // over within seconds (close it and save its checkpoint), so the waiting run resumes the SAME session, instead of
  // keeping it until its idle timeout (15 minutes on box environments) while the other run waits silently.
  it("hands an idle warm session over within seconds when another controller's run of the session waits on it", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-WAITING-SUCCESSOR", 900_000);
    const { waiting } = owner;
    try {
      expect(readNativeSessionIdleWork()).toBe("present");
      // The holder is alive and holds the session: the other controller's run waits.
      expect(await waiting.waitFromOtherController()).toBeInstanceOf(Date);
      await waiting.waitOnOwner(waiting.ownerBootId);
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
      // The close passed the checkpoint fence, which admits the waiting run as the owner's successor.
      expect(owner.closeFailures).toEqual([]);
      // The waiting run's next re-check (every 5 s) finds nothing left to wait for, though the holder is still alive.
      await vi.waitFor(async () => expect(await waiting.waitFromOtherController()).toBeNull(), { timeout: 5_000, interval: 100 });
    } finally {
      await owner.release();
    }
    expect(readNativeSessionIdleWork()).toBe("none");
  }, 45_000);

  // A warm owner this controller retires (here its agent files changed, so the next turn cannot reuse it) has closed
  // the session as surely as an idle close: a run that waits on it from another controller stops waiting, although
  // this process is still alive.
  it("records a retired warm owner's close, so another controller's run stops waiting on it", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-RETIRED-OWNER", 900_000);
    const { waiting } = owner;
    const { companyId, agentId } = environment.current;
    try {
      expect(await waiting.waitFromOtherController()).toBeInstanceOf(Date);
      expect(await reserveWarmNativeInstructionDirectory({ companyId, agentId, previousRunId: waiting.ownerRunId,
        runId: randomUUID(), canReuse: async () => false })).toBeNull();
      expect(owner.closeFailures).toEqual([]);
      expect(await waiting.waitFromOtherController()).toBeNull();
    } finally {
      await owner.release();
    }
  }, 45_000);

  // The next run starts here, on the server that holds the session, and the close of the session fails: the save of its last turn
  // doesn't get through. That run fails, and the session is kept without any timer. When a run on another server then asked for it,
  // nothing happened: that run waited ten minutes in vain, although one more close would have saved the turn.
  async function ownerWhoseCloseFailed(label: string, refused: number) {
    const owner = await idleOwnerWithWaitingSuccessor(label, 900_000);
    const { companyId, agentId } = environment.current;
    owner.refusedSaves.left = refused;
    await expect(reserveWarmNativeInstructionDirectory({ companyId, agentId, previousRunId: owner.waiting.ownerRunId,
      runId: randomUUID(), canReuse: async () => false })).rejects.toThrow("could not be retired");
    expect(owner.closeFailures).toHaveLength(1);
    expect(readNativeSessionIdleWork()).toBe("present");
    return owner;
  }

  it("closes a session whose close failed once more when another controller's run asks for it, and hands it over saved", async () => {
    const owner = await ownerWhoseCloseFailed("WARM-ASKED-AGAIN", 1);
    const { waiting } = owner;
    try {
      expect(await waiting.waitFromOtherController()).toBeInstanceOf(Date);
      await waiting.waitOnOwner(waiting.ownerBootId);
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
      expect(owner.closeFailures, "the second close passed").toHaveLength(1);
      await vi.waitFor(async () => expect(await waiting.waitFromOtherController()).toBeNull(), { timeout: 5_000, interval: 100 });
    } finally {
      owner.refusedSaves.left = 0;
      await owner.release();
    }
  }, 45_000);

  /** An earlier run of the same conversation that succeeded: a run that waits names it, not the run that holds the session. */
  async function earlierRun(waiting: Awaited<ReturnType<typeof idleOwnerWithWaitingSuccessor>>["waiting"]) {
    const { companyId, agentId } = environment.current, id = randomUUID();
    const [held] = await waiting.db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, waiting.ownerRunId)).returning();
    await waiting.db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: held!.nativeIssueId, nativeSessionId: held!.nativeSessionId, invocationSource: "automation", triggerDetail: "system",
      startedAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000) });
    return id;
  }

  // The model's provider refused the conversation's last turn, and the close at its end failed. The next run names the last run of the
  // conversation that succeeded, an earlier one, and not the run that holds the session. It has asked at each re-check, or this
  // server missed that and reads who waits when its connection is back.
  it.each(["asks", "asked while this server heard nothing"])("closes the session of a refused turn once more when another controller's run %s under the name of the turn before", async how => {
    const owner = await ownerWhoseCloseFailed("WARM-REFUSED-TURN " + how, 1);
    const { waiting } = owner, { db } = waiting;
    try {
      const earlierRunId = await earlierRun(waiting);
      const wait = { runId: earlierRunId, controllerBootId: waiting.ownerBootId };
      if (how === "asks") await waiting.waitOnOwner(waiting.ownerBootId, earlierRunId);
      else {
        await waiting.waitOnOwner(randomUUID());
        await db.update(nativeRunFinalizations).set({ failureDetail: { waitingForOwner: wait } }).where(eq(nativeRunFinalizations.runId, waiting.successorRunId));
        await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover));
      }
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
      expect(owner.closeFailures, "the second close passed").toHaveLength(1);
    } finally {
      owner.refusedSaves.left = 0;
      await owner.release();
    }
  }, 45_000);

  it("still saves and closes such a session when a person stops the waiting run right after it asked", async () => {
    const owner = await ownerWhoseCloseFailed("WARM-REFUSED-STOPPED", 1);
    const { waiting } = owner, { db } = waiting;
    try {
      await waiting.waitOnOwner(waiting.ownerBootId, await earlierRun(waiting));
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, waiting.successorRunId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.executionRunId, waiting.successorRunId));
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
      expect(owner.closeFailures, "the second close passed").toHaveLength(1);
    } finally {
      owner.refusedSaves.left = 0;
      await owner.release();
    }
  }, 45_000);

  // Only a failed close is looked up by its conversation. A session that is well is asked for under its own run's name, as before.
  it("leaves a session whose close did not fail alone when a run asks under the name of the turn before", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-EARLIER-NAME", 900_000);
    const { waiting } = owner;
    try {
      await waiting.waitOnOwner(waiting.ownerBootId, await earlierRun(waiting));
      await new Promise(resolve => setTimeout(resolve, 3_000));
      expect(readNativeSessionIdleWork()).toBe("present");
      expect(owner.closeFailures).toEqual([]);
    } finally {
      await owner.release();
    }
  }, 45_000);

  it("tries such a close at most three times, not at every request, and hands nothing over without a save", async () => {
    const owner = await ownerWhoseCloseFailed("WARM-ASKED-LIMIT", Number.POSITIVE_INFINITY);
    const { waiting } = owner, limits = { ...warmAskedCloseRetry };
    warmAskedCloseRetry.everyMs = 3_000;
    const ask = () => waiting.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
      warmOwnerHandoverHint({ companyId: environment.current.companyId, runId: waiting.ownerRunId, controllerBootId: waiting.ownerBootId })));
    try {
      // The waiting run asks at every re-check, here every 250 ms, for longer than four tries need.
      for (const end = Date.now() + 5 * warmAskedCloseRetry.everyMs; Date.now() < end;) {
        await ask();
        await new Promise(resolve => setTimeout(resolve, 250));
      }
      const tries = owner.refusedSaves.at.slice(1);
      expect(tries).toHaveLength(3);
      for (const [index, at] of tries.entries()) if (index) expect(at - tries[index - 1]!).toBeGreaterThanOrEqual(warmAskedCloseRetry.everyMs - 100);
      expect(readNativeSessionIdleWork()).toBe("present");
      expect(await waiting.waitFromOtherController(), "the other run still waits").toBeInstanceOf(Date);
    } finally {
      Object.assign(warmAskedCloseRetry, limits);
      owner.refusedSaves.left = 0;
      await owner.release();
    }
    expect(readNativeSessionIdleWork()).toBe("none");
  }, 60_000);

  // A retry of the session past its first provider attempt, with no provider work of its own, waits unleased on this
  // owner (its claim deferred it under the claim lock, after a failed preparation or a busy agent directory). Asked to
  // hand over, the owner's close passes its checkpoint fence with that retry as its successor and records the close,
  // so the retry is resumed instead of the owner looking wedged until the bound.
  it.each(["resume_preparation_failed", "agent_directory_operation_busy"])(
    "hands its session over to an untouched retry past its first provider attempt that waits on it (%s)", async failureCode => {
    const owner = await idleOwnerWithWaitingSuccessor(`WARM-RETRY-${failureCode}`, 900_000);
    const { waiting } = owner;
    try {
      await waiting.db.update(nativeRunFinalizations).set({ phase: "retryable_failure", attempt: 1, failureCode, leaseOwner: null,
        leaseExpiresAt: null, nextAttemptAt: new Date(Date.now() + 5_000), failureDetail: { originalFailureCode: failureCode,
          recoveryMode: "bootstrap_retry", providerSessionEstablished: false,
          waitingForOwner: { runId: waiting.ownerRunId, controllerBootId: waiting.ownerBootId, since: new Date().toISOString() } } })
        .where(eq(nativeRunFinalizations.runId, waiting.successorRunId));
      expect(await waiting.waitFromOtherController()).toBeInstanceOf(Date);
      // The hand-over request the retry's claim sends when it defers it (native-finalization-reconciler.ts).
      await waiting.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
        warmOwnerHandoverHint({ companyId: environment.current.companyId, runId: waiting.ownerRunId, controllerBootId: waiting.ownerBootId })));
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
      expect(owner.closeFailures).toEqual([]);
      // The retry's next re-check finds nothing left to wait for, though the owner's process is still alive.
      await vi.waitFor(async () => expect(await waiting.waitFromOtherController()).toBeNull(), { timeout: 5_000, interval: 100 });
    } finally {
      await owner.release();
    }
  }, 45_000);

  it("only arms a hand-over for the owner's company and includes that company in the wait signal", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-WAITING-COMPANY", 900_000);
    const target = { runId: owner.waiting.ownerRunId, controllerBootId: owner.waiting.ownerBootId };
    const armed = vi.spyOn(logger, "info");
    const requests: unknown[] = [];
    const unsubscribe = subscribeDatabaseWork(owner.waiting.db, DELIVERY_QUEUES.nativeWarmOwnerHandover, (event, hints) => {
      if (event === "settled") for (const hint of hints ?? []) requests.push(JSON.parse(hint));
    });
    try {
      await owner.waiting.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
        JSON.stringify({ ...target, companyId: randomUUID() })));
      expect.soft(armed.mock.calls.some(([fields]) => (fields as { armOrigin?: unknown })?.armOrigin === "handover")).toBe(false);
      await owner.waiting.waitOnOwner(target.controllerBootId);
      expect(requests.at(-1)).toEqual({ ...target, companyId: environment.current.companyId });
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 10_000, interval: 100 });
    } finally {
      unsubscribe();
      armed.mockRestore();
      await owner.release();
    }
  }, 45_000);

  it("recovers a matching company wait from the database after a notification was missed", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-WAITING-RECONNECT", 900_000);
    try {
      // No signal reached this boot. On reconnect only the committed wait is available.
      await owner.waiting.waitOnOwner(randomUUID());
      await owner.waiting.db.update(nativeRunFinalizations).set({ failureDetail: { waitingForOwner: {
        runId: owner.waiting.ownerRunId, controllerBootId: owner.waiting.ownerBootId,
      } } }).where(eq(nativeRunFinalizations.runId, owner.waiting.successorRunId));
      await owner.waiting.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover));
      await vi.waitFor(async () => expect(await owner.waiting.waitFromOtherController()).toBeNull(), { timeout: 10_000, interval: 100 });
      expect(owner.closeFailures).toEqual([]);
    } finally {
      await owner.release();
    }
  }, 45_000);

  // One controller (cross-process work off, as here): a run's wait can only name another controller after a restart, and
  // that controller is gone. A wait naming a controller that is not this one never touches this process's sessions.
  it("keeps its idle warm session when a waiting run names another controller as the owner", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-WAITING-OTHER-OWNER", 900_000);
    const { waiting } = owner;
    const armed = vi.spyOn(logger, "info");
    try {
      await waiting.waitOnOwner(randomUUID());
      // The request is heard at the wait's commit, before waitOnOwner returns: no hand-over close was armed.
      expect(armed.mock.calls.some(([fields]) => (fields as { armOrigin?: unknown })?.armOrigin === "handover")).toBe(false);
      expect(readNativeSessionIdleWork()).toBe("present");
      expect(await waiting.waitFromOtherController()).toBeInstanceOf(Date);
    } finally {
      armed.mockRestore();
      await owner.release();
    }
    expect(readNativeSessionIdleWork()).toBe("none");
  }, 45_000);

  // A controller that holds the session warm and does not hand it over (wedged, or never hearing the request) must not
  // hold the next message until its idle timeout. After 10 minutes of asking, the waiting run ends before any provider
  // turn, so the task keeps its session, and it names the owner. A third such end on one task within the hour names
  // the owner as wedged, once. The owner itself is left to a person.
  it("ends a run's wait on a warm owner that has not handed its session over in 10 minutes, naming the owner", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-WAITING-TIMEOUT", 900_000);
    const { waiting } = owner;
    const silentOwner = randomUUID();
    const { db } = waiting, { companyId, agentId } = environment.current;
    try {
      // Two earlier runs of this task already stopped waiting on that owner within the hour.
      await db.insert(heartbeatRunEvents).values([20, 40].map((minutes, index) => ({ companyId, runId: waiting.ownerRunId, agentId,
        seq: 2_000_000 + index, eventType: "lifecycle", createdAt: new Date(Date.now() - minutes * 60_000),
        payload: { code: "native_warm_owner_handover_timeout", ownerRunId: waiting.ownerRunId, ownerControllerBootId: silentOwner } })));
      await waiting.waitedSince(silentOwner, 11 * 60_000);
      await expect(waiting.waitOnOwner(silentOwner)).rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
      const [ended] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, waiting.successorRunId));
      expect(ended).toMatchObject({ phase: "terminal_failure", failureCode: "native_warm_owner_handover_timeout",
        leaseOwner: null, nextAttemptAt: null, failureDetail: expect.objectContaining({ providerSessionEstablished: false,
          waitingForOwner: expect.objectContaining({ runId: waiting.ownerRunId, controllerBootId: silentOwner }) }) });
      const events = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, waiting.successorRunId));
      expect(events.map(event => event.payload)).toEqual([
        expect.objectContaining({ code: "native_warm_owner_handover_timeout", ownerRunId: waiting.ownerRunId,
          ownerControllerBootId: silentOwner, waitedSeconds: expect.any(Number) }),
        expect.objectContaining({ code: "native_warm_owner_wedged", ownerRunId: waiting.ownerRunId,
          ownerControllerBootId: silentOwner, timeouts: 3 }),
      ]);
      // The owner was never touched: its idle session is still there.
      expect(readNativeSessionIdleWork()).toBe("present");
    } finally {
      await owner.release();
    }
  }, 45_000);

  // The other server cannot save, or does not answer, and the message waits for minutes. The person must read so.
  it("says once that the turn waits for the last one's save, not at every re-check, and that it could not be saved at the bound", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-WAITING-LINE", 900_000);
    const { waiting } = owner, { db } = waiting, silentOwner = randomUUID();
    const afterMs = ownerWaitLine.afterMs;
    ownerWaitLine.afterMs = 400;
    const states = async () => (await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, waiting.successorRunId), eq(heartbeatRunEvents.eventType, "native.runner_connection"))).orderBy(heartbeatRunEvents.seq))
      .map(event => event.payload?.state);
    const quiet = () => new Promise(resolve => setTimeout(resolve, 900));
    // Each re-check claims the run anew and carries the wait forward.
    const recheck = async (waitedMs: number) => {
      await db.update(nativeRunFinalizations).set({ phase: "observed", failureCode: null }).where(eq(nativeRunFinalizations.runId, waiting.successorRunId));
      await waiting.waitedSince(silentOwner, waitedMs);
    };
    try {
      await waiting.waitOnOwner(silentOwner);
      expect(await states(), "a short wait is not worth a word").toEqual([]);
      await vi.waitFor(async () => expect(await states()).toEqual(["saving_last_turn"]), { timeout: 5_000, interval: 50 });
      for (const waitedMs of [6_000, 12_000]) { await recheck(waitedMs); await waiting.waitOnOwner(silentOwner); }
      await quiet();
      expect(await states(), "not at every re-check").toEqual(["saving_last_turn"]);
      await recheck(11 * 60_000);
      await expect(waiting.waitOnOwner(silentOwner)).rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
      expect(await states()).toEqual(["saving_last_turn", "save_not_finished"]);
    } finally { ownerWaitLine.afterMs = afterMs; await owner.release(); }
  }, 45_000);

  it("says nothing about a wait that was over within five seconds", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-WAITING-SHORT", 900_000);
    const { waiting } = owner, { db } = waiting;
    const afterMs = ownerWaitLine.afterMs;
    ownerWaitLine.afterMs = 400;
    try {
      await waiting.waitOnOwner(randomUUID());
      await db.update(nativeRunFinalizations).set({ phase: "observed", failureCode: null }).where(eq(nativeRunFinalizations.runId, waiting.successorRunId));
      await new Promise(resolve => setTimeout(resolve, 900));
      expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, waiting.successorRunId),
        eq(heartbeatRunEvents.eventType, "native.runner_connection")))).toEqual([]);
    } finally { ownerWaitLine.afterMs = afterMs; await owner.release(); }
  }, 45_000);
});

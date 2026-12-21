/**
 * Case B: an idle warm holder whose close fails because its `process_verification` probe keeps
 * throwing spends its bounded retries and then stops retrying while still holding the session.
 * A peer that asks for the session (a waiting run deferred on this controller, carrying the
 * hand-over request) must get the session released instead of timing out against a holder
 * whose probe never recovered. RED before the fix: the hand-over request retries the same
 * rejected close once, exhausts its retries and leaves the owner held silently.
 *
 * Case C: a close that has already given up must not swallow a later hand-over request. After
 * the idle close gives up and a first hand-over attempt also gives up, a later request sees
 * idleTimer === handoverTimer, counts the entry as handed over and arms nothing. Required: the
 * holder re-arms a close that runs, so a recovered box releases the session to the waiting peer.
 */
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { RemoteRunnerRecoveryError } from "./remote-runner-recovery-diagnostics.js";
import { deferNativeControllerRecovery, warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";

type ProviderTransport = ReturnType<NonNullable<NonNullable<Parameters<typeof import("../../vendor/paperclip-runner/index.js").createNativeSessionBackend>[1]>["codexTransportFactory"]>>;
const { FakeCodexTransport, WORKSPACE } = await import(new URL("../../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.ts", import.meta.url).href) as {
  FakeCodexTransport: new () => ProviderTransport; WORKSPACE: string };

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
import { closeWarmNativeSessionsForEnvironment, executePaperclipNativeSession, readNativeSessionIdleWork, warmIdleCloseRetryTiming,
  WARM_IDLE_CLOSE_MAX_RETRIES } from "./native-session-executor.js";
import { liveWarmSessionOwnerRetryAt } from "./native-restart-recovery.js";

describeEmbeddedPostgres("idle warm holder whose close cannot finish", () => {
  const environment = nativeRestartFixture();
  const timing = { ...warmIdleCloseRetryTiming };
  let root: string;
  beforeAll(async () => { root = await mkdtemp(join(tmpdir(), "warm-probe-handover-")); });
  afterAll(async () => { Object.assign(warmIdleCloseRetryTiming, timing); state.storage = null; await rm(root, { recursive: true, force: true }); });

  async function idleOwnerWithWaitingSuccessor(label: string, opts: {
    idleTimeoutMs: number;
    probeFailure?: boolean;
    collectFailure?: boolean;
  }) {
    Object.assign(warmIdleCloseRetryTiming, { retryMs: 150, backoffStartMs: 300, backoffMaxMs: 600 });
    const fixture = await environment.seedRun(label);
    const { companyId, agentId } = environment.current;
    const [contract] = await fixture.db.select().from(completionContracts).where(eq(completionContracts.issueId, fixture.issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId, issueId: fixture.issueId, runId: fixture.runId, executionWorkspaceId: randomUUID() },
      provider: { kind: "codex", model: "test-model" },
      task: { identifier: "WARM-3", title: "Idle warm owner with a failed close", description: null, prompt: "Finish and stay warm.", workMode: "standard" },
      workspace: { cwd: WORKSPACE, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: fixture.native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: opts.idleTimeoutMs } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    state.storage = createStorageService(createLocalDiskStorageProvider(join(root, "objects")));
    const transport = new FakeCodexTransport();
    const originalClose = transport.close.bind(transport);
    state.transport = transport;
    let closeAttempts = 0;
    const probeFailure = new RemoteRunnerRecoveryError({ stage: "process_verification", reason: "probe_transport_failed" });
    if (opts.probeFailure) {
      transport.close = async () => { closeAttempts++; throw probeFailure; };
    }
    let collectAttempts = 0, failCollect = opts.collectFailure === true;
    const closeFailure = new Error("warm close journal unavailable");
    state.execute.mockReset().mockImplementation(async options => {
      const session = await options.backend.openSession({ identity: { companyId, agentId, issueId: fixture.issueId,
        runId: fixture.runId, sessionId: execution.session.normalizedSessionId }, workingDirectory: WORKSPACE });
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
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: WORKSPACE, environmentId,
        leaseId: randomUUID(), providerKey: "fixture", effectiveCapabilities: { runnerWebSocketIngress: true },
        sandboxLeaseAcquisition: { outcome: "created", providerLeaseId },
        runner: { execute: async (command: { args?: string[] }) => command.args?.[1] === "uname -s; uname -m"
          ? { exitCode: 0, timedOut: false, stdout: `${process.platform === "darwin" ? "Darwin" : "Linux"}\n${process.arch === "arm64" ? "arm64" : "x86_64"}\n`, stderr: "" }
          : command.args?.[2] === "paperclip-runner-port-holders"
            ? { exitCode: 0, timedOut: false, stdout: `END\t0\t${createHash("sha256").digest("hex")}\n`, stderr: "" }
            : { exitCode: 1, timedOut: false, stdout: "", stderr: "" }, syncIn: async () => {} } } as never,
      instructionWorkingCopy: { runId: fixture.runId, root, checkpointWarm: async () => true,
        collectStopped: async () => { collectAttempts++; if (failCollect) throw closeFailure; }, hasChanges: async () => false },
    });
    expect(owner.exitCode).toBe(0);
    expect(readNativeSessionIdleWork()).toBe("present");
    await fixture.db.insert(heartbeatRunEvents).values({ companyId, runId: fixture.runId, agentId, seq: 1_000_000, eventType: "turn.completed",
      sourceInstanceId: fixture.native.runnerInstanceId, sourceEventId: `owner-terminal-${fixture.runId}`, sourceSeq: 1_000_000 });
    const ownerFinishedAt = new Date(Date.now() - 1_000);
    await fixture.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: ownerFinishedAt }).where(eq(heartbeatRuns.id, fixture.runId));
    const [finalized] = await fixture.db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, fixture.runId)).returning();
    const successorRunId = randomUUID(), successorRunner = randomUUID();
    const [ownerRun] = await fixture.db.select({ nativeSessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, fixture.runId));
    await fixture.db.insert(heartbeatRuns).values({ id: successorRunId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: fixture.issueId, invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId: fixture.issueId },
      runnerInstanceId: successorRunner, startedAt: new Date(), nativeSessionId: ownerRun.nativeSessionId,
      runnerProfileJson: { nativeExecutionInput: { ...execution, binding: { ...execution.binding, runId: successorRunId } } } });
    await fixture.db.update(issues).set({ executionRunId: successorRunId }).where(eq(issues.id, fixture.issueId));
    await fixture.db.insert(nativeRunFinalizations).values({ runId: successorRunId, companyId, issueId: fixture.issueId, phase: "observed",
      controllerBootId: randomUUID() });
    await fixture.db.insert(environmentLeases).values({ companyId, environmentId, issueId: fixture.issueId, heartbeatRunId: successorRunId,
      status: "active", leasePolicy: "reuse_by_environment", provider: "fixture", providerLeaseId });
    const ownerBootId = finalized.controllerBootId!;
    const waitFromOtherController = async () => {
      const [row] = await fixture.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fixture.runId));
      const other = randomUUID();
      const relabel = (value: unknown): unknown => value === row.controllerBootId ? other
        : Array.isArray(value) ? value.map(relabel)
        : value !== null && typeof value === "object" ? Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, relabel(entry)]))
        : value;
      return liveWarmSessionOwnerRetryAt({ owner: { ...row, controllerBootId: other, failureDetail: relabel(row.failureDetail) },
        finishedAt: ownerFinishedAt, idleTimeoutMs: opts.idleTimeoutMs });
    };
    const waitOnOwner = (controllerBootId: string) => deferNativeControllerRecovery(fixture.db, { companyId, agentId,
      issueId: fixture.issueId, runId: successorRunId, retryAt: new Date(Date.now() + 5_000),
      waitingForOwner: { runId: fixture.runId, controllerBootId } });
    const requestHandover = (controllerBootId: string) => fixture.db.transaction(tx => notifyDeliveryWork(tx,
      DELIVERY_QUEUES.nativeWarmOwnerHandover, warmOwnerHandoverHint({ companyId, runId: fixture.runId, controllerBootId })));
    return {
      fixture, environmentId, providerLeaseId, ownerBootId, waitFromOtherController, waitOnOwner, requestHandover,
      collectAttempts: () => collectAttempts, closeAttempts: () => closeAttempts,
      setFailCollect: (value: boolean) => { failCollect = value; },
      release: async () => {
        failCollect = false;
        if (opts.probeFailure) transport.close = originalClose;
        await fixture.db.update(issues).set({ executionRunId: null, status: "done" }).where(eq(issues.id, fixture.issueId));
        await closeWarmNativeSessionsForEnvironment({ environmentId, reason: "fixture cleanup" });
      },
    };
  }

  // Case B: the process-verification probe throws past its retries; when the peer asks, the
  // holder releases the session instead of holding silently.
  it("releases the session to a waiting peer when its process probe fails past the retries", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-PROBE-HANDOVER", { idleTimeoutMs: 250, probeFailure: true });
    const { waitFromOtherController, waitOnOwner, closeAttempts, ownerBootId } = owner;
    try {
      await waitForCondition("probe retries exhausted", () => closeAttempts() === WARM_IDLE_CLOSE_MAX_RETRIES + 1
        && readNativeSessionIdleWork() === "present", 20_000);
      const attemptsBeforeRequest = closeAttempts();
      expect(await waitFromOtherController()).toBeInstanceOf(Date);
      await waitOnOwner(ownerBootId);
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 6_000, interval: 100 });
      expect(closeAttempts()).toBeGreaterThan(attemptsBeforeRequest);
      await vi.waitFor(async () => expect(await waitFromOtherController()).toBeNull(), { timeout: 5_000, interval: 100 });
      // The release is recorded as closed for the peer, and marked unverified: the Runner was not proven stopped.
      const [released] = await owner.fixture.db.select({ failureDetail: nativeRunFinalizations.failureDetail })
        .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, owner.fixture.runId));
      expect((released?.failureDetail as { warmSessionClosed?: Record<string, unknown> } | null)?.warmSessionClosed)
        .toMatchObject({ controllerBootId: ownerBootId, processUnverified: true, reason: "process_verification_unavailable" });
    } finally {
      await owner.release();
    }
    expect(readNativeSessionIdleWork()).toBe("none");
  }, 60_000);

  // Case C: after the idle close and a first hand-over close both gave up, a later hand-over
  // request must run a close again, not be counted as handed over while nothing happens.
  it("does not swallow a later hand-over request after the close has given up", async () => {
    const owner = await idleOwnerWithWaitingSuccessor("WARM-GIVEN-UP-HANDOVER", { idleTimeoutMs: 2_000, collectFailure: true });
    const { waitFromOtherController, waitOnOwner, requestHandover, collectAttempts, ownerBootId, setFailCollect } = owner;
    try {
      // The idle close fails until it gives up, keeping the owner.
      await waitForCondition("idle close gave up", () => collectAttempts() === WARM_IDLE_CLOSE_MAX_RETRIES + 1
        && readNativeSessionIdleWork() === "present", 20_000);
      expect(await waitFromOtherController()).toBeInstanceOf(Date);
      // A first hand-over request arms a close that runs and fails; it gives up again.
      await waitOnOwner(ownerBootId);
      await waitForCondition("hand-over close gave up", () => collectAttempts() === WARM_IDLE_CLOSE_MAX_RETRIES + 2, 15_000);
      expect(readNativeSessionIdleWork()).toBe("present");
      // The close fault clears, and a later hand-over request asks again.
      setFailCollect(false);
      await requestHandover(ownerBootId);
      // Required: the holder re-arms a close that runs, which now succeeds and releases the
      // session, so the peer stops waiting. On the base this request is a silent no-op.
      await vi.waitFor(() => expect(readNativeSessionIdleWork()).toBe("none"), { timeout: 6_000, interval: 100 });
      await vi.waitFor(async () => expect(await waitFromOtherController()).toBeNull(), { timeout: 5_000, interval: 100 });
      // A close that ran and succeeded is recorded as closed with no unverified marker.
      const [closed] = await owner.fixture.db.select({ failureDetail: nativeRunFinalizations.failureDetail })
        .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, owner.fixture.runId));
      const record = (closed?.failureDetail as { warmSessionClosed?: Record<string, unknown> } | null)?.warmSessionClosed;
      expect(record?.controllerBootId).toBe(ownerBootId);
      expect(record?.processUnverified).toBeUndefined();
    } finally {
      await owner.release();
    }
    expect(readNativeSessionIdleWork()).toBe("none");
  }, 60_000);
});

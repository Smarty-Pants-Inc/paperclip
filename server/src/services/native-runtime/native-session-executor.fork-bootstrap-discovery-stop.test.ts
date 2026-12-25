import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { setHostProcessRestriction } from "@paperclipai/adapter-utils/host-process-policy";
import { heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";

// Fork-only: a native session bootstrap waits for a tool-discovery slot instead of failing with 503
// tool_discovery_busy. Stop and lease loss never cancel that wait: a fresh start keeps the pre-wait slow-startup
// path (Stop waits for startup, then stays pending and is delivered again after startup ends), and a reused local warm
// session is not stranded busy when its lease is lost while its bootstrap waits. A backend construction that outlives
// its startup does not join the queue after the startup's discovery abort has fired.
type FakeSession = { cancel: ReturnType<typeof vi.fn>; snapshot: () => Promise<unknown> };
const captured = vi.hoisted(() => ({
  backend: 0,
  execute: undefined as undefined | ((options: { onSession?: (session: FakeSession) => Promise<void> | void; existingSession?: unknown }) => Promise<unknown>),
  /** Runs inside each wake-binding read, before it resolves; a test can hold a read here. */
  wakeRead: undefined as undefined | ((runId: string) => Promise<void>),
}));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const original = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  return {
    ...original,
    createNativeSessionBackend: () => {
      captured.backend += 1;
      return { kind: "test" };
    },
    createRunnerdCodexTransport: () => ({ transport: {} }),
    executeNativeSession: (options: Parameters<typeof original.executeNativeSession>[0]) => captured.execute
      ? captured.execute(options as never)
      : original.executeNativeSession(options),
  };
});
vi.mock("./native-codex-runner.js", () => ({
  resolvePaperclipRunnerBinary: () => "/tmp/paperclip-runnerd",
  resolvePaperclipRunnerBinaryAsync: async () => "/tmp/paperclip-runnerd",
  resolveRemotePaperclipRunnerBinary: async (input: { configuredPath?: string | null }) => input.configuredPath || "/tmp/paperclip-runnerd",
  verifiedBundledRemoteRunnerBinary: async () =>
    (await import("../../vendor/paperclip-runner/index.js")).bundledRemoteRunnerBinary(),
}));
vi.mock("./current-wake-comments.js", async importOriginal => ({
  ...await importOriginal<typeof import("./current-wake-comments.js")>(),
  resolveCurrentWakeCommentsBinding: async (_db: unknown, binding: { runId: string }) => {
    await captured.wakeRead?.(binding.runId);
    return null;
  },
  assertCurrentWakeCommentsRead: async () => undefined,
}));
vi.mock("./native-runner-file-handoff.js", async importOriginal => ({
  ...await importOriginal<typeof import("./native-runner-file-handoff.js")>(),
  stageNativeRunnerWakeAttachments: async () => ({ attachments: [], cleanup: async () => undefined }),
}));
vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(),
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:3100",
}));
// The durable Stop records its intent and acknowledgement audits; the audit store is not under test.
vi.mock("../activity-log.js", async importOriginal => ({
  ...await importOriginal<typeof import("../activity-log.js")>(),
  logActivity: async () => undefined,
  publishPluginDomainEvent: async () => undefined,
  persistActivity: async (_db: unknown, input: { action: string }) => ({
    activity: { id: input.action === "native.cancellation_intent_recorded" ? "intent-audit" : "ack-audit" },
    publication: { companyId: "company", payload: { action: input.action }, pluginEvent: null },
  }),
  publishActivity: () => undefined,
}));
// The warm case completes a first turn; usage accounting and wake anchoring are not under test.
vi.mock("../usage-receipts.js", async importOriginal => ({
  ...await importOriginal<typeof import("../usage-receipts.js")>(),
  createRunUsageRecorder: async () => ({ capture: async (receipt: unknown) => receipt,
    complete: async () => ({ complete: true }), persistFailure: async () => undefined }),
}));
vi.mock("./native-usage-delivery.js", () => ({
  createNativeUsageDelivery: async () => ({ capture: async () => undefined }),
}));
vi.mock("./native-run-wake-anchor.js", () => ({ readNativeRunWakeRequestedAtMs: async () => null }));
vi.mock("../issue-recovery-actions.js", () => ({
  issueRecoveryActionService: () => ({ upsertSourceScoped: async () => ({}) }),
}));
import * as controllerRecovery from "./native-controller-recovery.js";
import * as nativeLeaseRenewal from "./native-execution-lease.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";
import {
  cancelNativeSession,
  closeIdleWarmNativeSessionsForRestart,
  executePaperclipNativeSession,
  idleWarmNativeSessionOwners,
  nativeSessionScopeInitializing,
  scopedRunnerdStateRoot,
} from "./native-session-executor.js";
import { ToolDiscoveryBusyError, toolDiscoveryScheduler, type ToolDiscoveryAdmission } from "../tool-discovery-scheduler.js";
import type { ToolGatewayService } from "../tool-gateway.js";

let workspaceRoot = "";
const execution = (suffix: string) => ({
  schema: "paperclip.native-execution-input.v1",
  provider: { kind: "codex", model: null },
  binding: { companyId: `company-${suffix}`, runId: `run-${suffix}`, issueId: "issue", agentId: `agent-${suffix}`,
    executionWorkspaceId: `workspace-${suffix}` },
  task: { identifier: "PAP-NATIVE", title: "Bootstrap", description: null, prompt: "Start.", workMode: "standard" },
  workspace: { cwd: workspaceRoot, repoUrl: null, repoRef: null, branchName: null },
  session: { normalizedSessionId: `session-${suffix}`, driverKind: "codex_app_server", protocolVersion: 1,
    lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
  completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
    contract: { revision: "1", objective: "Bootstrap.", criteria: [{ id: "objective", requirement: "Done." }] } },
  interactionResponses: [],
  credentialBindings: [],
}) as NativeExecutionInputV1;

/** The run's coordinator, run and issue rows, shared by the executor and the durable Stop. The run row keeps the
 * result JSON each write leaves, so the startup owner reads the intent the Stop caller recorded. */
function runDb(current: NativeExecutionInputV1, coordinator: Record<string, unknown> = {}) {
  const { binding } = current;
  let resultJson: Record<string, unknown> = {};
  const cancellations: Array<Record<string, unknown>> = [];
  const rowsFor = (table: unknown) => table === nativeRunFinalizations
    ? [{ runId: binding.runId, companyId: binding.companyId, issueId: binding.issueId, phase: "observed", attempt: 0,
      leaseOwner: null, leaseExpiresAt: null, resultId: null, assessmentId: null, ...coordinator }]
    : table === heartbeatRuns
      ? [{ id: binding.runId, agentId: binding.agentId, companyId: binding.companyId, nativeIssueId: binding.issueId,
        nativeSessionId: current.session.normalizedSessionId, runnerInstanceId: "runner",
        completionContractId: current.completionContract.id, completionContractSha256: current.completionContract.sha256,
        resultJson, runnerProfileJson: {}, runtimeMode: "native", status: "running", contextSnapshot: {} }]
      : table === issues
        ? [{ id: binding.issueId, companyId: binding.companyId, assigneeAgentId: binding.agentId, status: "in_progress",
          statusVersion: 3, lastStatusDecisionId: null, executionRunId: binding.runId, checkoutRunId: null }]
        : [];
  const select = () => ({
    from: (table: unknown) => {
      const rows = () => rowsFor(table);
      const query = { then: (resolve: (rows: unknown[]) => unknown, reject?: (error: unknown) => unknown) =>
        Promise.resolve(rows()).then(resolve, reject),
      leftJoin: () => query, innerJoin: () => query, where: () => query, orderBy: () => query, for: () => query,
      limit: () => Promise.resolve(rows()) };
      return query;
    },
  });
  const update = (table: unknown) => ({ set: (values: Record<string, unknown>) => ({ where: () => {
    // Plain result JSON replaces the row's; SQL expressions (merges) are not evaluated here.
    if (table === heartbeatRuns && values.resultJson && Object.getPrototypeOf(values.resultJson) === Object.prototype) {
      resultJson = values.resultJson as Record<string, unknown>;
      if (resultJson.nativeCancellation) cancellations.push(resultJson.nativeCancellation as Record<string, unknown>);
    }
    return Object.assign(Promise.resolve([]),
      { returning: () => Promise.resolve([{ id: binding.runId, runId: binding.runId, nextEventSeq: 2 }]) });
  } }) });
  const insert = () => ({ values: (values: Record<string, unknown>) => {
    const query = { returning: async () => [values], onConflictDoUpdate: () => query, onConflictDoNothing: () => query,
      then: Promise.resolve([values]).then.bind(Promise.resolve([values])) };
    return query;
  } });
  const transaction = async (operation: (transaction: Db) => Promise<unknown>) => operation(tx as unknown as Db);
  const tx = { insert, execute: async () => [], select, update, transaction };
  const db = { insert, select, update, execute: async () => [], transaction } as unknown as Db;
  return { db, cancellation: () => resultJson.nativeCancellation as Record<string, unknown> | undefined,
    /** Every Stop intent state the run row was written with, in order. */
    cancellations: () => cancellations.map(({ dispatchState, dispatched, beforeProviderTurn }) =>
      ({ dispatchState, dispatched, beforeProviderTurn })) };
}

/** A gateway whose listing goes through the real process scheduler with the caller's admission and signal. */
function schedulingGateway(onListed: (input: { signal?: AbortSignal; discoveryAdmission?: ToolDiscoveryAdmission }) => void,
  onStarted: () => void) {
  return {
    listToolsForNamedGateway: (input: { signal?: AbortSignal; discoveryAdmission?: ToolDiscoveryAdmission }) => {
      const listing = toolDiscoveryScheduler.run(async () => { onStarted(); return []; }, input.signal, input.discoveryAdmission);
      onListed(input);
      return listing;
    },
  } as unknown as ToolGatewayService;
}

/** Fill both slots and all but one place of the default queue (2 active + 31 queued) with held listings. */
function nearlySaturateDiscovery(holders = 33) {
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  let started = 0;
  const blockers = Array.from({ length: holders }, () => toolDiscoveryScheduler.run(async () => { started += 1; await gate; }));
  return { release, blockers, started: () => started };
}

/** Queue membership, read from the scheduler's own admission: whether a default listing would be refused right now. */
async function queueIsFull() {
  const probe = new AbortController();
  const admitted = toolDiscoveryScheduler.run(async () => { throw new Error("probe must never start"); }, probe.signal);
  probe.abort(new Error("probe withdrawn"));
  const outcome = await admitted.then(() => "started", (error: unknown) => error);
  if (outcome instanceof ToolDiscoveryBusyError) return true;
  expect(outcome).toMatchObject({ message: "probe withdrawn" });
  return false;
}

/** A provider session double: cancel settles at once; the run ends only once it was cancelled. */
function sessionDouble(current: NativeExecutionInputV1) {
  let cancelled!: () => void;
  const ended = new Promise<void>(resolve => { cancelled = resolve; });
  const session: FakeSession = {
    cancel: vi.fn(() => { cancelled(); return { cleanup: Promise.resolve() }; }),
    snapshot: async () => ({ backendKind: "mock", sessionId: current.session.normalizedSessionId,
      identity: { ...current.binding, sessionId: current.session.normalizedSessionId } }),
  };
  return { session, ended };
}

let previousHome: string | undefined;
beforeAll(async () => {
  previousHome = process.env.PAPERCLIP_HOME;
  process.env.PAPERCLIP_HOME = await mkdtemp(join(tmpdir(), "paperclip-bootstrap-discovery-stop-"));
  workspaceRoot = join(process.env.PAPERCLIP_HOME, "workspace");
  await mkdir(workspaceRoot, { recursive: true });
});
afterAll(() => {
  if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = previousHome;
});
beforeEach(() => {
  captured.backend = 0;
  captured.execute = undefined;
  captured.wakeRead = undefined;
  vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
});

const assignedEnvironment = {
  PAPERCLIP_NATIVE_MCP_NAME: "paperclip-assigned",
  PAPERCLIP_NATIVE_MCP_URL: "http://127.0.0.1:3217/mcp/gateways/assigned-stop",
  PAPERCLIP_NATIVE_MCP_TOKEN: "private-stop-token",
};

// Upstream's warm attach (#25490) rebinds a rotated assigned-MCP token and skips rediscovery for a follow-up on the same
// assigned gateway, so a follow-up that must wait in the discovery queue names a different assigned MCP server.
const followUpEnvironment = { ...assignedEnvironment, PAPERCLIP_NATIVE_MCP_NAME: "paperclip-assigned-followup" };

/** Start a run whose bootstrap listing holds the last queue place. */
async function queuedBootstrap(current: NativeExecutionInputV1, persistence: ReturnType<typeof runDb>,
  extra: Record<string, unknown> = {}) {
  const saturated = nearlySaturateDiscovery();
  const listing = { started: 0, input: undefined as undefined | { signal?: AbortSignal; discoveryAdmission?: ToolDiscoveryAdmission } };
  registerAssignedMcpGateway(persistence.db, schedulingGateway(input => { listing.input = input; }, () => { listing.started += 1; }));
  await vi.waitFor(() => expect(saturated.started()).toBe(2));
  expect(await queueIsFull()).toBe(false); // one place left
  const running = executePaperclipNativeSession({
    db: persistence.db, execution: current, runnerInstanceId: "runner-discovery-stop", useRunnerd: true,
    runnerEnvironment: assignedEnvironment, ...extra,
  } as Parameters<typeof executePaperclipNativeSession>[0]).then(value => ({ value }), error => ({ error }));
  await Promise.race([
    running.then(outcome => { if (!listing.input) throw new Error(`run ended before its bootstrap listing: ${String((outcome as { error?: unknown }).error)}`); }),
    vi.waitFor(() => expect(listing.input).toBeDefined(), { timeout: 15_000 }),
  ]);
  expect(listing.input!.discoveryAdmission).toEqual({ wait: true });
  expect(await queueIsFull()).toBe(true); // the bootstrap holds the last place
  expect(listing.started).toBe(0);
  return { saturated, listing, running };
}

describe("durable Stop of a fresh native bootstrap waiting for a tool-discovery slot", () => {
  it("keeps the pre-wait slow-startup path: pending past the startup deadline, settled once the bootstrap proceeds", async () => {
    const current = execution("fresh-durable-stop");
    const persistence = runDb(current);
    captured.execute = async () => { throw new Error("a stopped fresh start must not open a provider session"); };
    const { saturated, listing, running } = await queuedBootstrap(current, persistence);
    try {
      // The durable overload, as the Stop route and the delivery worker call it.
      const stopStartedAt = performance.now();
      const stopped = await cancelNativeSession(current.binding.runId, "operator Stop", { db: persistence.db, scope: "run" })
        .then(value => ({ value }), error => ({ error }));
      // Stop does not reach the waiting listing: it waited its 30 s for startup, which never published.
      expect(performance.now() - stopStartedAt).toBeGreaterThanOrEqual(29_000);
      expect(stopped).toMatchObject({ error: { name: "NativeCancellationPendingRecoveryError" } });
      expect(persistence.cancellation()).toMatchObject({ dispatchState: "pending", scope: "run" });
      // The listing still waits in its place and has not started.
      expect(await queueIsFull()).toBe(true);
      expect(listing.started).toBe(0);
      expect(captured.backend).toBe(0);

      // A slot frees: the bootstrap lists and builds its backend, then the Stop fence ends startup before any
      // provider session, with Stop's own reason.
      saturated.release();
      const outcome = await running;
      expect(listing.started).toBe(1);
      expect(captured.backend).toBe(1);
      expect(outcome).toMatchObject({ error: { message: "native_cancellation_pending_recovery" } });
      // Pending, not acknowledged, until delivered again: the startup owner never published, so the redelivered Stop
      // (as the delivery worker sends it) is acknowledged as a no-op, exactly once.
      expect(persistence.cancellations().map(write => write.dispatchState)).toEqual(["pending"]);
      const redelivered = await cancelNativeSession(current.binding.runId, "operator Stop", { db: persistence.db, scope: "run" })
        .then(value => ({ value }), error => ({ error }));
      expect(redelivered).toMatchObject({ value: { dispatched: false } });
      expect(persistence.cancellations()).toEqual([
        { dispatchState: "pending", dispatched: false, beforeProviderTurn: undefined },
        { dispatchState: "acknowledged", dispatched: false, beforeProviderTurn: undefined },
      ]);
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
      await running;
    }
  }, 60_000);
});

describe("local lease loss of a reused warm session waiting for a tool-discovery slot", () => {
  it("does not strand the retained, contextless warm owner busy", async () => {
    const first = execution("warm-lease-loss-first");
    const warm = {
      ...first,
      provider: { kind: "opencode", model: "openai/test" },
      session: { ...first.session, normalizedSessionId: "session-warm-lease-loss", driverKind: "opencode_server",
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 } },
    } as NativeExecutionInputV1;
    const followUp = { ...warm, binding: { ...warm.binding, runId: "run-warm-lease-loss-second" } } as NativeExecutionInputV1;
    const close = vi.fn(async () => undefined);
    const { session } = sessionDouble(warm);
    const warmSession = Object.assign(session, { close });
    const result = { result: { summary: "done" }, terminal: { runTerminalState: "succeeded" }, turnId: "turn",
      normalizedSessionId: warm.session.normalizedSessionId, providerSessionId: "provider-warm-lease-loss", driverKind: "opencode_server",
      driverVersion: "1", nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    const existing: unknown[] = [];
    captured.execute = async options => {
      existing.push((options as { existingSession?: unknown }).existingSession);
      await options.onSession?.(warmSession);
      return result;
    };
    // The first run completes and retains its local warm owner (no execution context: per-run local target).
    const firstDb = runDb(warm);
    registerAssignedMcpGateway(firstDb.db, schedulingGateway(() => undefined, () => undefined));
    await executePaperclipNativeSession({ db: firstDb.db, execution: warm, runnerInstanceId: "runner-warm-lease-loss",
      useRunnerd: true, runnerEnvironment: assignedEnvironment } as Parameters<typeof executePaperclipNativeSession>[0]);
    expect(idleWarmNativeSessionOwners().map(owner => owner.normalizedSessionId)).toContain(warm.session.normalizedSessionId);
    // The Runner double writes no durable state; drop the empty state root so the follow-up's state check passes as it
    // would against a live local Runner that holds the retained owner.
    await rm(scopedRunnerdStateRoot(followUp), { recursive: true, force: true });

    // The follow-up claims the retained owner, then its bootstrap waits in a saturated discovery queue.
    let lost: (() => Promise<unknown>) | undefined;
    const originalRenewal = nativeLeaseRenewal.startNativeSessionExecutionLeaseRenewal;
    const renewal = vi.spyOn(nativeLeaseRenewal, "startNativeSessionExecutionLeaseRenewal").mockImplementation(input => {
      if (input.runId === followUp.binding.runId) lost = () => Promise.resolve(input.onLost());
      return originalRenewal(input);
    });
    const persistence = runDb(followUp);
    const { saturated, listing, running } = await queuedBootstrap(followUp, persistence, { runnerEnvironment: followUpEnvironment });
    try {
      expect(lost).toBeDefined();
      expect(idleWarmNativeSessionOwners().map(owner => owner.normalizedSessionId)).not.toContain(warm.session.normalizedSessionId);
      // The actual local lease-loss callback. It does not take the waiting listing out of the queue.
      const losing = lost!().then(value => ({ value }), error => ({ error }));
      await new Promise(resolve => setTimeout(resolve, 250));
      expect(await queueIsFull()).toBe(true);
      expect(listing.started).toBe(0);

      saturated.release();
      const outcome = await running;
      expect(await losing).toHaveProperty("value");
      expect(listing.started).toBe(1);
      // The follow-up reused the retained owner; publication met the lease-loss Stop, which cancelled that handle.
      expect(existing).toEqual([undefined, warmSession]);
      expect(session.cancel).toHaveBeenCalledOnce();
      expect(outcome).toMatchObject({ error: { message: "native_finalization_missing: session returned no semantic result" } });
      // Not stranded: no retained owner is left busy, so idle retirement and reuse still reach it.
      const swept = await closeIdleWarmNativeSessionsForRestart();
      expect(swept.busy).toBe(0);
      expect(idleWarmNativeSessionOwners().map(owner => owner.normalizedSessionId)).not.toContain(warm.session.normalizedSessionId);
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
      await running;
      renewal.mockRestore();
      await closeIdleWarmNativeSessionsForRestart();
    }
  }, 60_000);
});

describe("a context-bearing backend construction that outlives its startup", () => {
  it("does not join a saturated discovery queue after startup end, and releases its initialization reservation", async () => {
    // A warm Codex follow-up: its startup gets an execution context and builds its backend inside the context's wait.
    // It names a different assigned MCP server, so upstream's warm-attach fast path (#25490) does not take it: it
    // constructs a backend. Its wake read is pre-resolved before construction, so the construction is held at its
    // host-process policy read instead (local Codex; production reads instance settings there), which it makes after
    // reading its startup's discovery signal and taking the initialization reservation, and before discovery.
    const first = execution("late-construction-first");
    const warm = {
      ...first,
      session: { ...first.session, normalizedSessionId: "session-late-construction",
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 } },
    } as NativeExecutionInputV1;
    const followUp = { ...warm, binding: { ...warm.binding, runId: "run-late-construction-second" } } as NativeExecutionInputV1;
    const { session } = sessionDouble(warm);
    const warmSession = Object.assign(session, { close: vi.fn(async () => undefined) });
    const result = { result: { summary: "done" }, terminal: { runTerminalState: "succeeded" }, turnId: "turn",
      normalizedSessionId: warm.session.normalizedSessionId, providerSessionId: "provider-late-construction",
      driverKind: "codex_app_server", driverVersion: "1", nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
    captured.execute = async options => { await options.onSession?.(warmSession); return result; };
    const firstDb = runDb(warm);
    registerAssignedMcpGateway(firstDb.db, schedulingGateway(() => undefined, () => undefined));
    await executePaperclipNativeSession({ db: firstDb.db, execution: warm, runnerInstanceId: "runner-late-construction",
      useRunnerd: true, runnerEnvironment: assignedEnvironment } as Parameters<typeof executePaperclipNativeSession>[0]);
    expect(idleWarmNativeSessionOwners().map(owner => owner.normalizedSessionId)).toContain(warm.session.normalizedSessionId);
    await rm(scopedRunnerdStateRoot(followUp), { recursive: true, force: true });
    const backendsBefore = captured.backend;

    // A saturated queue: both slots and every queue place (2 active + 32 queued).
    const saturated = nearlySaturateDiscovery(34);
    const persistence = runDb(followUp);
    const listing = { started: 0, input: undefined as undefined | { signal?: AbortSignal } };
    registerAssignedMcpGateway(persistence.db, schedulingGateway(input => { listing.input = input; }, () => { listing.started += 1; }));
    // Hold the construction's pre-discovery host-process policy read (made while it holds the initialization reservation).
    let reachedRead!: () => void;
    const atRead = new Promise<void>(resolve => { reachedRead = resolve; });
    let releaseRead!: () => void;
    const readHeld = new Promise<void>(resolve => { releaseRead = resolve; });
    let held = false;
    const restoreRestriction = setHostProcessRestriction(async () => {
      if (!held && nativeSessionScopeInitializing(followUp)) {
        held = true;
        reachedRead();
        await readHeld;
      }
      return false;
    });
    let running: Promise<{ value?: unknown; error?: unknown }> | undefined;
    try {
      await vi.waitFor(() => expect(saturated.started()).toBe(2));
      expect(await queueIsFull()).toBe(true);
      running = executePaperclipNativeSession({
        db: persistence.db, execution: followUp, runnerInstanceId: "runner-late-construction", useRunnerd: true,
        runnerEnvironment: followUpEnvironment,
      } as Parameters<typeof executePaperclipNativeSession>[0]).then(value => ({ value }), error => ({ error }));
      await Promise.race([atRead, running.then(outcome => {
        throw new Error(`run ended before its backend construction: ${String(outcome.error)}`);
      })]);
      expect(nativeSessionScopeInitializing(followUp)).toBe(true);

      // Stop rejects the outer context wait; the startup ends and its cleanup fires the discovery abort while the
      // construction is still reading.
      const stopped = await cancelNativeSession(followUp.binding.runId, "operator Stop", { db: persistence.db, scope: "run" })
        .then(value => ({ value }), error => ({ error }));
      expect(stopped).toBeDefined();
      const outcome = await running;
      expect(outcome).toHaveProperty("error");
      expect(listing.input).toBeUndefined();

      // The construction resumes after startup end: it must not enter (or start) a listing, and must release the
      // initialization reservation instead of waiting behind the saturated queue.
      releaseRead();
      await vi.waitFor(() => expect(nativeSessionScopeInitializing(followUp)).toBe(false), { timeout: 5_000 });
      expect(listing.input).toBeUndefined();
      expect(listing.started).toBe(0);
      expect(captured.backend).toBe(backendsBefore);
      expect(await queueIsFull()).toBe(true);
      expect(saturated.started()).toBe(2);
    } finally {
      restoreRestriction();
      releaseRead();
      saturated.release();
      await Promise.allSettled(saturated.blockers);
      await running;
      await closeIdleWarmNativeSessionsForRestart();
    }
  }, 60_000);
});

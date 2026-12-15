import { mkdir, mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";

// Fork-only: a native session bootstrap waits for a tool-discovery slot. Stop takes a fresh start's waiting listing
// out of the queue, but a restart reattachment keeps the pre-wait Stop semantics: its Runner may already have worked,
// so Stop waits for the reattachment to publish and, past its deadline, leaves its durable intent pending for the
// late handle. Lease loss, Stop after publication (Hindsight Pages) and a replacement bootstrap's own deadline still
// release a waiting listing.
type FakeSession = { cancel: ReturnType<typeof vi.fn>; snapshot: () => Promise<unknown> };
const captured = vi.hoisted(() => ({
  backend: 0,
  execute: undefined as undefined | ((options: { onSession?: (session: FakeSession) => Promise<void> | void }) => Promise<unknown>),
  pages: undefined as undefined | ((input: { discovery?: { admission?: unknown; signal?: AbortSignal } }) => Promise<string | null>),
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
  resolveCurrentWakeCommentsBinding: async () => null,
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
vi.mock("../issue-recovery-actions.js", () => ({
  issueRecoveryActionService: () => ({ upsertSourceScoped: async () => ({}) }),
}));
// Pages needs a remote sandbox to list for real; the executor's wiring (what admission and signal it passes) is under
// test here, so the controller is replaced by a listing the test controls when a case sets one.
vi.mock("./hindsight-pages-controller.js", async importOriginal => {
  const original = await importOriginal<typeof import("./hindsight-pages-controller.js")>();
  return {
    ...original,
    prepareHindsightPagesTurnInput: (input: Parameters<typeof original.prepareHindsightPagesTurnInput>[0]) => captured.pages
      ? captured.pages(input)
      : original.prepareHindsightPagesTurnInput(input),
  };
});

import * as controllerRecovery from "./native-controller-recovery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";
import {
  cancelNativeSession,
  detachNativeSessionsForRestart,
  executePaperclipNativeSession,
  nativeBootstrapDiscoverySignal,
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
  const tx = { insert, execute: async () => [], select, update };
  const db = { insert, select, update, execute: async () => [], transaction: async (operation: (transaction: Db) => Promise<unknown>) =>
    operation(tx as unknown as Db) } as unknown as Db;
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
  process.env.PAPERCLIP_HOME = await mkdtemp(join(tmpdir(), "paperclip-bootstrap-discovery-reattach-stop-"));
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
  captured.pages = undefined;
  vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
});

const assignedEnvironment = {
  PAPERCLIP_NATIVE_MCP_NAME: "paperclip-assigned",
  PAPERCLIP_NATIVE_MCP_URL: "http://127.0.0.1:3217/mcp/gateways/assigned-reattach-stop",
  PAPERCLIP_NATIVE_MCP_TOKEN: "private-reattach-stop-token",
};

/** The restart claim this controller holds after a restart: same lease owner, boot, pid and generation. */
async function restartClaim(current: NativeExecutionInputV1) {
  return {
    coordinator: { leaseOwner: "restarted-controller", controllerBootId: (await currentNativeControllerIdentity()).bootId,
      controllerPid: process.pid, controllerGeneration: 2 },
    input: { leaseOwner: "restarted-controller",
      restartRecovery: { kind: "reattach_existing_runner", runId: current.binding.runId, leaseOwner: "restarted-controller",
        controllerGeneration: 2, providerAttempt: 2, restartKind: "hard", recoveryRequestId: null,
        process: { pid: 2_147_483_000, processGroupId: null, startedAt: "2026-12-15T03:14:25.000Z" } } },
  };
}

/** Start a restart reattachment whose bootstrap listing holds the last queue place. */
async function queuedReattachment(suffix: string) {
  const current = execution(suffix);
  const claim = await restartClaim(current);
  const persistence = runDb(current, claim.coordinator);
  const saturated = nearlySaturateDiscovery();
  const listing = { started: 0, input: undefined as undefined | { signal?: AbortSignal; discoveryAdmission?: ToolDiscoveryAdmission } };
  registerAssignedMcpGateway(persistence.db, schedulingGateway(input => { listing.input = input; }, () => { listing.started += 1; }));
  await vi.waitFor(() => expect(saturated.started()).toBe(2));
  expect(await queueIsFull()).toBe(false); // one place left
  const running = executePaperclipNativeSession({
    db: persistence.db, execution: current, runnerInstanceId: "runner-reattach-stop", useRunnerd: true,
    runnerEnvironment: assignedEnvironment, ...claim.input,
  } as Parameters<typeof executePaperclipNativeSession>[0]).then(value => ({ value }), error => ({ error }));
  await Promise.race([
    running.then(outcome => { if (!listing.input) throw new Error(`run ended before its bootstrap listing: ${String((outcome as { error?: unknown }).error)}`); }),
    vi.waitFor(() => expect(listing.input).toBeDefined(), { timeout: 15_000 }),
  ]);
  expect(listing.input!.discoveryAdmission).toEqual({ wait: true });
  expect(await queueIsFull()).toBe(true); // the reattachment holds the last place
  expect(listing.started).toBe(0);
  return { current, persistence, saturated, listing, running };
}

describe("durable Stop of a restart reattachment waiting for a tool-discovery slot", () => {
  it("keeps its intent pending past the startup deadline, then the published reattachment stops its Runner", async () => {
    const { current, persistence, saturated, listing, running } = await queuedReattachment("reattach-durable-stop");
    const { session, ended } = sessionDouble(current);
    captured.execute = async options => {
      await options.onSession?.(session);
      await ended;
      throw new Error("a stopped reattachment must not reach prompt submission");
    };
    try {
      // The durable overload, as the Stop route and the delivery worker call it.
      const stopStartedAt = performance.now();
      const stopped = await cancelNativeSession(current.binding.runId, "operator Stop", { db: persistence.db, scope: "run" })
        .then(value => ({ value }), error => ({ error }));
      // The pre-wait slow-startup path: Stop waited its 30 s for the reattachment, which never published.
      expect(performance.now() - stopStartedAt).toBeGreaterThanOrEqual(29_000);
      expect(stopped).toMatchObject({ error: { name: "NativeCancellationPendingRecoveryError" } });
      // Not acknowledged as a no-op: pending is what the delivery worker and the late startup owner redeliver.
      expect(persistence.cancellation()).toMatchObject({ dispatchState: "pending", scope: "run" });
      // The reattachment's listing still waits in its place (Stop did not take it out) and has not started.
      expect(await queueIsFull()).toBe(true);
      expect(listing.started).toBe(0);
      expect(captured.backend).toBe(0);

      // A slot frees: the reattachment lists, builds its backend and publishes its handle. The startup owner reads the
      // pending intent and redelivers it against that handle, which stops the existing Runner.
      saturated.release();
      const outcome = await running;
      expect(listing.started).toBe(1);
      expect(captured.backend).toBe(1);
      expect(session.cancel).toHaveBeenCalledOnce();
      // Exactly one acknowledgement, written after the handle was cancelled: dispatched, not a no-op.
      const writes = persistence.cancellations();
      expect(writes.map(write => write.dispatchState)).toEqual(["pending", "acknowledged"]);
      expect(writes[1]).toEqual({ dispatchState: "acknowledged", dispatched: true, beforeProviderTurn: undefined });
      expect(outcome).toHaveProperty("error");
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
      await running;
    }
  }, 60_000);

  it("leaves the queue without taking a slot when a restart preparation's owner is lost", async () => {
    const { current, saturated, listing, running } = await queuedReattachment("reattach-owner-lost");
    try {
      // The remote restart preparation's lease-loss callback (heartbeat recovery), not the executor's own handler.
      const detached = await detachNativeSessionsForRestart([current.binding.runId], "restarted-controller", { ownerLost: true });
      expect(detached.pendingRunIds).toEqual([]);
      // Both slots are still held, yet the place is open again: the listing left the queue.
      expect(saturated.started()).toBe(2);
      expect(await queueIsFull()).toBe(false);
      expect(await running).toHaveProperty("error");
      expect(captured.backend).toBe(0);
      saturated.release();
      await Promise.all(saturated.blockers);
      expect(listing.started).toBe(0);
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
      await running;
    }
  }, 45_000);
});

describe("Hindsight Pages listing still queued after the session publishes", () => {
  it("leaves the queue on Stop after publication", async () => {
    const current = execution("pages-after-publication");
    const persistence = runDb(current);
    const saturated = nearlySaturateDiscovery();
    let pagesSignal: AbortSignal | undefined, pagesStarted = 0;
    let pagesListing: Promise<unknown> | undefined;
    // The listing is queued in the background: the run publishes its session while it waits.
    captured.pages = async input => {
      pagesSignal = input.discovery?.signal;
      pagesListing = toolDiscoveryScheduler.run(async () => { pagesStarted += 1; }, input.discovery?.signal,
        input.discovery?.admission as ToolDiscoveryAdmission | undefined).catch(error => error);
      return null;
    };
    const { session, ended } = sessionDouble(current);
    let published!: () => void;
    const publication = new Promise<void>(resolve => { published = resolve; });
    captured.execute = async options => {
      await options.onSession?.(session);
      published();
      await ended;
      throw new Error("stopped");
    };
    let running: Promise<unknown> | undefined;
    try {
      await vi.waitFor(() => expect(saturated.started()).toBe(2));
      running = executePaperclipNativeSession({ db: persistence.db, execution: current, runnerInstanceId: "runner-pages-stop",
        useRunnerd: true } as Parameters<typeof executePaperclipNativeSession>[0]).catch(error => error);
      await Promise.race([publication, running.then(error => { throw new Error(`run ended before publication: ${String(error)}`); })]);
      expect(pagesSignal).toBeInstanceOf(AbortSignal);
      expect(pagesSignal!.aborted).toBe(false);
      expect(await queueIsFull()).toBe(true); // the Pages listing holds the last place

      await cancelNativeSession(current.binding.runId, "person stop");
      expect(session.cancel).toHaveBeenCalledOnce();
      expect(pagesSignal!.aborted).toBe(true);
      expect(await pagesListing).toMatchObject({ name: "NativeCancellationPendingRecoveryError" });
      // Both slots still held; the place is open again.
      expect(saturated.started()).toBe(2);
      expect(await queueIsFull()).toBe(false);
      saturated.release();
      await Promise.all(saturated.blockers);
      expect(pagesStarted).toBe(0);
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
      await running;
    }
  }, 45_000);
});

describe("bootstrap discovery signal of a replacement built after startup", () => {
  it("forwards the replacement's own signal when no startup is live, and drops a completed context", () => {
    const replacement = new AbortController();
    const completedContext = { signal: AbortSignal.abort(new Error("native_execution_startup_completed")) };
    const signal = nativeBootstrapDiscoverySignal("run-replacement-no-startup", completedContext as never, replacement.signal);
    expect(signal).toBe(replacement.signal);
    expect(signal!.aborted).toBe(false);
    replacement.abort(new Error("native session replacement bootstrap timed out"));
    expect(signal!.aborted).toBe(true);
  });

  it("composes the replacement's signal with a live execution context", () => {
    const replacement = new AbortController(), context = new AbortController();
    const signal = nativeBootstrapDiscoverySignal("run-replacement-context", { signal: context.signal } as never, replacement.signal);
    expect(signal!.aborted).toBe(false);
    context.abort(new Error("native_session_lease_lost"));
    expect(signal!.aborted).toBe(true);
    expect(signal!.reason).toMatchObject({ message: "native_session_lease_lost" });
  });
});

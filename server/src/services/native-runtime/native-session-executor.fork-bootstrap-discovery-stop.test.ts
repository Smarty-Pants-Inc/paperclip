import { mkdir, mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";

// Fork-only: a native session bootstrap waits for a tool-discovery slot instead of
// failing with 503 tool_discovery_busy. Stop must still take it out of that queue on
// every bootstrap path, not only when a warm-recovery execution context exists.
const captured = vi.hoisted(() => ({ backend: 0 }));

vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>(),
  createNativeSessionBackend: () => {
    captured.backend += 1;
    return { kind: "test" };
  },
  createRunnerdCodexTransport: () => ({ transport: {} }),
}));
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
// Wake attachments are not under test: stage none.
vi.mock("./native-runner-file-handoff.js", async importOriginal => ({
  ...await importOriginal<typeof import("./native-runner-file-handoff.js")>(),
  stageNativeRunnerWakeAttachments: async () => ({ attachments: [], cleanup: async () => undefined }),
}));
vi.mock("../../runtime-api.js", async importOriginal => ({
  ...await importOriginal<typeof import("../../runtime-api.js")>(),
  resolveLocalRuntimeApiUrl: () => "http://127.0.0.1:3100",
}));

import * as controllerRecovery from "./native-controller-recovery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { registerAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { prepareHindsightPagesTurnInput } from "./hindsight-pages-controller.js";
import { cancelNativeSession, executePaperclipNativeSession } from "./native-session-executor.js";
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

/** The run's own coordinator, run and issue rows; every other read is empty and writes succeed. */
function runDb(current: NativeExecutionInputV1, coordinator: Record<string, unknown> = {}): Db {
  const { binding } = current;
  const rowsFor = (table: unknown) => table === nativeRunFinalizations
    ? [{ runId: binding.runId, companyId: binding.companyId, issueId: binding.issueId, phase: "observed", attempt: 0,
      leaseOwner: null, leaseExpiresAt: null, resultId: null, ...coordinator }]
    : table === heartbeatRuns
      ? [{ id: binding.runId, agentId: binding.agentId, companyId: binding.companyId, nativeIssueId: binding.issueId,
        nativeSessionId: current.session.normalizedSessionId, runnerInstanceId: "runner",
        completionContractId: current.completionContract.id, completionContractSha256: current.completionContract.sha256,
        resultJson: {}, runnerProfileJson: {}, runtimeMode: "native", status: "running" }]
      : table === issues
        ? [{ id: binding.issueId, companyId: binding.companyId, assigneeAgentId: binding.agentId, status: "in_progress",
          executionRunId: binding.runId, checkoutRunId: null }]
        : [];
  const select = () => ({
    from: (table: unknown) => {
      const rows = rowsFor(table);
      const query = { then: Promise.resolve(rows).then.bind(Promise.resolve(rows)),
        leftJoin: () => query, innerJoin: () => query, where: () => query, orderBy: () => query, for: () => query, limit: () => query };
      return query;
    },
  });
  const update = () => ({ set: () => ({ where: () => Object.assign(Promise.resolve([]),
    { returning: () => Promise.resolve([{ runId: binding.runId, nextEventSeq: 2 }]) }) }) });
  const insert = () => ({ values: (values: Record<string, unknown>) => {
    const query = { returning: async () => [values], onConflictDoUpdate: () => query, onConflictDoNothing: () => query,
      then: Promise.resolve([values]).then.bind(Promise.resolve([values])) };
    return query;
  } });
  const tx = { insert, execute: async () => [], select, update };
  return { insert, select, update, transaction: async (operation: (transaction: Db) => Promise<unknown>) =>
    operation(tx as unknown as Db) } as unknown as Db;
}

/** A gateway whose listing goes through the real process scheduler with the caller's admission and signal. */
function schedulingGateway(onListed: (input: { signal?: AbortSignal; discoveryAdmission?: ToolDiscoveryAdmission }) => void,
  onStarted: () => void) {
  return {
    listToolsForNamedGateway: (input: { signal?: AbortSignal; discoveryAdmission?: ToolDiscoveryAdmission }) => {
      // run() enqueues synchronously, so the job is in the scheduler's queue when onListed fires.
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

/** Queue membership, read from the scheduler's own admission: whether a default listing would be refused right now.
 * An admitted probe is withdrawn at once (aborted while queued), so it never runs or keeps a place. */
async function queueIsFull() {
  const probe = new AbortController();
  const admitted = toolDiscoveryScheduler.run(async () => { throw new Error("probe must never start"); }, probe.signal);
  probe.abort(new Error("probe withdrawn"));
  const outcome = await admitted.then(() => "started", (error: unknown) => error);
  if (outcome instanceof ToolDiscoveryBusyError) return true;
  expect(outcome).toMatchObject({ message: "probe withdrawn" });
  return false;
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
  vi.spyOn(controllerRecovery, "resolveNativeControllerRecovery").mockResolvedValue({ kind: "no_prior_execution" });
});

const assignedEnvironment = {
  PAPERCLIP_NATIVE_MCP_NAME: "paperclip-assigned",
  PAPERCLIP_NATIVE_MCP_URL: "http://127.0.0.1:3217/mcp/gateways/assigned-stop",
  PAPERCLIP_NATIVE_MCP_TOKEN: "private-stop-token",
};

// A local target never opens a warm-recovery execution context (only remote sandbox plug-in tasks do), so both cases
// depend on the startup's own cancellation alone.
describe("Stop of a native bootstrap waiting for a tool-discovery slot (no execution context)", () => {
  it.each([
    ["a fresh start", async (_current: NativeExecutionInputV1) => ({ coordinator: {}, input: {} })],
    // The restart claim this controller holds after a restart: same lease owner, boot, pid and generation.
    ["a restart reattachment", async (current: NativeExecutionInputV1) => ({ coordinator: { leaseOwner: "restarted-controller",
      controllerBootId: (await currentNativeControllerIdentity()).bootId, controllerPid: process.pid, controllerGeneration: 2 }, input: {
      leaseOwner: "restarted-controller",
      restartRecovery: { kind: "reattach_existing_runner", runId: current.binding.runId, leaseOwner: "restarted-controller",
        controllerGeneration: 2, providerAttempt: 2, restartKind: "hard", recoveryRequestId: null,
        process: { pid: 2_147_483_000, processGroupId: null, startedAt: "2026-12-15T03:14:25.000Z" } },
    } })],
  ] as const)("%s leaves the queue without taking a slot, and Stop meets its deadline", async (label, recovery) => {
    const current = execution(`discovery-stop-${label.length}`);
    const { coordinator, input: recoveryInput } = await recovery(current);
    const db = runDb(current, coordinator);
    const saturated = nearlySaturateDiscovery();
    let bootstrapStarted = 0;
    let listed: { signal?: AbortSignal; discoveryAdmission?: ToolDiscoveryAdmission } | undefined;
    registerAssignedMcpGateway(db, schedulingGateway(input => { listed = input; }, () => { bootstrapStarted += 1; }));
    let running: Promise<{ value: unknown } | { error: unknown }> | undefined;
    try {
      await vi.waitFor(() => expect(saturated.started()).toBe(2));
      expect(await queueIsFull()).toBe(false); // one place left

      running = executePaperclipNativeSession({
        db, execution: current, runnerInstanceId: "runner-discovery-stop", useRunnerd: true,
        runnerEnvironment: assignedEnvironment, ...recoveryInput,
      } as Parameters<typeof executePaperclipNativeSession>[0]).then(value => ({ value }), error => ({ error }));

      await Promise.race([
        running.then(outcome => { if (!listed) throw new Error(`run ended before its bootstrap listing: ${String((outcome as { error?: unknown }).error)}`); }),
        vi.waitFor(() => expect(listed).toBeDefined(), { timeout: 15_000 }),
      ]);
      expect(listed!.discoveryAdmission).toEqual({ wait: true });
      // The bootstrap holds the last queue place: the scheduler now refuses a default listing.
      expect(await queueIsFull()).toBe(true);
      expect(bootstrapStarted).toBe(0);

      const stopStartedAt = performance.now();
      const stopped = await cancelNativeSession(current.binding.runId, "person stop");
      const stopMs = performance.now() - stopStartedAt;
      // waitForNativeSessionStartup gives Stop 30 s; the queued bootstrap must not hold it.
      expect(stopMs).toBeLessThan(5_000);
      expect(stopped).toBe(false);
      // The bootstrap left the queue before any slot freed: the place is open again while both slots are still held.
      expect(saturated.started()).toBe(2);
      expect(await queueIsFull()).toBe(false);
      // The run rejects with Stop's own reason, which recovery already understands.
      expect(await running).toMatchObject({ error: { message: "native_cancellation_pending_recovery" } });
      expect(captured.backend).toBe(0);

      // Draining the queue never runs the stopped bootstrap's listing.
      saturated.release();
      await Promise.all(saturated.blockers);
      expect(saturated.started()).toBe(33);
      expect(bootstrapStarted).toBe(0);
      await expect(toolDiscoveryScheduler.run(async () => "free")).resolves.toBe("free");
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
      await running;
    }
  }, 45_000);
});

// Hindsight Pages lists the same gateway beside the bootstrap, recoveries included. A busy refusal there looked like an
// unreadable listing (scope "unknown"), which can suppress Pages and retire a box's generation. It now uses the same wait.
describe("Hindsight Pages bootstrap listing (fork wait admission)", () => {
  const pagesInput = (discovery: { admission?: ToolDiscoveryAdmission; signal?: AbortSignal }, listed: () => void,
    started: () => void = () => undefined) => {
    const log = { info: vi.fn(), warn: vi.fn() };
    const loadProgram = vi.fn(() => "test_program_unavailable");
    const gateway = schedulingGateway(() => listed(), started) as never;
    return { log, loadProgram, run: () => prepareHindsightPagesTurnInput({
      db: {} as Db, gateway: () => gateway, providerKind: "pi_rpc",
      target: { kind: "remote", transport: "sandbox", providerKey: "pages-provider", environmentId: "environment", leaseId: "lease",
        sandboxLeaseAcquisition: { providerLeaseId: "box" }, runner: {} as never },
      binding: { companyId: "company-pages", agentId: "agent-pages", runId: "run-pages" },
      assignedMcp: { url: "http://127.0.0.1:3217/mcp/gateways/pages-gateway", token: "private-pages-token" },
      log, providers: new Set(["pages-provider"]), loadProgram, discovery,
    }) };
  };
  const skipped = (log: { info: ReturnType<typeof vi.fn> }) =>
    log.info.mock.calls.map(([fields]) => (fields as { hindsightPages?: { skipped?: string } }).hindsightPages?.skipped).filter(Boolean);

  it("waits past a full queue instead of being refused, then reads the real tool list", async () => {
    const saturated = nearlySaturateDiscovery(34); // both slots and the whole default queue
    let listed = false, listingStarted = 0;
    const pages = pagesInput({ admission: { wait: true }, signal: new AbortController().signal }, () => { listed = true; },
      () => { listingStarted += 1; });
    try {
      await vi.waitFor(() => expect(saturated.started()).toBe(2));
      expect(await queueIsFull()).toBe(true);
      const result = pages.run();
      await vi.waitFor(() => expect(listed).toBe(true));
      expect(listingStarted).toBe(0);
      saturated.release();
      await expect(result).resolves.toBeNull();
      // The listing ran after the holders (a refused one never runs) and was not treated as unreadable.
      expect(listingStarted).toBe(1);
      expect(skipped(pages.log)).toEqual(["no_page_tool_pair"]);
      expect(pages.log.warn).not.toHaveBeenCalled();
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
    }
  });

  it("leaves the queue on the startup signal and neither guards nor publishes", async () => {
    const saturated = nearlySaturateDiscovery();
    const startup = new AbortController();
    let listed = false;
    const pages = pagesInput({ admission: { wait: true }, signal: startup.signal }, () => { listed = true; });
    try {
      await vi.waitFor(() => expect(saturated.started()).toBe(2));
      const result = pages.run();
      await vi.waitFor(() => expect(listed).toBe(true));
      expect(await queueIsFull()).toBe(true);
      startup.abort(new Error("native_cancellation_pending_recovery"));
      await expect(result).resolves.toBeNull();
      expect(saturated.started()).toBe(2);
      expect(await queueIsFull()).toBe(false); // left the queue without taking a slot
      expect(skipped(pages.log)).toEqual(["startup_cancelled"]);
      expect(pages.loadProgram).not.toHaveBeenCalled(); // no guard, no publication
    } finally {
      saturated.release();
      await Promise.allSettled(saturated.blockers);
    }
  });
});

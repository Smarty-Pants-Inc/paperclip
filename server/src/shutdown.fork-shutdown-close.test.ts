import { beforeAll, describe, expect, it, vi } from "vitest";
import type { Db } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSession, NativeSessionBackend } from "@paperclipai/paperclip-runner";

const sweepRuntime = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("@paperclipai/paperclip-runner", async importOriginal => ({
  ...await importOriginal<typeof import("@paperclipai/paperclip-runner")>(),
  executeNativeSession: sweepRuntime.execute,
}));
vi.mock("./services/native-runtime/current-wake-comments.js", async importOriginal => ({
  ...await importOriginal<typeof import("./services/native-runtime/current-wake-comments.js")>(),
  resolveCurrentWakeCommentsBinding: async () => null,
  assertCurrentWakeCommentsRead: async () => undefined,
}));
vi.mock("./services/native-runtime/native-controller-recovery.js", async importOriginal => ({
  ...await importOriginal<typeof import("./services/native-runtime/native-controller-recovery.js")>(),
  resolveNativeControllerRecovery: async () => ({ kind: "no_prior_execution" }),
}));
vi.mock("./services/usage-receipts.js", () => ({
  createRunUsageRecorder: async () => ({ capture: async (receipt: unknown) => receipt,
    complete: async () => ({ complete: true }), persistFailure: async () => undefined }),
}));
import {
  coordinateHeartbeatSchedulerShutdown,
  createPreDrainShutdownBudget,
  preDrainShutdownBudgetMs,
  preDrainStopsBudgetMs,
} from "./shutdown.js";

function stubLogger() {
  return { info: vi.fn(), error: vi.fn() };
}

describe("shutdown close budget", () => {
  it("reserves at least half of the configured pre-drain budget for session close", async () => {
    expect(preDrainShutdownBudgetMs({})).toBe(20_000);
    // Observe the budget a stalled worker actually receives. The old budget had no stop slice.
    vi.useFakeTimers();
    try {
      for (const [budgetMs, expected] of [[20_000, 10_000], [120_000, 20_000]] as const) {
        const log = stubLogger();
        const budget = createPreDrainShutdownBudget({ signal: "SIGTERM", budgetMs, log });
        const step = (budget.stops ?? budget).run("worker_stop", () => new Promise<void>(() => undefined));
        await vi.runAllTimersAsync();
        await step;
        expect(log.info).toHaveBeenCalledWith(expect.objectContaining({ step: "worker_stop", timeoutMs: expected }),
          "shutdown step timed out; continuing shutdown without it");
      }
    } finally { vi.useRealTimers(); }
    expect([20_000, 120_000].map(preDrainStopsBudgetMs)).toEqual([10_000, 20_000]);
    expect(preDrainShutdownBudgetMs({ PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS: "180000" })).toBe(180_000);
    expect(preDrainShutdownBudgetMs({ PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS: "700000" })).toBe(600_000);
    for (const bad of ["", "0", "180", "0x10", "1.5", "abc"]) {
      expect(preDrainShutdownBudgetMs({ PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS: bad })).toBe(20_000);
    }
  });

  it("reaches the run drain within the budget with a reserved close slice even when all stops stall", async () => {
    vi.useFakeTimers();
    try {
      const hang = () => new Promise<void>(() => undefined);
      const stop = async (schedulerIdle: () => Promise<void>) => {
        const log = stubLogger();
        const budget = createPreDrainShutdownBudget({ signal: "SIGTERM", budgetMs: 1_000, log });
        const stops = budget.stops ?? budget;
        const drain = vi.fn(async () => ({ interrupted: 1 }));
        const shutdown = (async () => {
          await stops.run("skill_source_sync_stop", hang);
          await stops.run("delivery_work_stop", hang);
          const coordinated = await coordinateHeartbeatSchedulerShutdown({
            signal: "SIGTERM",
            prepareHotRestartShutdown: async () => {
              const preparation = await budget.run("hot_restart_prepare", () =>
                new Promise<{ skipDrain: boolean }>(() => undefined));
              if (preparation.outcome === "completed") return preparation.value;
              throw new Error("hot-restart shutdown preparation timed out");
            },
            // As the server wires it: the snapshot needs the scheduler idle within the stops slice;
            // without it only the idle sessions are closed, in the close's own part of the budget.
            waitForHeartbeatSchedulerIdle: async () =>
              (await stops.run("scheduler_idle", schedulerIdle)).outcome === "completed",
            closeIdleSessions: async () => { await budget.run("idle_session_close", hang); },
          });
          return { coordinated, drained: await drain() };
        })();

        const startedAt = Date.now();
        await vi.advanceTimersByTimeAsync(1_000);
        await vi.runAllTimersAsync();
        const result = await shutdown;
        expect(result.drained).toEqual({ interrupted: 1 });
        expect(drain).toHaveBeenCalledOnce();
        expect(Date.now() - startedAt).toBeLessThan(1_010);
        const step = (name: string) => log.info.mock.calls.find(([fields]) => (fields as { step?: string }).step === name)?.[0] as
          { timeoutMs: number } | undefined;
        expect(step("delivery_work_stop")?.timeoutMs).toBe(0);
        return { coordinated: result.coordinated, step };
      };
      // An idle scheduler: the stalled stops shared half; the session close still had the other half.
      const idle = await stop(async () => undefined);
      expect(idle.step("hot_restart_prepare")?.timeoutMs).toBeGreaterThanOrEqual(495);
      expect(idle.coordinated.waitedForSchedulerIdle).toBe(true);
      expect(idle.step("idle_session_close")).toBeUndefined();
      // A scheduler still busy when the slice ends: no snapshot while it can claim, but the idle sessions are
      // still closed with the close's half of the budget; the full run drain follows.
      const busy = await stop(hang);
      expect(busy.step("scheduler_idle")?.timeoutMs).toBe(0);
      expect(busy.step("hot_restart_prepare")).toBeUndefined();
      expect(busy.step("idle_session_close")?.timeoutMs).toBeGreaterThanOrEqual(495);
      expect(busy.coordinated).toMatchObject({ hotRestart: null, waitedForSchedulerIdle: false });
      expect(String(busy.coordinated.preparationError)).toContain("did not become idle");
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("shutdown close with scheduler work in flight", () => {
  beforeAll(async () => { await import("./services/native-runtime/native-session-executor.js"); });

  it("closes idle sessions without taking a snapshot if scheduler work remains", async () => {
    let snapshotCaptured = false;
    let releaseScheduler!: () => void;
    const schedulerIdle = new Promise<void>((resolve) => {
      releaseScheduler = resolve;
    });
    const waitForHeartbeatSchedulerIdle = vi.fn(() => schedulerIdle);

    const shutdown = coordinateHeartbeatSchedulerShutdown({
      signal: "SIGTERM",
      prepareHotRestartShutdown: vi.fn(async () => {
        snapshotCaptured = true;
        return { mode: "prepared" as const, skipDrain: true };
      }),
      waitForHeartbeatSchedulerIdle,
    });

    await vi.waitFor(() => expect(waitForHeartbeatSchedulerIdle).toHaveBeenCalledOnce());
    expect(snapshotCaptured).toBe(false);
    releaseScheduler();

    const result = await shutdown;
    expect(snapshotCaptured).toBe(true);
    expect(result).toEqual({
      hotRestart: { mode: "prepared", skipDrain: true },
      preparationError: null,
      waitedForSchedulerIdle: true,
    });

    // Scheduler work that did not settle within its bound leaves no safe snapshot: no capture, so no
    // drain is skipped. The idle sessions are still closed, after the wait.
    snapshotCaptured = false;
    const closeIdleSessions = vi.fn(async () => { expect(snapshotCaptured).toBe(false); });
    const busy = await coordinateHeartbeatSchedulerShutdown({
      signal: "SIGTERM",
      prepareHotRestartShutdown: vi.fn(async () => {
        snapshotCaptured = true;
        return { mode: "prepared" as const, skipDrain: true };
      }),
      waitForHeartbeatSchedulerIdle: async () => false,
      closeIdleSessions,
    });
    expect(snapshotCaptured).toBe(false);
    expect(closeIdleSessions).toHaveBeenCalledExactlyOnceWith("SIGTERM");
    expect(busy).toMatchObject({ hotRestart: null, waitedForSchedulerIdle: false });
    expect(busy.preparationError).toBeInstanceOf(Error);
  });

  async function fixture(count: number, input: {
    close: (id: string) => Promise<void>;
    collect: (id: string) => Promise<void>;
  }) {
    const runtime = await import("./services/native-runtime/native-session-executor.js");
    const tables = await import("@paperclipai/db");
    const { mkdtemp, rm } = await import("node:fs/promises");
    const { tmpdir } = await import("node:os");
    const { join } = await import("node:path");
    const home = await mkdtemp(join(tmpdir(), "shutdown-sweep-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", join(home, "runner"));
    await runtime.closeIdleWarmNativeSessionsForRestart();
    const owners: Array<{ runId: string; issueId: string; agentId: string; normalizedSessionId: string }> = [];
    try {
      for (let index = 0; index < count; index++) {
        const id = `owner-${index}`;
        const agentId = "shared-sweep-agent";
        const execution = {
          schema: "paperclip.native-execution-input.v1", provider: { kind: "codex", model: null },
          binding: { companyId: "sweep-company", agentId, runId: id, issueId: `task-${index}`, executionWorkspaceId: id },
          task: { identifier: `TASK-${index}`, title: id, description: null, prompt: "Retain this conversation", workMode: "standard" },
          workspace: { cwd: `/isolated/${id}`, repoUrl: null, repoRef: null, branchName: null },
          session: { normalizedSessionId: `conversation-${index}`, driverKind: "codex_app_server", protocolVersion: 1,
            lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } },
          completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
            contract: { revision: "1", objective: "Retain conversation", criteria: [{ id: "done", requirement: "Complete" }] } },
          interactionResponses: [], credentialBindings: [],
        } as NativeExecutionInputV1;
        const coordinator = { runId: id, companyId: "sweep-company", issueId: execution.binding.issueId,
          phase: "observed", attempt: 0, leaseOwner: null, leaseExpiresAt: null, resultId: null };
        const query = (rows: unknown[]) => {
          const result = Object.assign(Promise.resolve(rows), {
            where: () => result, orderBy: () => result, limit: () => result, for: () => result,
            innerJoin: () => result, leftJoin: () => result,
            returning: async () => rows, onConflictDoUpdate: () => result, onConflictDoNothing: () => result,
          });
          return result;
        };
        const database = {
          select: () => ({ from: (table: unknown) => query(table === tables.nativeRunFinalizations ? [coordinator]
            : table === tables.heartbeatRuns ? [{ id, agentId, companyId: "sweep-company", runtimeMode: "native", status: "running",
              nativeIssueId: execution.binding.issueId, nativeSessionId: execution.session.normalizedSessionId,
              completionContractId: "contract", completionContractSha256: "sha", resultJson: {}, runnerProfileJson: {} }]
            : table === tables.issues ? [{ id: execution.binding.issueId, companyId: "sweep-company", assigneeAgentId: agentId,
              status: "in_progress", executionRunId: id, checkoutRunId: null }]
            : table === tables.budgetReservations ? [{ id: "held" }] : []) }),
          update: () => ({ set: () => ({ where: () => query([{ runId: id, nextEventSeq: 2 }]) }) }),
          insert: () => ({ values: (row: unknown) => query([row]) }),
          transaction: async (work: (tx: Db) => Promise<unknown>) => work(database as unknown as Db),
          execute: async () => [],
        } as unknown as Db;
        sweepRuntime.execute.mockImplementationOnce(async options => {
          await options.onSession?.({ close: () => input.close(id),
            snapshot: async () => ({ backendKind: "mock", sessionId: execution.session.normalizedSessionId!,
              identity: { ...execution.binding, sessionId: execution.session.normalizedSessionId! } }),
            identity: () => ({ ...execution.binding, sessionId: execution.session.normalizedSessionId! }),
            capabilities: async () => ({ resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true }),
            async *events() { throw new Error("Unexpected provider event read in shutdown fixture"); },
            startTurn: async () => { throw new Error("Unexpected provider turn in shutdown fixture"); },
            result: async () => null,
          } satisfies NativeSession);
          return { result: { summary: "Completed" }, terminal: { runTerminalState: "succeeded" }, turnId: id,
            normalizedSessionId: execution.session.normalizedSessionId, providerSessionId: id,
            driverKind: "test", driverVersion: "1", nativeEventCount: 1, highestContiguousSourceSeq: 1, usage: null };
        });
        await runtime.executePaperclipNativeSession({ db: database, execution, runnerInstanceId: id,
          backend: {} as NativeSessionBackend,
          runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId: "sweep-environment", remoteCwd: "/workspace",
            leaseId: `lease-${index}`, sandboxLeaseAcquisition: { providerLeaseId: `box-${index}` } } as never,
          instructionWorkingCopy: { runId: id, hasChanges: async () => false, collectStopped: () => input.collect(id) },
        });
        owners.push({ runId: id, issueId: execution.binding.issueId, agentId,
          normalizedSessionId: execution.session.normalizedSessionId! });
      }
      return { runtime, owners, cleanup: async () => {
        await runtime.closeIdleWarmNativeSessionsForRestart();
        await rm(home, { recursive: true, force: true });
        vi.unstubAllEnvs();
      } };
    } catch (error) {
      await runtime.closeIdleWarmNativeSessionsForRestart();
      await rm(home, { recursive: true, force: true });
      vi.unstubAllEnvs();
      throw error;
    }
  }

  it("reports the idle session that failed to save while closing the other sessions", async () => {
    const { logger } = await import("./middleware/logger.js");
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
    const collected = new Set<string>();
    let fail = true, active = 0, maxActive = 0;
    const f = await fixture(5, { close: async () => undefined, collect: async id => {
      maxActive = Math.max(maxActive, ++active);
      try {
        await new Promise(resolve => setTimeout(resolve, 5));
        if (id === "owner-0" && fail) throw new Error("agent file save failed");
        collected.add(id);
      } finally { active--; }
    } });
    try {
      // Shutdown with scheduler work still in flight: no snapshot, but the real sweep still closes the idle
      // owners, and the one it could not close is named.
      let swept: unknown;
      const prepareHotRestartShutdown = vi.fn(async () => ({ skipDrain: true }));
      expect(await coordinateHeartbeatSchedulerShutdown({ signal: "SIGTERM", prepareHotRestartShutdown,
        waitForHeartbeatSchedulerIdle: async () => false,
        closeIdleSessions: async () => {
          swept = await f.runtime.closeIdleWarmNativeSessionsForRestart();
          f.runtime.warnIdleWarmNativeSessionsLeftAtShutdown();
        } })).toMatchObject({ hotRestart: null, waitedForSchedulerIdle: false });
      expect(prepareHotRestartShutdown).not.toHaveBeenCalled();
      expect(swept).toMatchObject({ closed: 4, failed: 1 });
      expect(collected).toEqual(new Set(["owner-1", "owner-2", "owner-3", "owner-4"]));
      expect(maxActive).toBe(1);
      expect(warn).toHaveBeenCalledWith({ leftCount: 1, left: [expect.objectContaining(f.owners[0])] },
        "idle warm native sessions left unclosed at shutdown; their conversations were not checkpointed");
      fail = false;
      expect(await f.runtime.closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 1, failed: 0 });
      expect(collected.size).toBe(5);
      expect(f.runtime.warnIdleWarmNativeSessionsLeftAtShutdown()).toBe(0);
    } finally { fail = false; await f.cleanup(); warn.mockRestore(); }
  }, 30_000);
});

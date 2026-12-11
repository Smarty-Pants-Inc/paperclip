import { EventEmitter } from "node:events";
import { describe, expect, it, vi } from "vitest";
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
  closeHttpListenerForShutdown,
  coordinateHeartbeatSchedulerShutdown,
  createPostDrainShutdownBudget,
  createPreDrainShutdownBudget,
  preDrainStopsBudgetMs,
  drainRunExecutionFinalizersForShutdown,
  finalizeServerShutdown,
  finishServiceShutdown,
  loadWithoutCoordinatedShutdownSignalHooks,
  POST_DRAIN_SHUTDOWN_BUDGET_MS,
  preDrainShutdownBudgetMs,
  runBoundedShutdownStep,
} from "./shutdown.js";

function deferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function stubLogger() {
  return { info: vi.fn(), error: vi.fn() };
}

describe("finalizeServerShutdown", () => {
  it("awaits the setup-token cleanup before the database stop and the process exit", async () => {
    const order: string[] = [];
    // The held promise models the setup-token session cancellation and its
    // sandbox lease release. The teardown must not continue while it is pending.
    const release = deferred();
    const shutdownAppServices = vi.fn(async () => {
      order.push("appServices:start");
      await release.promise;
      order.push("appServices:settled");
    });
    const closeHttpListener = vi.fn(async () => {
      order.push("listener:close");
    });
    const closeDatabase = vi.fn(async () => {
      order.push("database:close");
    });
    const stopEmbeddedPostgres = vi.fn(async () => {
      order.push("postgres:stop");
    });
    const shutdownInstrumentation = vi.fn(async () => {
      order.push("instrumentation:flush");
    });
    const shutdownSentry = vi.fn(async () => {
      order.push("sentry:flush");
    });

    let exited = false;
    const finalize = finalizeServerShutdown({
      signal: "SIGTERM",
      shutdownAppServices,
      closeHttpListener,
      closeDatabase,
      stopEmbeddedPostgres,
      shutdownInstrumentation,
      shutdownSentry,
      log: stubLogger(),
    }).then(() => {
      // This models the caller's `process.exit(0)` continuation.
      exited = true;
      order.push("exit");
    });

    // The cleanup is in flight. The database stop, the instrumentation flush,
    // and the process exit continuation must all wait for it to settle.
    await vi.waitFor(() => expect(shutdownAppServices).toHaveBeenCalledOnce());
    // The listener already closed: requests are drained while every service
    // is still available, and nothing after this point can be reached.
    expect(closeHttpListener).toHaveBeenCalledOnce();
    expect(closeDatabase).not.toHaveBeenCalled();
    expect(stopEmbeddedPostgres).not.toHaveBeenCalled();
    expect(shutdownInstrumentation).not.toHaveBeenCalled();
    expect(exited).toBe(false);

    release.resolve();
    await finalize;

    expect(exited).toBe(true);
    expect(order).toEqual([
      "listener:close",
      "appServices:start",
      "appServices:settled",
      "database:close",
      "postgres:stop",
      "instrumentation:flush",
      "sentry:flush",
      "exit",
    ]);
  });

  it("keeps the teardown durable and still exits when the setup-token release fails", async () => {
    const order: string[] = [];
    // The held promise rejects, which models a lease release that failed. The
    // reaper owns the durable retry, so the teardown must log the failure and
    // continue rather than swallow it or block the exit.
    const release = deferred();
    const releaseError = new Error("lease release failed");
    const shutdownAppServices = vi.fn(async () => {
      await release.promise;
    });
    const stopEmbeddedPostgres = vi.fn(async () => {
      order.push("postgres:stop");
    });
    const shutdownInstrumentation = vi.fn(async () => {
      order.push("instrumentation:flush");
    });
    const shutdownSentry = vi.fn(async () => undefined);
    const log = stubLogger();

    let exited = false;
    const finalize = finalizeServerShutdown({
      signal: "SIGTERM",
      shutdownAppServices,
      stopEmbeddedPostgres,
      shutdownInstrumentation,
      shutdownSentry,
      log,
    }).then(() => {
      exited = true;
    });

    await vi.waitFor(() => expect(shutdownAppServices).toHaveBeenCalledOnce());
    expect(stopEmbeddedPostgres).not.toHaveBeenCalled();
    expect(exited).toBe(false);

    release.reject(releaseError);
    await finalize;

    // The teardown surfaced the failure in the log, then finished the ordered
    // teardown and reached the exit continuation.
    expect(log.error).toHaveBeenCalledWith(
      expect.objectContaining({ err: releaseError, signal: "SIGTERM" }),
      expect.any(String),
    );
    expect(order).toEqual(["postgres:stop", "instrumentation:flush"]);
    expect(exited).toBe(true);
  });

  it("logs a failed database close and still stops the provider and exits", async () => {
    const order: string[] = [];
    const closeError = new Error("pool end timed out");
    const closeDatabase = vi.fn(async () => {
      order.push("database:close");
      throw closeError;
    });
    const stopEmbeddedPostgres = vi.fn(async () => {
      order.push("postgres:stop");
    });
    const log = stubLogger();

    await finalizeServerShutdown({
      signal: "SIGTERM",
      shutdownAppServices: vi.fn(async () => undefined),
      closeDatabase,
      stopEmbeddedPostgres,
      shutdownInstrumentation: vi.fn(async () => undefined),
      shutdownSentry: vi.fn(async () => undefined),
      log,
    });

    expect(order).toEqual(["database:close", "postgres:stop"]);
    expect(log.error).toHaveBeenCalledWith(
      expect.objectContaining({ err: closeError, signal: "SIGTERM" }),
      "Database client shutdown failed",
    );
  });

  it("waits for pending run-failure reports before the database stop and the Sentry flush", async () => {
    const order: string[] = [];
    const release = deferred();
    const drainPendingRunFailureReports = vi.fn(async () => {
      order.push("runFailureReports:start");
      await release.promise;
      order.push("runFailureReports:settled");
    });
    const closeDatabase = vi.fn(async () => {
      order.push("database:close");
    });
    const shutdownSentry = vi.fn(async () => {
      order.push("sentry:flush");
    });

    const finalize = finalizeServerShutdown({
      signal: "SIGTERM",
      shutdownAppServices: vi.fn(async () => undefined),
      drainPendingRunFailureReports,
      closeDatabase,
      stopEmbeddedPostgres: null,
      shutdownInstrumentation: vi.fn(async () => undefined),
      shutdownSentry,
      log: stubLogger(),
    });

    await vi.waitFor(() => expect(drainPendingRunFailureReports).toHaveBeenCalledOnce());
    expect(closeDatabase).not.toHaveBeenCalled();
    expect(shutdownSentry).not.toHaveBeenCalled();

    release.resolve();
    await finalize;

    expect(order).toEqual([
      "runFailureReports:start",
      "runFailureReports:settled",
      "database:close",
      "sentry:flush",
    ]);
  });

  it("logs a failed run-failure report drain and still stops the database and exits", async () => {
    const drainError = new Error("drain failed");
    const drainPendingRunFailureReports = vi.fn(async () => {
      throw drainError;
    });
    const closeDatabase = vi.fn(async () => undefined);
    const log = stubLogger();

    await finalizeServerShutdown({
      signal: "SIGTERM",
      shutdownAppServices: vi.fn(async () => undefined),
      drainPendingRunFailureReports,
      closeDatabase,
      stopEmbeddedPostgres: null,
      shutdownInstrumentation: vi.fn(async () => undefined),
      shutdownSentry: vi.fn(async () => undefined),
      log,
    });

    expect(closeDatabase).toHaveBeenCalledOnce();
    expect(log.error).toHaveBeenCalledWith(
      expect.objectContaining({ err: drainError, signal: "SIGTERM", step: "run_failure_report_drain" }),
      "shutdown step failed; continuing shutdown",
    );
  });

  it("skips the database stop when no embedded PostgreSQL runs in this process", async () => {
    const shutdownAppServices = vi.fn(async () => undefined);
    const shutdownInstrumentation = vi.fn(async () => undefined);
    const shutdownSentry = vi.fn(async () => undefined);
    const log = stubLogger();

    await finalizeServerShutdown({
      signal: "SIGINT",
      shutdownAppServices,
      stopEmbeddedPostgres: null,
      shutdownInstrumentation,
      shutdownSentry,
      log,
    });

    expect(shutdownAppServices).toHaveBeenCalledOnce();
    expect(shutdownInstrumentation).toHaveBeenCalledOnce();
    expect(log.info).not.toHaveBeenCalledWith(expect.anything(), "Stopping embedded PostgreSQL");
  });

  // PAPERCLIP-CLOUD-BACKEND-8Y: an idle stack's teardown went silent after
  // the run drain and held its deployment until the platform's SIGKILL, so
  // the Cloud's bounded automatic stop ran out of time waiting for it.
  it("exits within the post-drain budget when the app service teardown never settles", async () => {
    vi.useFakeTimers();
    try {
      const log = stubLogger();
      const order: string[] = [];
      const finalize = finalizeServerShutdown({
        signal: "SIGTERM",
        postDrain: createPostDrainShutdownBudget({ signal: "SIGTERM", budgetMs: 1_000, log }),
        shutdownAppServices: () => new Promise<void>(() => undefined),
        drainPendingRunFailureReports: async () => { order.push("reports:drain"); },
        closeDatabase: async () => { order.push("database:close"); },
        stopEmbeddedPostgres: async () => { order.push("postgres:stop"); },
        shutdownInstrumentation: async () => { order.push("instrumentation:flush"); },
        shutdownSentry: async () => { order.push("sentry:flush"); },
        log,
      }).then(() => { order.push("exit"); });

      await vi.advanceTimersByTimeAsync(1_000);
      await finalize;

      expect(order).toEqual(["reports:drain", "database:close", "postgres:stop", "instrumentation:flush", "sentry:flush", "exit"]);
      expect(log.info).toHaveBeenCalledWith(
        expect.objectContaining({ step: "app_services_shutdown", timeoutMs: 1_000 }),
        expect.stringContaining("timed out"),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it("bounds the run-failure report drain and the span flush, so neither can hold the exit", async () => {
    vi.useFakeTimers();
    try {
      const log = stubLogger();
      const order: string[] = [];
      const hang = () => new Promise<void>(() => undefined);
      const finalize = finalizeServerShutdown({
        signal: "SIGTERM",
        boundedStepTimeoutMs: 100,
        shutdownAppServices: async () => { order.push("appServices"); },
        drainPendingRunFailureReports: hang,
        closeDatabase: async () => { order.push("database:close"); },
        stopEmbeddedPostgres: null,
        shutdownInstrumentation: hang,
        shutdownSentry: async () => { order.push("sentry:flush"); },
        log,
      }).then(() => { order.push("exit"); });

      await vi.advanceTimersByTimeAsync(200);
      await finalize;

      expect(order).toEqual(["appServices", "database:close", "sentry:flush", "exit"]);
      for (const step of ["run_failure_report_drain", "instrumentation_shutdown"]) {
        expect(log.info).toHaveBeenCalledWith(
          expect.objectContaining({ step, timeoutMs: 100 }),
          expect.stringContaining("timed out"),
        );
      }
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("closeHttpListenerForShutdown", () => {
  function fakeServer(input: { listening: boolean; closeDelayMs?: number | null }) {
    const closeIdleConnections = vi.fn();
    const closeAllConnections = vi.fn();
    const close = vi.fn((callback?: (err?: Error) => void) => {
      if (input.closeDelayMs === null) return;
      setTimeout(() => callback?.(), input.closeDelayMs ?? 0);
    });
    return { listening: input.listening, close, closeIdleConnections, closeAllConnections };
  }

  it("stops accepting, closes idle keep-alive sockets, and resolves once the listener closed", async () => {
    const server = fakeServer({ listening: true, closeDelayMs: 0 });
    await expect(
      closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log: stubLogger() }),
    ).resolves.toBe("closed");
    expect(server.close).toHaveBeenCalledOnce();
    expect(server.closeIdleConnections).toHaveBeenCalledOnce();
    expect(server.closeAllConnections).not.toHaveBeenCalled();
  });

  it("closes run admission before it stops accepting requests", async () => {
    const order: string[] = [];
    const server = fakeServer({ listening: true, closeDelayMs: 0 });
    server.close.mockImplementation((callback?: (err?: Error) => void) => { order.push("listener"); setTimeout(() => callback?.(), 0); });
    await closeHttpListenerForShutdown({ server, signal: "SIGTERM", timeoutMs: 1_000, log: stubLogger(),
      closeRunAdmission: () => order.push("run_admission") });
    expect(order).toEqual(["run_admission", "listener"]);
    const stopped = vi.fn();
    await expect(closeHttpListenerForShutdown({ server: fakeServer({ listening: false }), signal: "SIGTERM", log: stubLogger(),
      closeRunAdmission: stopped })).resolves.toBe("not_listening");
    expect(stopped).toHaveBeenCalledOnce();
  });

  it("closes the remaining connections when the drain outlives the grace period", async () => {
    vi.useFakeTimers();
    try {
      const server = fakeServer({ listening: true, closeDelayMs: null });
      const log = stubLogger();
      const pending = closeHttpListenerForShutdown({ server, signal: "SIGINT", timeoutMs: 250, log });
      await vi.advanceTimersByTimeAsync(250);
      await expect(pending).resolves.toBe("timed_out");
      expect(server.closeAllConnections).toHaveBeenCalledOnce();
      expect(log.info).toHaveBeenCalledWith(
        expect.objectContaining({ timeoutMs: 250 }),
        expect.stringContaining("timed out"),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it("waits for HTTP work without waiting for upgraded sockets to close", async () => {
    const server = fakeServer({ listening: true, closeDelayMs: null });
    const requests = deferred();
    let finished = false;
    const drain = closeHttpListenerForShutdown({ server, signal: "SIGTERM", log: stubLogger(),
      drainRequests: () => requests.promise }).then(result => { finished = true; return result; });
    await Promise.resolve();
    expect(finished).toBe(false);
    requests.resolve();
    await expect(drain).resolves.toBe("closed");
    expect(server.close).toHaveBeenCalledOnce();
    expect(server.closeAllConnections).not.toHaveBeenCalled();
  });

  it("does nothing when the listener was never bound", async () => {
    const server = fakeServer({ listening: false });
    await expect(
      closeHttpListenerForShutdown({ server, signal: "SIGTERM", log: stubLogger() }),
    ).resolves.toBe("not_listening");
    expect(server.close).not.toHaveBeenCalled();
  });
});

describe("drainRunExecutionFinalizersForShutdown", () => {
  it("awaits bounded execution finalizers", async () => {
    const release = deferred();
    const drain = vi.fn(() => release.promise);
    const pending = drainRunExecutionFinalizersForShutdown({
      signal: "SIGTERM",
      drain,
      timeoutMs: 1_000,
      log: stubLogger(),
    });
    await vi.waitFor(() => expect(drain).toHaveBeenCalledOnce());
    release.resolve();
    await expect(pending).resolves.toBe("drained");
  });

  it("returns after the bounded timeout when an adopted run remains active", async () => {
    vi.useFakeTimers();
    try {
      const log = stubLogger();
      const pending = drainRunExecutionFinalizersForShutdown({
        signal: "SIGINT",
        drain: () => new Promise<void>(() => undefined),
        timeoutMs: 250,
        log,
      });
      await vi.advanceTimersByTimeAsync(250);
      await expect(pending).resolves.toBe("timed_out");
      expect(log.info).toHaveBeenCalledWith(
        expect.objectContaining({ timeoutMs: 250 }),
        expect.stringContaining("timed out"),
      );
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("runBoundedShutdownStep", () => {
  it("returns the step value and logs its duration", async () => {
    const log = stubLogger();
    await expect(runBoundedShutdownStep({
      step: "delivery_work_stop",
      signal: "SIGTERM",
      timeoutMs: 1_000,
      run: async () => "stopped",
      log,
    })).resolves.toMatchObject({ outcome: "completed", value: "stopped" });
    expect(log.info).toHaveBeenCalledWith(
      expect.objectContaining({ step: "delivery_work_stop", signal: "SIGTERM", durationMs: expect.any(Number) }),
      "shutdown step completed",
    );
  });

  it("stops waiting for a step that outlives its bound", async () => {
    vi.useFakeTimers();
    try {
      const log = stubLogger();
      const pending = runBoundedShutdownStep({
        step: "scheduler_idle",
        signal: "SIGTERM",
        timeoutMs: 250,
        run: () => new Promise<void>(() => undefined),
        log,
      });
      await vi.advanceTimersByTimeAsync(250);
      await expect(pending).resolves.toMatchObject({ outcome: "timed_out" });
      expect(log.info).toHaveBeenCalledWith(
        expect.objectContaining({ step: "scheduler_idle", timeoutMs: 250 }),
        expect.stringContaining("timed out"),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it("aborts the signal of a step that outlives its bound, and only that step", async () => {
    vi.useFakeTimers();
    try {
      const signals: AbortSignal[] = [];
      const budget = createPreDrainShutdownBudget({ signal: "SIGTERM", budgetMs: 250, log: stubLogger() });
      await budget.run("delivery_work_stop", async abort => { signals.push(abort); });
      const pending = budget.run("hot_restart_prepare", abort => { signals.push(abort); return new Promise<void>(() => undefined); });
      await vi.advanceTimersByTimeAsync(250);
      await expect(pending).resolves.toMatchObject({ outcome: "timed_out" });
      expect(signals.map(signal => signal.aborted)).toEqual([false, true]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("logs a step that rejects and does not reject the shutdown", async () => {
    const log = stubLogger();
    const error = new Error("skill sync stop failed");
    await expect(runBoundedShutdownStep({
      step: "skill_source_sync_stop",
      signal: "SIGINT",
      timeoutMs: 1_000,
      run: async () => { throw error; },
      log,
    })).resolves.toMatchObject({ outcome: "failed", error });
    expect(log.error).toHaveBeenCalledWith(
      expect.objectContaining({ step: "skill_source_sync_stop", err: error }),
      expect.stringContaining("failed"),
    );
  });

  it("contains a step that throws synchronously", async () => {
    const result = await runBoundedShutdownStep({
      step: "systemd_notify",
      signal: "SIGTERM",
      timeoutMs: 1_000,
      run: () => { throw new Error("spawn failed"); },
      log: stubLogger(),
    });
    expect(result.outcome).toBe("failed");
  });
});

describe("createPreDrainShutdownBudget", () => {
  it("reads its budget from PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS, else stock's 20 s", () => {
    expect(preDrainShutdownBudgetMs({})).toBe(20_000);
    expect([20_000, 120_000].map(preDrainStopsBudgetMs)).toEqual([10_000, 20_000]);
    expect(preDrainShutdownBudgetMs({ PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS: "180000" })).toBe(180_000);
    expect(preDrainShutdownBudgetMs({ PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS: "700000" })).toBe(600_000);
    for (const bad of ["", "0", "180", "0x10", "1.5", "abc"]) {
      expect(preDrainShutdownBudgetMs({ PAPERCLIP_PRE_DRAIN_SHUTDOWN_BUDGET_MS: bad })).toBe(20_000);
    }
  });
  it("gives each step only the time that is left in the shared budget", async () => {
    vi.useFakeTimers();
    try {
      const log = stubLogger();
      const budget = createPreDrainShutdownBudget({ signal: "SIGTERM", budgetMs: 1_000, log });
      const first = budget.run("skill_source_sync_stop", () =>
        new Promise<void>((resolve) => setTimeout(resolve, 700)));
      await vi.advanceTimersByTimeAsync(700);
      await expect(first).resolves.toMatchObject({ outcome: "completed" });

      const second = budget.run("scheduler_idle", () => new Promise<void>(() => undefined));
      await vi.advanceTimersByTimeAsync(300);
      await expect(second).resolves.toMatchObject({ outcome: "timed_out" });
      expect(log.info).toHaveBeenCalledWith(
        expect.objectContaining({ step: "scheduler_idle", timeoutMs: 300 }),
        expect.stringContaining("timed out"),
      );
    } finally {
      vi.useRealTimers();
    }
  });

  it("reaches the run drain within the budget when every pre-drain step hangs, keeping the session close its own slice", async () => {
    vi.useFakeTimers();
    try {
      const hang = () => new Promise<void>(() => undefined);
      const stop = async (schedulerIdle: () => Promise<void>) => {
        const log = stubLogger();
        const budget = createPreDrainShutdownBudget({ signal: "SIGTERM", budgetMs: 1_000, log });
        const drain = vi.fn(async () => ({ interrupted: 1 }));
        const shutdown = (async () => {
          await budget.stops.run("skill_source_sync_stop", hang);
          await budget.stops.run("delivery_work_stop", hang);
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
              (await budget.stops.run("scheduler_idle", schedulerIdle)).outcome === "completed",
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

describe("createPostDrainShutdownBudget", () => {
  it("shares one deadline across the teardown steps that follow the run drain", async () => {
    vi.useFakeTimers();
    try {
      const log = stubLogger();
      const budget = createPostDrainShutdownBudget({ signal: "SIGTERM", log });
      const first = budget.run("delivery_work_final_stop", () =>
        new Promise<void>((resolve) => setTimeout(resolve, POST_DRAIN_SHUTDOWN_BUDGET_MS - 1_000)));
      await vi.advanceTimersByTimeAsync(POST_DRAIN_SHUTDOWN_BUDGET_MS - 1_000);
      await expect(first).resolves.toMatchObject({ outcome: "completed" });

      const second = budget.run("app_services_shutdown", () => new Promise<void>(() => undefined));
      await vi.advanceTimersByTimeAsync(1_000);
      await expect(second).resolves.toMatchObject({ outcome: "timed_out" });
      expect(log.info).toHaveBeenCalledWith(
        expect.objectContaining({ step: "app_services_shutdown", timeoutMs: 1_000 }),
        expect.stringContaining("timed out"),
      );
    } finally {
      vi.useRealTimers();
    }
  });
});

describe("loadWithoutCoordinatedShutdownSignalHooks", () => {
  it("removes the eager signal handlers from the real embedded-postgres import", async () => {
    const before = {
      SIGINT: process.rawListeners("SIGINT"),
      SIGTERM: process.rawListeners("SIGTERM"),
    };
    const moduleName = "embedded-postgres";

    await loadWithoutCoordinatedShutdownSignalHooks(() => import(moduleName));

    expect(process.rawListeners("SIGINT")).toEqual(before.SIGINT);
    expect(process.rawListeners("SIGTERM")).toEqual(before.SIGTERM);
  });

  it("keeps the database available for a marker-backed SIGTERM snapshot", async () => {
    const signalTarget = new EventEmitter();
    const preexistingSignalListener = vi.fn();
    signalTarget.on("SIGTERM", preexistingSignalListener);

    let databaseAvailable = true;
    const embeddedPostgresExitHook = vi.fn(() => {
      databaseAvailable = false;
    });
    await loadWithoutCoordinatedShutdownSignalHooks(
      async () => {
        signalTarget.on("SIGINT", embeddedPostgresExitHook);
        signalTarget.on("SIGTERM", embeddedPostgresExitHook);
        return { default: class EmbeddedPostgres {} };
      },
      signalTarget,
    );

    let shutdown: Promise<unknown> | null = null;
    let snapshotCaptured = false;
    signalTarget.once("SIGTERM", () => {
      shutdown = coordinateHeartbeatSchedulerShutdown({
        signal: "SIGTERM",
        prepareHotRestartShutdown: async () => {
          // This models the real failure path: a valid intent exists, and the
          // snapshot must query embedded PostgreSQL after SIGTERM is delivered.
          expect(databaseAvailable).toBe(true);
          snapshotCaptured = true;
          return { mode: "hot_restart" as const, skipDrain: true };
        },
        waitForHeartbeatSchedulerIdle: vi.fn(async () => undefined),
      });
    });

    signalTarget.emit("SIGTERM");
    await shutdown;

    expect(preexistingSignalListener).toHaveBeenCalledOnce();
    expect(embeddedPostgresExitHook).not.toHaveBeenCalled();
    expect(snapshotCaptured).toBe(true);
  });
});

describe("coordinateHeartbeatSchedulerShutdown", () => {
  it("quiesces active scheduler work before capturing a hot-restart snapshot", async () => {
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

  it("quiesces scheduler work before selecting server-stdio runs to drain", async () => {
    const waitForHeartbeatSchedulerIdle = vi.fn(async () => undefined);

    const result = await coordinateHeartbeatSchedulerShutdown({
      signal: "SIGTERM",
      prepareHotRestartShutdown: vi.fn(async () => ({
        mode: "acp_drain_required" as const,
        skipDrain: false,
        drainRunIds: ["acp-run"],
      })),
      waitForHeartbeatSchedulerIdle,
    });

    expect(waitForHeartbeatSchedulerIdle).toHaveBeenCalledOnce();
    expect(result).toEqual({
      hotRestart: {
        mode: "acp_drain_required",
        skipDrain: false,
        drainRunIds: ["acp-run"],
      },
      preparationError: null,
      waitedForSchedulerIdle: true,
    });
  });

  it("preserves the scheduler idle wait for normal graceful shutdown", async () => {
    let releaseScheduler!: () => void;
    const schedulerIdle = new Promise<void>((resolve) => {
      releaseScheduler = resolve;
    });
    const waitForHeartbeatSchedulerIdle = vi.fn(() => schedulerIdle);
    let settled = false;

    const shutdown = coordinateHeartbeatSchedulerShutdown({
      signal: "SIGTERM",
      prepareHotRestartShutdown: vi.fn(async () => ({
        mode: "not_requested" as const,
        skipDrain: false,
      })),
      waitForHeartbeatSchedulerIdle,
    }).finally(() => {
      settled = true;
    });

    await vi.waitFor(() => expect(waitForHeartbeatSchedulerIdle).toHaveBeenCalledOnce());
    expect(settled).toBe(false);

    releaseScheduler();

    await expect(shutdown).resolves.toEqual({
      hotRestart: { mode: "not_requested", skipDrain: false },
      preparationError: null,
      waitedForSchedulerIdle: true,
    });
  });

  it("waits for scheduler idle when hot-restart preparation is unavailable", async () => {
    const waitForHeartbeatSchedulerIdle = vi.fn(async () => undefined);

    const result = await coordinateHeartbeatSchedulerShutdown({
      signal: "SIGTERM",
      prepareHotRestartShutdown: null,
      waitForHeartbeatSchedulerIdle,
    });

    expect(waitForHeartbeatSchedulerIdle).toHaveBeenCalledOnce();
    expect(result).toEqual({
      hotRestart: null,
      preparationError: null,
      waitedForSchedulerIdle: true,
    });
  });

  it("falls back to the scheduler idle wait when hot-restart preparation fails", async () => {
    const preparationError = new Error("snapshot failed");
    const waitForHeartbeatSchedulerIdle = vi.fn(async () => undefined);

    const result = await coordinateHeartbeatSchedulerShutdown({
      signal: "SIGTERM",
      prepareHotRestartShutdown: vi.fn(async () => {
        throw preparationError;
      }),
      waitForHeartbeatSchedulerIdle,
    });

    expect(waitForHeartbeatSchedulerIdle).toHaveBeenCalledOnce();
    expect(result).toEqual({
      hotRestart: null,
      preparationError,
      waitedForSchedulerIdle: true,
    });
  });
});

describe("service shutdown failure isolation", () => {
  it("awaits remaining cleanup before reporting a scheduler failure", async () => {
    const failure = new Error("plugin result could not be saved");
    const gate = deferred();
    const cleanup = vi.fn(() => gate.promise);
    let finished = false;
    const stopping = finishServiceShutdown(async () => { throw failure; }, cleanup)
      .then(() => { finished = true; return undefined; }, error => { finished = true; return error; });
    try {
      await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
      expect(finished).toBe(false);
    } finally { gate.resolve(); }
    expect(await stopping).toBe(failure);
  });
  it("reports both failures after attempting cleanup", async () => {
    const stopFailure = new Error("scheduler failure"), cleanupFailure = new Error("worker failure");
    const cleanup = vi.fn(async () => { throw cleanupFailure; });
    await expect(finishServiceShutdown(async () => { throw stopFailure; }, cleanup))
      .rejects.toMatchObject({ errors: [stopFailure, cleanupFailure] });
    expect(cleanup).toHaveBeenCalledOnce();
  });
});

// Keep reason: BUGS-76; no forgotten owner before its checkpoint, no overlapping
// saves to one agent directory. Exercise the real sweep, not a copied scheduler.
describe("warm restart sweep custody and speed", () => {
  async function fixture(count: number, input: {
    close: (id: string) => Promise<void>;
    collect: (id: string) => Promise<void>;
    allocation?: (index: number) => string;
    agent?: (index: number) => string;
    activityAt?: (index: number) => number;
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
        if (input.activityAt) vi.setSystemTime(input.activityAt(index));
        const id = `owner-${index}`;
        const agentId = input.agent?.(index) ?? "one-agent-with-33-owners";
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
            leaseId: `lease-${index}`, sandboxLeaseAcquisition: { providerLeaseId: input.allocation?.(index) ?? `box-${index}` } } as never,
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

  it("saves all 33 remote owners on one agent without a serial suspend/save queue", async () => {
    const saved = new Set<string>(), collected = new Set<string>();
    let activeCloses = 0, maxCloses = 0, activeCollections = 0, maxCollections = 0;
    const wait = () => new Promise<void>(resolve => setTimeout(resolve, 25));
    const f = await fixture(33, {
      close: async id => {
        maxCloses = Math.max(maxCloses, ++activeCloses);
        await wait(); // fixed fake suspension
        await wait(); // fixed fake session-scoped harness save
        saved.add(id);
        activeCloses--;
      },
      collect: async id => {
        expect(saved.has(id)).toBe(true);
        maxCollections = Math.max(maxCollections, ++activeCollections);
        await wait(); // protected canonical agent-directory save
        collected.add(id);
        activeCollections--;
      },
    });
    try {
      const started = performance.now();
      const result = await f.runtime.closeIdleWarmNativeSessionsForRestart();
      const wallMs = performance.now() - started;
      console.info("SWEEP_SPEED_CELL", JSON.stringify({ owners: 33, agents: 1, phaseMs: 25,
        wallMs: Math.round(wallMs), saved: saved.size, collected: collected.size, maxCloses, maxCollections }));
      expect(result).toEqual({ closed: 33, busy: 0, failed: 0, failures: [] });
      expect(saved).toEqual(new Set(f.owners.map(owner => owner.runId)));
      expect(collected).toEqual(saved);
      expect(maxCollections).toBe(1);
      expect(maxCloses).toBeGreaterThan(1);
      expect(maxCloses).toBeLessThanOrEqual(4);
      // 33 * (25 ms suspend + 25 ms harness + 25 ms collection) >= 2475 ms
      // before the split. Leave generous scheduling headroom above ~900 ms.
      expect(wallMs).toBeLessThan(2_000);
    } finally { await f.cleanup(); }
  }, 90_000);

  it("logs every unreached conversation at budget expiry while admitted saves finish", async () => {
    const { logger } = await import("./middleware/logger.js");
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
    const saveGate = deferred(), started = new Set<string>(), saved = new Set<string>(), collected = new Set<string>();
    const f = await fixture(33, { agent: index => `budget-agent-${index % 6}`, allocation: index => `budget-box-${index % 6}`,
      close: async id => { started.add(id); await saveGate.promise; saved.add(id); },
      collect: async id => { expect(saved.has(id)).toBe(true); collected.add(id); },
    });
    let settled = false;
    let sweep!: ReturnType<typeof f.runtime.closeIdleWarmNativeSessionsForRestart>;
    const shutdown = runBoundedShutdownStep({ signal: "SIGTERM", step: "hot_restart_prepare", timeoutMs: 50,
      log: stubLogger(), run: abort => {
        sweep = f.runtime.closeIdleWarmNativeSessionsForRestart({ abort }).then(value => { settled = true; return value; });
        return sweep;
      } });
    try {
      expect(await shutdown).toMatchObject({ outcome: "timed_out" });
      expect(started.size).toBe(4);
      const unreached = f.owners.filter(owner => !started.has(owner.runId));
      expect(unreached.length).toBeGreaterThan(0);
      expect(warn).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ reason: "controller restart",
        unreachedCount: unreached.length, unreached: expect.arrayContaining(unreached.map(owner => expect.objectContaining(owner))) }),
      "idle warm native session sweep budget exhausted; owners unreached");
      // The outer shutdown deadline has elapsed; this must already be logged,
      // not deferred until one of these blocked checkpoint operations finishes.
      expect(saved.size).toBe(0);
      expect(settled).toBe(false);
      saveGate.resolve();
      expect(await sweep).toMatchObject({ closed: started.size, failed: 0 });
      expect(saved).toEqual(started);
      expect(collected).toEqual(started);
      expect(unreached.every(owner => !saved.has(owner.runId))).toBe(true);
      expect(warn).toHaveBeenCalledTimes(1);
      console.info("SWEEP_BUDGET_CELL", JSON.stringify({ ...warn.mock.calls[0]![0] as object,
        admitted: started.size, saved: saved.size, collected: collected.size }));
    } finally { saveGate.resolve(); await shutdown; await sweep; await f.cleanup(); warn.mockRestore(); }
  }, 30_000);

  it("reports an already-exhausted budget without touching an owner", async () => {
    const { logger } = await import("./middleware/logger.js");
    const warn = vi.spyOn(logger, "warn").mockImplementation(() => undefined);
    const close = vi.fn(async () => undefined), collect = vi.fn(async () => undefined);
    const f = await fixture(3, { close, collect });
    try {
      expect(await f.runtime.closeIdleWarmNativeSessionsForRestart({ abort: AbortSignal.abort() }))
        .toEqual({ closed: 0, busy: 0, failed: 0, failures: [] });
      expect(close).not.toHaveBeenCalled();
      expect(collect).not.toHaveBeenCalled();
      expect(warn).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ unreachedCount: 3,
        unreached: expect.arrayContaining(f.owners.map(owner => expect.objectContaining(owner))) }),
      "idle warm native session sweep budget exhausted; owners unreached");
    } finally { await f.cleanup(); warn.mockRestore(); }
  }, 30_000);

  // Keep reason: BUGS-76 fairness; an agent's many owners must not consume the
  // restart budget before other agents get their newest conversation saved.
  it("admits newest owners round-robin across agents when the budget admits six", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    const abort = new AbortController(), gates = new Map<string, ReturnType<typeof deferred<void>>>();
    const started: string[] = [], saved = new Set<string>(), collected = new Set<string>();
    let budgeted = true;
    const f = await fixture(18, {
      agent: index => index < 12 ? "big-agent" : `small-agent-${Math.floor((index - 12) / 2)}`,
      activityAt: index => Date.UTC(2026, 0, 1, 0, 0, index),
      close: async id => {
        if (budgeted) {
          started.push(id);
          const gate = deferred();
          gates.set(id, gate);
          await gate.promise;
        }
        saved.add(id);
      },
      collect: async id => { expect(saved.has(id)).toBe(true); collected.add(id); },
    });
    const sweep = f.runtime.closeIdleWarmNativeSessionsForRestart({ abort: abort.signal });
    try {
      await vi.waitFor(() => expect(started).toHaveLength(4));
      gates.get(started[0]!)!.resolve();
      await vi.waitFor(() => expect(started).toHaveLength(5));
      gates.get(started[1]!)!.resolve();
      await vi.waitFor(() => expect(started).toHaveLength(6));
      abort.abort();
      for (const gate of gates.values()) gate.resolve();
      expect(await sweep).toMatchObject({ closed: 6, failed: 0 });
      const expected = [17, 15, 13, 11, 16, 14].map(index => `owner-${index}`);
      console.info("SWEEP_FAIRNESS_CELL", JSON.stringify({ actual: started, expected }));
      expect(started).toEqual(expected);
      expect(saved).toEqual(new Set(started));
      expect(collected).toEqual(saved);
    } finally {
      budgeted = false;
      for (const gate of gates.values()) gate.resolve();
      await sweep;
      await f.cleanup();
      vi.useRealTimers();
    }
  }, 90_000);

  it("keeps owners on the same sandbox serialized", async () => {
    let active = 0, maxActive = 0;
    const f = await fixture(5, { allocation: () => "same-box", collect: async () => undefined,
      close: async () => { maxActive = Math.max(maxActive, ++active); await new Promise(resolve => setTimeout(resolve, 5)); active--; } });
    try {
      expect(await f.runtime.closeIdleWarmNativeSessionsForRestart()).toMatchObject({ closed: 5, failed: 0 });
      expect(maxActive).toBe(1);
    } finally { await f.cleanup(); }
  }, 30_000);

  it("allows protected saves for different agents to overlap", async () => {
    const gate = deferred();
    let active = 0, maxActive = 0;
    const f = await fixture(2, { agent: index => `independent-agent-${index}`, close: async () => undefined,
      collect: async () => { maxActive = Math.max(maxActive, ++active); await gate.promise; active--; } });
    const sweep = f.runtime.closeIdleWarmNativeSessionsForRestart();
    try {
      await vi.waitFor(() => expect(maxActive).toBe(2));
      gate.resolve();
      expect(await sweep).toMatchObject({ closed: 2, failed: 0 });
    } finally { gate.resolve(); await sweep; await f.cleanup(); }
  }, 30_000);

  it("retains a failed agent save without poisoning later saves on that agent", async () => {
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

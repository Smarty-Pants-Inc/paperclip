import { randomUUID } from "node:crypto";
import { createHook } from "node:async_hooks";
import { getEventListeners } from "node:events";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { AgentDirectoryPreparationDeferral } from "../services/heartbeat/agent-directory-busy.js";
import { waitForPredecessorClose } from "../services/native-runtime/warm-close-admission.fork.js";

const support = await getEmbeddedPostgresTestSupport();
const BOUND_MS = 200;

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

type WaitSettlement =
  | { status: "resolved" }
  | { status: "rejected"; reason: unknown };

async function settle(promise: Promise<void>): Promise<WaitSettlement> {
  try {
    await promise;
    return { status: "resolved" };
  } catch (reason) {
    return { status: "rejected", reason };
  }
}

describe.skipIf(!support.supported)("waitForPredecessorClose rules", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("warm-close-admission-rules-");
    db = createDb(database.connectionString, { maxConnections: 2 });
    companyId = randomUUID();
    agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Warm close rules", issuePrefix: `W${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Warm closer", role: "general", adapterType: "codex_local",
      status: "idle" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  async function createRun() {
    const predecessorRunId = randomUUID();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "native" }).returning();
    return { runId: run!.id, predecessorRunId };
  }

  async function waitEventRows(runId: string) {
    return db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
  }

  async function waitForWaitEvent(runId: string) {
    await expect.poll(async () => (await waitEventRows(runId)).filter(row => row.eventType === "native.predecessor_close_wait").length,
      { timeout: 5_000 }).toBe(1);
    return (await waitEventRows(runId)).filter(row => row.eventType === "native.predecessor_close_wait");
  }

  /**
   * Runs one wait to completion with a real promise and a real 200 ms bound.
   * Abort is issued synchronously after the call, so the outcome path cannot race
   * the bound when the embedded database is slow to append the start event.
   */
  async function runWait(input: {
    closeKind?: "failed_turn" | "idle_timer";
    outcome: "resolved" | "rejected-close" | "bound-elapsed" | "aborted";
  }) {
    const closeKind = input.closeKind ?? "idle_timer";
    const { runId, predecessorRunId } = await createRun();
    const close = deferred<void>();
    const controller = new AbortController();
    const signal = controller.signal;
    const startedAt = Date.now();
    expect(getEventListeners(signal, "abort")).toHaveLength(0);

    // Track the wait's own Timeout from the synchronous setTimeout call inside
    // waitForPredecessorClose. Other process timers (database pool, Vitest) are
    // never collected. destroy fires after clearTimeout or after the callback.
    const trackedTimers = new Map<number, { delay: number; destroyed: boolean }>();
    let collecting = true;
    const hook = createHook({
      init(asyncId, type, _triggerAsyncId, resource) {
        if (!collecting || type !== "Timeout") return;
        const delay = (resource as { _idleTimeout?: unknown } | null)?._idleTimeout;
        if (typeof delay === "number" && delay >= 0 && delay <= BOUND_MS + 20) {
          trackedTimers.set(asyncId, { delay, destroyed: false });
        }
      },
      destroy(asyncId) {
        const timer = trackedTimers.get(asyncId);
        if (timer) timer.destroyed = true;
      },
    });
    hook.enable();
    const wait = waitForPredecessorClose(db, {
      companyId, agentId, runId, predecessorRunId,
      close: { kind: closeKind, done: close.promise },
      signal, startedAt, boundMs: BOUND_MS,
    });
    collecting = false;

    let settlement: WaitSettlement;
    let abortReason: Error | undefined;
    if (input.outcome === "resolved") {
      close.resolve();
      settlement = await settle(wait);
    } else if (input.outcome === "rejected-close") {
      close.reject(new Error("predecessor close rejected"));
      settlement = await settle(wait);
    } else if (input.outcome === "bound-elapsed") {
      settlement = await settle(wait);
    } else {
      abortReason = new Error("preparation aborted");
      controller.abort(abortReason);
      settlement = await settle(wait);
      expect(settlement).toEqual({ status: "rejected", reason: abortReason });
    }

    const waitRows = await waitForWaitEvent(runId);
    // Let cleared handles retire before reading the tracked timer state.
    await new Promise<void>(resolve => setImmediate(resolve));
    hook.disable();
    const pendingTimers = [...trackedTimers.values()]
      .filter(timer => !timer.destroyed)
      .map(timer => timer.delay);
    return { runId, predecessorRunId, closeKind, signal, startedAt, settlement, waitRows, pendingTimers,
      trackedTimers: trackedTimers.size, abortReason };
  }

  function expectCleanedUp(result: Awaited<ReturnType<typeof runWait>>) {
    expect(result.trackedTimers, "the wait's real setTimeout timer was not observed").toBeGreaterThanOrEqual(1);
    expect(getEventListeners(result.signal, "abort"), "abort listener left on the signal").toHaveLength(0);
    expect(result.pendingTimers, "a timer is still pending after waitForPredecessorClose settled").toEqual([]);
  }

  function expectWaitRecord(result: Awaited<ReturnType<typeof runWait>>) {
    expect(result.waitRows, "every wait writes exactly one native.predecessor_close_wait record").toHaveLength(1);
    expect(result.waitRows[0]!.payload).toMatchObject({
      predecessorRunId: result.predecessorRunId,
      closeKind: result.closeKind,
      boundMs: BOUND_MS,
    });
  }

  it("(a) close.done resolves -> the wait resolves", async () => {
    const result = await runWait({ outcome: "resolved", closeKind: "idle_timer" });
    expect(result.settlement).toEqual({ status: "resolved" });
    expect(result.waitRows).toHaveLength(1);
    expect(result.waitRows[0]!.payload).toMatchObject({
      predecessorRunId: result.predecessorRunId, closeKind: "idle_timer", boundMs: BOUND_MS,
    });
    expectCleanedUp(result);
  });

  it("(b) close.done rejects -> the wait still resolves", async () => {
    const result = await runWait({ outcome: "rejected-close", closeKind: "failed_turn" });
    expect(result.settlement).toEqual({ status: "resolved" });
    expect(result.waitRows).toHaveLength(1);
    expect(result.waitRows[0]!.payload).toMatchObject({
      predecessorRunId: result.predecessorRunId, closeKind: "failed_turn", boundMs: BOUND_MS,
    });
    expectCleanedUp(result);
  });

  it("(c) close.done never settles -> rejects with predecessor_close_pending once the bound passes", async () => {
    const result = await runWait({ outcome: "bound-elapsed", closeKind: "idle_timer" });
    expect(result.settlement.status).toBe("rejected");
    if (result.settlement.status !== "rejected") throw new Error("unreachable");
    expect(result.settlement.reason).toBeInstanceOf(AgentDirectoryPreparationDeferral);
    expect(result.settlement.reason).toMatchObject({ code: "predecessor_close_pending" });
    // The timeout must not fire before its real bound; allow clock/scheduler tolerance.
    expect(Date.now() - result.startedAt).toBeGreaterThanOrEqual(BOUND_MS - 50);
    expect(result.waitRows).toHaveLength(1);
    expect(result.waitRows[0]!.payload).toMatchObject({
      predecessorRunId: result.predecessorRunId, closeKind: "idle_timer", boundMs: BOUND_MS,
    });
    expectCleanedUp(result);
  });

  it("(d) the signal aborts -> the wait rejects with signal.reason", async () => {
    const result = await runWait({ outcome: "aborted", closeKind: "failed_turn" });
    expect(result.settlement.status).toBe("rejected");
    if (result.settlement.status !== "rejected") throw new Error("unreachable");
    expect(result.settlement.reason).toBe(result.signal.reason);
    expect(result.settlement.reason).toBe(result.abortReason);
    expect(result.waitRows).toHaveLength(1);
    expect(result.waitRows[0]!.payload).toMatchObject({
      predecessorRunId: result.predecessorRunId, closeKind: "failed_turn", boundMs: BOUND_MS,
    });
    expectCleanedUp(result);
  });

  it("(e) every wait writes exactly ONE heartbeat_run_events row carrying predecessorRunId, closeKind and boundMs", async () => {
    for (const closeKind of ["failed_turn", "idle_timer"] as const) {
      const result = await runWait({ outcome: "resolved", closeKind });
      expectWaitRecord(result);
      const allRows = await waitEventRows(result.runId);
      expect(allRows.filter(row => row.eventType === "native.predecessor_close_wait")).toHaveLength(1);
      expect(allRows).toHaveLength(1);
    }
  });

  it("(f) after each outcome, no abort listener or timer is left behind", async () => {
    for (const outcome of ["resolved", "rejected-close", "bound-elapsed", "aborted"] as const) {
      const result = await runWait({ outcome, closeKind: outcome === "resolved" || outcome === "bound-elapsed" ? "idle_timer" : "failed_turn" });
      expectCleanedUp(result);
    }
  });

  it("(g) THE RECORD: the wait record carries boundMs AND the outcome", async () => {
    function valuesForKey(value: unknown, key: string): unknown[] {
      if (Array.isArray(value)) return value.flatMap(item => valuesForKey(item, key));
      if (typeof value !== "object" || value === null || value instanceof Date) return [];
      return Object.entries(value as Record<string, unknown>).flatMap(([entryKey, entryValue]) =>
        entryKey === key ? [entryValue] : valuesForKey(entryValue, key));
    }

    const expected = [
      { outcome: "resolved" as const, closeKind: "idle_timer" as const },
      { outcome: "rejected-close" as const, closeKind: "failed_turn" as const },
      { outcome: "bound-elapsed" as const, closeKind: "idle_timer" as const },
      { outcome: "aborted" as const, closeKind: "failed_turn" as const },
    ];
    const missing: string[] = [];
    for (const scenario of expected) {
      const result = await runWait(scenario);
      const events = await waitEventRows(result.runId);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, result.runId));
      const bounds = events.flatMap(row => valuesForKey(row.payload, "boundMs"));
      // A wait may record its outcome in the start event, a later event, or the run row.
      const outcomes = [
        ...events.flatMap(row => valuesForKey(row.payload, "outcome")),
        ...valuesForKey(run, "outcome"),
      ];
      if (!bounds.includes(BOUND_MS) || !outcomes.includes(scenario.outcome)) {
        missing.push(`${scenario.outcome}: boundMs=${JSON.stringify(bounds)}, outcomes=${JSON.stringify(outcomes)}`);
      }
    }
    // RED on base 3017a3488aae15a9e10b052d1576a4b1388ab94d:
    // warm-close-admission.fork.ts:27-36 decides the outcome (Promise.race at
    // line 27, abort check at line 36), but the only write is the START event at
    // lines 28-32, whose payload has no outcome. The final outcome must be
    // written into the wait record (the event payload, a later event, or the run row).
    expect(missing, "RED: warm-close-admission.fork.ts:27 decides the outcome and lines 28-32 write only the start record with no outcome; write the final outcome into the wait record").toEqual([]);
  });
});

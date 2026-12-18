// Fork-only never-OK guard for what a finished run keeps alive. On Node 24 a timer, a socket or any other long-lived handle created while
// a run's async scope is active keeps that scope's whole context (AsyncContextFrame) for as long as the handle lives. The run's scope
// holds its trace (native-runner-execution-driver.ts nativeRunnerRegistrationTrace), so whatever the trace still references after the run
// finished stays reachable, including, through the executor's callbacks, the run's control plane.
import { runInNewContext } from "node:vm";
import { setFlagsFromString } from "node:v8";
import { describe, expect, it } from "vitest";
import { createNativeRunTrace } from "./native-run-trace.js";
import { AsyncLocalStorage } from "node:async_hooks";

async function collect(): Promise<void> {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  for (let round = 0; round < 4; round += 1) { gc(); await new Promise<void>(resolveTick => setImmediate(resolveTick)); }
}

describe("what a finished run keeps alive", () => {
  it("lets go of what the trace's finish callback holds once the run is finished, while a timer started in the run's scope is still alive", async () => {
    const runId = "00000000-0000-4000-8000-0000000005a1";
    let held: WeakRef<object> | undefined;
    let timer: NodeJS.Timeout | undefined;
    let finished: Promise<void> | undefined;
    // Stands for what the executor's callbacks keep through their shared function context (the run's control plane and session).
    const retained = (): (() => void) => {
      const plane = { journal: new Array(50_000).fill("committed event") };
      held = new WeakRef(plane);
      return () => { void plane.journal.length; };
    };
    {
      const trace = createNativeRunTrace({ runId, onFinish: retained() });
      // A scope that holds its trace strongly, as the run's scope once did: the trace's own cut must hold without the scope's weak reference.
      await new AsyncLocalStorage<{ runId: string; trace: unknown }>().run({ runId, trace }, async () => {
        // A long-lived handle created inside the run's scope (the lease configuration's age timer is one).
        timer = setTimeout(() => undefined, 600_000);
        timer.unref();
        finished = trace.finish("ok");
        await finished;
      });
    }
    try {
      await collect();
      expect(held!.deref()).toBeUndefined();
    } finally {
      clearTimeout(timer);
    }
  }, 60_000);
});

describe("handles that outlive the run that creates them", () => {
  it("keeps nothing of the run's scope alive for a timer created outside it", async () => {
    const { outsideRunScope } = await import("../outside-run-scope.js");
    let held: WeakRef<object> | undefined;
    let timer: NodeJS.Timeout | undefined;
    await new AsyncLocalStorage<{ runId: string; trace: never }>().run(((): { runId: string; trace: never } => {
      const scope = { journal: new Array(50_000).fill("committed event") };
      held = new WeakRef(scope);
      return { runId: "run", trace: scope as never };
    })(), async () => {
      outsideRunScope(() => { timer = setTimeout(() => undefined, 600_000); timer.unref(); });
    });
    try {
      await collect();
      expect(held!.deref()).toBeUndefined();
    } finally {
      clearTimeout(timer);
    }
  }, 60_000);
});

// A socket of the database pool is created by whichever query first needs a connection. That is often a run's, and the socket keeps the async
// scope it was created in for as long as it is connected (the pool keeps it open for its idle time).
describe("the database pool's sockets", () => {
  it("keep nothing of the run whose query opened them", async () => {
    const { createDb } = await import("@paperclipai/db");
    const { startEmbeddedPostgresTestDatabase } = await import("../../__tests__/helpers/embedded-postgres.js");
    const { runAsCallingRun } = await import("./native-runner-execution-driver.js");
    const database = await startEmbeddedPostgresTestDatabase("run-scope-pool-socket-");
    const db = createDb(database.connectionString);
    let held: WeakRef<object> | undefined;
    let openedBy: number | undefined;
    try {
      await (async () => {
        const trace = createNativeRunTrace({ runId: "00000000-0000-4000-8000-0000000005a2" });
        held = new WeakRef(trace);
        // The first statement of the pool, issued inside the run's scope: its socket is created there.
        await runAsCallingRun("00000000-0000-4000-8000-0000000005a2", trace, async () => { openedBy = (await db.$client`select pg_backend_pid() as pid`)[0]!.pid as number; });
        await trace.finish("ok");
      })();
      await collect();
      // The pool is still connected: the socket is alive, the run's trace must not be reachable through it.
      // Same connection: the backend that answers now is the one whose socket was opened in the run's scope.
      expect(openedBy).toEqual(expect.any(Number));
      expect((await db.$client`select pg_backend_pid() as pid`)[0]!.pid).toBe(openedBy);
      expect(held!.deref()).toBeUndefined();
    } finally {
      await db.$client.end({ timeout: 1 });
      await database.cleanup();
    }
  }, 120_000);

  it("release the trace callback's captured state while its database connection stays open", async () => {
    const { createDb } = await import("@paperclipai/db");
    const { startEmbeddedPostgresTestDatabase } = await import("../../__tests__/helpers/embedded-postgres.js");
    const database = await startEmbeddedPostgresTestDatabase("run-trace-parent-socket-");
    const db = createDb(database.connectionString);
    const backendPid = async () => (await db.$client`select pg_backend_pid() as pid`)[0]!.pid as number;

    async function openInsideTrace() {
      const trace = createNativeRunTrace({ runId: "00000000-0000-4000-8000-0000000005a4" });
      const scope = trace.start("runner.session.startup");
      // Only the work passed to run needs this object, not the runtime parent on the socket.
      const plane = { pid: 0 };
      const held = new WeakRef(plane);
      await trace.run(scope, async () => {
        plane.pid = await backendPid();
      });
      await trace.end(scope);
      await trace.finish("ok");
      return { held, pid: plane.pid };
    }

    try {
      const { held, pid } = await openInsideTrace();
      await collect();
      expect(pid).toBeGreaterThan(0);
      expect(await backendPid()).toBe(pid);
      expect(held.deref()).toBeUndefined();
    } finally {
      await db.$client.end({ timeout: 1 });
      await database.cleanup();
    }
  }, 120_000);
});

// A write made in a finished run's scope (a warm session's idle close, a transport's late acknowledgement: callbacks created while the run's
// scope was active run in it) must not depend on whether the garbage collector has taken the trace yet.
describe("a timing measured in a run's scope after the run finished", () => {
  it.each([false, true])("keeps a late attach receipt out of the other run's trace (drop caller: %s)", async dropCaller => {
    const { createNativeRunnerExecutionDriver, runAsCallingRun } = await import("./native-runner-execution-driver.js");
    const callerId = "run-a", ownerId = "run-b";
    const callerRows: string[] = [], ownerRows: string[] = [];
    const traceFor = (runId: string, rows: string[]) => createNativeRunTrace({ runId,
      onEvent: async event => { rows.push(String(event.payload?.span)); },
    });
    const owner = traceFor(ownerId, ownerRows);
    const driver = createNativeRunnerExecutionDriver({
      binding: { companyId: "company", runId: ownerId }, target: { kind: "local" }, trace: owner,
    });
    const record = (runId: string, name: string) => driver.recordAttachTiming!(runId, [{
      name, parentName: "runner.transport.attach", startedAtMs: 1000, endedAtMs: 1001,
    }]);
    let caller: ReturnType<typeof traceFor> | undefined = traceFor(callerId, callerRows);
    const ref = new WeakRef(caller);
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const late = runAsCallingRun(callerId, caller, async () => {
      record(callerId, "runner.attach.send");
      await gate;
      record(callerId, "runner.attach.result");
    });
    await caller.finish("ok");
    if (dropCaller) { caller = undefined; await collect(); }
    await runAsCallingRun(ownerId, owner, async () => {
      release();
      await late;
      record(ownerId, "runner.attach.observe");
    });
    await owner.finish("ok");
    expect(ref.deref()).toBe(caller);
    expect(callerRows).toEqual(["runner.attach.send", "task.provider_session.measured"]);
    expect(ownerRows).toEqual(["runner.attach.observe", "task.provider_session.measured"]);
  });

  async function lateMeasurement(dropTrace: boolean) {
    const { runAsCallingRun, callingRun } = await import("./native-runner-execution-driver.js");
    const { measureCallingRunOperation } = await import("./runner-operation-timing.js");
    const runId = "00000000-0000-4000-8000-0000000005a3";
    const rows: string[] = [];
    const sink = async (event: { message?: string | null }) => { rows.push(String(event.message)); };
    let keep: ReturnType<typeof createNativeRunTrace> | undefined = createNativeRunTrace({ runId, onEvent: sink, onSpanEvent: sink,
      onDeferredSpanEvents: async events => { rows.push(...events.map(event => String(event.message))); } });
    let rowsAtFinish = 0;
    let open!: () => void;
    const gate = new Promise<void>(resolveGate => { open = resolveGate; });
    const ticks = async () => { for (let tick = 0; tick < 20; tick += 1) await new Promise<void>(resolveTick => setImmediate(resolveTick)); };
    const late = new Promise<{ routed: boolean; value: string; rowsAfter: number }>(resolveLate => {
      // Created inside the run's scope; it runs after the run finished (when the gate opens).
      runAsCallingRun(runId, keep!, () => {
        setImmediate(() => {
          void gate.then(async () => {
            const routed = callingRun() !== undefined;
            const value = await measureCallingRunOperation("runner.transport.command_ack", async () => "done");
            await ticks();
            resolveLate({ routed, value, rowsAfter: rows.length });
          });
        });
      });
    });
    await keep.finish("ok");
    rowsAtFinish = rows.length;
    if (dropTrace) { keep = undefined; await collect(); }
    open();
    const out = await late;
    void keep;
    return { ...out, rowsAtFinish };
  }

  it("is not routed to the finished run while its trace is alive, and writes no row; the work is unchanged", async () => {
    const out = await lateMeasurement(false);
    expect(out).toMatchObject({ routed: false, value: "done" });
    expect(out.rowsAfter).toBe(out.rowsAtFinish);
  }, 60_000);

  it("behaves the same when the trace has been collected", async () => {
    const out = await lateMeasurement(true);
    expect(out).toMatchObject({ routed: false, value: "done" });
    expect(out.rowsAfter).toBe(out.rowsAtFinish);
  }, 60_000);
});

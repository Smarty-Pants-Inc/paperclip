// Fork-only never-OK guard for what a finished run keeps alive. On Node 24 a timer, a socket or any other long-lived handle created while
// a run's async scope is active keeps that scope's whole context (AsyncContextFrame) for as long as the handle lives. The run's scope
// holds its trace (native-runner-execution-driver.ts nativeRunnerRegistrationTrace), so whatever the trace still references after the run
// finished stays reachable, including, through the executor's callbacks, the run's control plane.
import { runInNewContext } from "node:vm";
import { setFlagsFromString } from "node:v8";
import { describe, expect, it } from "vitest";
import { createNativeRunTrace } from "./native-run-trace.js";
import { nativeRunnerRegistrationTrace } from "./native-runner-execution-driver.js";

async function collect(): Promise<void> {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  for (let round = 0; round < 4; round += 1) { gc(); await new Promise(resolveTick => setTimeout(resolveTick, 10)); }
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
      await nativeRunnerRegistrationTrace.run({ runId, trace }, async () => {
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
    await nativeRunnerRegistrationTrace.run(((): { runId: string; trace: never } => {
      const scope = { journal: new Array(50_000).fill("committed event") };
      held = new WeakRef(scope);
      return { runId: "run", trace: scope as never };
    })(), async () => {
      timer = outsideRunScope(() => setTimeout(() => undefined, 600_000));
      timer.unref();
    });
    try {
      await collect();
      expect(held!.deref()).toBeUndefined();
    } finally {
      clearTimeout(timer);
    }
  }, 60_000);
});

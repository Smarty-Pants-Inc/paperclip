// Fork-only guard: a replaced runnerd reaches the server log as bounded fields
// for the run now using the session, and never Runner text.
import { expect, it, vi } from "vitest";
import { NativeSessionDiagnostics } from "./native-session-diagnostics.js";

it("reports a replaced runnerd for the active run without Runner text or a disk-full reading", () => {
  const launching = { companyId: "company", sessionScope: "session", runId: "run-a" };
  const retargeted = { ...launching, runId: "run-b" };
  const serverLog = vi.fn(), sinkA = vi.fn(async () => undefined), sinkB = vi.fn(async () => undefined);
  const channel = new NativeSessionDiagnostics(launching, launching, serverLog, vi.fn());
  const registered = "registered-opaque-value-5d81c0e2";
  channel.activate(launching, sinkA).retire();
  const lease = channel.activate(retargeted, sinkB);
  // The predecessor's output took the run-log path, where registered values are masked.
  channel.record(`[paperclip-runner] runnerd diagnostic: no space left on device ${registered}\n`);
  channel.runnerReplaced({ code: 1, signal: null });
  channel.runnerReplaced({ code: null, signal: `SIGKILL ${registered}` });
  expect(serverLog.mock.calls).toEqual([
    [retargeted, "runner_replaced", { exitCode: 1, signal: null }],
    [retargeted, "runner_replaced", { exitCode: null, signal: null }],
  ]);
  expect(sinkB.mock.calls.slice(1)).toEqual([
    ["stderr", "[paperclip-runner] runnerd diagnostic: the runnerd this recovery replaced ended with code 1\n"],
    ["stderr", "[paperclip-runner] runnerd diagnostic: the runnerd this recovery replaced ended with no exit code or signal\n"],
  ]);
  expect(sinkA).not.toHaveBeenCalled();
  expect(lease.sandboxDiskFullObserved()).toBe(true);
  lease.retire();
  const quiet = channel.activate(retargeted, sinkB);
  channel.runnerReplaced({ code: null, signal: "SIGKILL" });
  expect(quiet.sandboxDiskFullObserved()).toBe(false);
  expect(serverLog).toHaveBeenLastCalledWith(retargeted, "runner_replaced", { exitCode: null, signal: "SIGKILL" });
});

import { describe, expect, it } from "vitest";
import { nativeRunnerConnectionEvent } from "./native-session-executor.js";

// A box lost mid-turn left the chat 'Working' with no event: the runner connection's state reached only the run log.
// Each connection episode is now a typed run event the chat status line reads.
describe("the runner connection's state as a typed run event", () => {
  it("names each episode once: reconnecting, restored, lost or failed", () => {
    expect(nativeRunnerConnectionEvent("authenticated", undefined, false)).toBeNull();
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, false)).toMatchObject({ eventType: "native.runner_connection",
      level: "warn", payload: { state: "reconnecting" } });
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, true)).toBeNull();
    expect(nativeRunnerConnectionEvent("authenticated", undefined, true)).toMatchObject({ payload: { state: "restored" } });
    expect(nativeRunnerConnectionEvent("failed", "runner_sandbox_lost", true)).toMatchObject({ level: "error",
      message: "The computer running this conversation was lost.", payload: { state: "lost", code: "runner_sandbox_lost" } });
    expect(nativeRunnerConnectionEvent("failed", "runner_ingress_unavailable", true)).toMatchObject({
      payload: { state: "failed", code: "runner_ingress_unavailable" } });
  });
});

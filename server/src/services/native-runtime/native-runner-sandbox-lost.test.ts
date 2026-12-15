import { describe, expect, it } from "vitest";
import { RunnerIngressConnectionError } from "../../realtime/runner-prp-outbound.js";
import { nativeRunnerConnectionEvent, nativeSessionFailureDisposition, nativeSessionFailureSourceCode } from "./native-session-executor.js";

// R0d: the box running a live turn was deleted. The transport ends its reconnect grace with a typed
// runner_sandbox_lost; the run is classified by it (recoverable: the same run resumes from the last saved turn
// on a new box), and the person sees a typed connection event instead of an endless 'Working'.
describe("a box lost mid-turn", () => {
  const lost = () => new RunnerIngressConnectionError("runner_sandbox_lost",
    "The box running this conversation was deleted or stopped; it cannot be reconnected.");

  it("is classified by its typed transport failure, however wrapped, and stays recoverable", () => {
    expect(nativeSessionFailureSourceCode(lost())).toBe("runner_sandbox_lost");
    expect(nativeSessionFailureSourceCode(new Error("native session transport failed", { cause: lost() }))).toBe("runner_sandbox_lost");
    const code = nativeSessionFailureSourceCode(lost());
    expect(nativeSessionFailureDisposition(1, new Date(), code)).toMatchObject({ phase: "retryable_failure" });
  });

  it("keeps an ordinary ingress loss as before", () => {
    const unavailable = new RunnerIngressConnectionError("runner_ingress_unavailable", "Runner ingress connection failed.");
    expect(nativeSessionFailureSourceCode(unavailable)).not.toBe("runner_sandbox_lost");
  });

  it("tells the person when the connection drops, comes back, or the box is gone", () => {
    expect(nativeRunnerConnectionEvent("authenticated", undefined, false)).toBeNull();
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, false)).toMatchObject({ eventType: "native.runner_connection",
      level: "warn", payload: { state: "reconnecting" } });
    // One event per episode, not one per redial.
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, true)).toBeNull();
    expect(nativeRunnerConnectionEvent("authenticated", undefined, true)).toMatchObject({ payload: { state: "restored" } });
    expect(nativeRunnerConnectionEvent("failed", "runner_sandbox_lost", true)).toMatchObject({ level: "error",
      message: "The computer running this conversation was lost.", payload: { state: "lost", code: "runner_sandbox_lost" } });
    expect(nativeRunnerConnectionEvent("failed", "runner_ingress_unavailable", true)).toMatchObject({
      payload: { state: "failed", code: "runner_ingress_unavailable" } });
  });
});

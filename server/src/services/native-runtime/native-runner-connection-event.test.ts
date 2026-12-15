import { describe, expect, it } from "vitest";
import { nativeRunnerConnectionEvent, type RunnerConnectionEpisode } from "./native-session-executor.js";

// A box lost mid-turn left the chat 'Working' with no event: the runner connection's state reached only the run log.
// Each lost-connection episode of an authenticated runner is now a typed run event the chat status line reads.
describe("the runner connection's state as a typed run event", () => {
  const fresh = (): RunnerConnectionEpisode => ({ authenticated: false, degraded: false });

  it("names each episode once after an authenticated loss: reconnecting, then restored", () => {
    const episode = fresh();
    expect(nativeRunnerConnectionEvent("authenticated", undefined, episode)).toBeNull();
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, episode)).toMatchObject({ eventType: "native.runner_connection",
      level: "warn", payload: { state: "reconnecting" } });
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, episode)).toBeNull();
    expect(nativeRunnerConnectionEvent("authenticated", undefined, episode)).toMatchObject({ payload: { state: "restored" } });
    // A later loss is a new episode.
    expect(nativeRunnerConnectionEvent("reconnecting", "runner_connection_lease_expired", episode))
      .toMatchObject({ payload: { state: "reconnecting", code: "runner_connection_lease_expired" } });
  });

  it("reports a terminal loss once, lost for a deleted box", () => {
    const episode = fresh();
    nativeRunnerConnectionEvent("authenticated", undefined, episode);
    nativeRunnerConnectionEvent("reconnecting", undefined, episode);
    expect(nativeRunnerConnectionEvent("failed", "runner_sandbox_lost", episode)).toMatchObject({ level: "error",
      message: "The computer running this conversation was lost.", payload: { state: "lost", code: "runner_sandbox_lost" } });
    const other = fresh();
    nativeRunnerConnectionEvent("authenticated", undefined, other);
    expect(nativeRunnerConnectionEvent("failed", "runner_ingress_unavailable", other)).toMatchObject({
      payload: { state: "failed", code: "runner_ingress_unavailable" } });
  });

  // Control: startup retries before the first authenticated connection are not a lost connection.
  it("emits nothing for a startup miss followed by the first authentication", () => {
    const episode = fresh();
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, episode)).toBeNull();
    expect(nativeRunnerConnectionEvent("reconnecting", undefined, episode)).toBeNull();
    expect(nativeRunnerConnectionEvent("authenticated", undefined, episode)).toBeNull();
    expect(nativeRunnerConnectionEvent("failed", "runner_ingress_unavailable", fresh())).toBeNull();
  });
});

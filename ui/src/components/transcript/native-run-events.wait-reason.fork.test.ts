import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { describe, expect, it } from "vitest";
import { nativeRunActivityLabel } from "./native-run-events";

const line = (seq: number, payload: Record<string, unknown>) => ({ seq, eventType: "native.runner_connection", payload }) as unknown as HeartbeatRunEvent;

describe("the status line of a run that waits to be let in again", () => {
  const saving = line(1, { state: "saving_last_turn" });
  const paused = line(2, { state: "not_let_in", check: "agent_not_invokable", line: "This turn waits: the agent is paused or can't start." });

  it("says the server's reason instead of the save it waited for", () => {
    expect(nativeRunActivityLabel([saving])).toBe("Waiting until your last turn is saved…");
    expect(nativeRunActivityLabel([saving, paused])).toBe("This turn waits: the agent is paused or can't start.");
    expect(nativeRunActivityLabel([saving, paused, line(3, { state: "not_started", line: "This turn did not start: the task is not open." })]))
      .toBe("This turn did not start: the task is not open.");
  });

  it("says nothing any more once the run goes on, or without a reason", () => {
    expect(nativeRunActivityLabel([saving, paused, line(3, { state: "restored" })])).toBeUndefined();
    expect(nativeRunActivityLabel([saving, line(2, { state: "not_let_in" })])).toBeUndefined();
  });
});

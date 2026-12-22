// Fork: what the person reads while the next turn waits until the one before is saved.
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import { describe, expect, it } from "vitest";
import { runStartupStageLabel } from "../task-chat/run-startup-stage";
import { nativeRunActivityLabel } from "./native-run-events";

const event = (seq: number, state: string) => ({ id: seq, runId: "run-1", seq, eventType: "native.runner_connection", payload: { state } }) as unknown as HeartbeatRunEvent;

describe("the status line while the last turn is still being saved", () => {
  it("says so, and stops once the save got through", () => {
    expect(nativeRunActivityLabel([event(1, "saving_last_turn")])).toBe("Waiting until your last turn is saved…");
    expect(nativeRunActivityLabel([event(1, "saving_last_turn"), event(2, "restored")])).toBeUndefined();
  });

  it("says the same while the run is not native yet and the page has only its startup stage", () => {
    expect(runStartupStageLabel("saving_last_turn")).toBe(nativeRunActivityLabel([event(1, "saving_last_turn")]));
  });
});

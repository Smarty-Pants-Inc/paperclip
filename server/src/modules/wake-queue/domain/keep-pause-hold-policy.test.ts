import { describe, expect, it } from "vitest";
import { decideWakeOutcome } from "./policy.js";

// Fork-owned: a person's message that was already waiting when a subtree pause started is kept until the
// release (keep_pause_hold), never cancelled by the pause and never promoted during it.
describe("decideWakeOutcome keeps a person's message a pause holds", () => {
  it("keep_pause_hold: a held message stays deferred until the release", () => {
    expect(decideWakeOutcome({
      agent: { agentFound: true, invokable: true },
      pauseHold: { activePauseHold: true, treeHoldInteractionWake: false, heldUntilRelease: true },
    })).toEqual({ kind: "keep_pause_hold" });
  });

  it("keep_pause_hold: the pause keeps a held message for a paused recipient too", () => {
    expect(decideWakeOutcome({
      agent: { agentFound: true, invokable: false, paused: true },
      pauseHold: { activePauseHold: true, treeHoldInteractionWake: false, heldUntilRelease: true },
    })).toEqual({ kind: "keep_pause_hold" });
  });

  it("cancel_pause_hold: without the held fact a wake the pause does not let through is still cancelled", () => {
    expect(decideWakeOutcome({
      agent: { agentFound: true, invokable: true },
      pauseHold: { activePauseHold: true, treeHoldInteractionWake: false, heldUntilRelease: false },
    })).toEqual({ kind: "cancel_pause_hold" });
  });
});

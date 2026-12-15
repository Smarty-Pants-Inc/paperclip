import { describe, expect, it } from "vitest";
import { providerSessionReplaceableAfterStateLoss } from "./native-session-executor.js";

// A conversation whose resume was refused keeps its saved checkpoint as same_session_only: the
// runtime's confirmed-state-loss route (runnerProvedSavedStateGone) must not replace it either.
describe("confirmed provider state loss never replaces a same-session-only checkpoint", () => {
  const pi = { provider: { kind: "pi_rpc" } } as unknown as Parameters<typeof providerSessionReplaceableAfterStateLoss>[1];

  it("refuses replacement for same_session_only", () => {
    expect(providerSessionReplaceableAfterStateLoss({ goal: null, providerRecoveryPolicy: "same_session_only" }, pi)).toBe(false);
  });

  it("keeps the existing rule for other checkpoints", () => {
    expect(providerSessionReplaceableAfterStateLoss({ goal: null }, pi)).toBe(true);
    expect(providerSessionReplaceableAfterStateLoss({ goal: null, providerRecoveryPolicy: "allow_replacement_after_resume_failure" }, pi))
      .toBe(true);
  });
});

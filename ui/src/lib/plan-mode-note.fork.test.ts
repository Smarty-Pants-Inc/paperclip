import { describe, expect, it } from "vitest";
import { planModeNote } from "./plan-mode-note";

describe("planModeNote", () => {
  const pi = { adapterType: "paperclip_runner" as const, adapterConfig: { provider: "pi_rpc" } };
  it.each([
    ["native Pi on a task", pi, false, "This agent plans first and can't change anything."],
    ["native Pi in a chat", pi, true, "This agent is asked to plan first and not to change anything. It isn't prevented."],
    ["native Claude", { adapterType: "paperclip_runner" as const, adapterConfig: { provider: "acpx", acpxAgent: "claude" } }, false,
      "This agent is asked to plan first and not to change anything. It isn't prevented."],
    ["Pi as a local command", { adapterType: "pi_local" as const, adapterConfig: {} }, false,
      "This agent is asked to plan first and not to change anything. It isn't prevented."],
  ])("says what is true for %s", (_name, agent, conversation, note) => {
    expect(planModeNote(agent, conversation)).toBe(note);
  });

  it("says nothing before an agent is chosen", () => expect(planModeNote(undefined, false)).toBeNull());
});

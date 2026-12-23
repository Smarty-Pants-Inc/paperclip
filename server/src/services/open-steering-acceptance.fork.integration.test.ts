import { describe, expect, it } from "vitest";
import { provesNotTaken } from "./open-steering-acceptance.fork.js";

const says = (provider: string, message: string, code = "command_execution_failed") => provesNotTaken(provider, { code, message });

describe("a steered message that ended with an error of the Runner", () => {
  it("was not taken when the model refused it", () => {
    expect(says("codex", `Codex turn steer failed: Codex turn/steer failed: {"code":-32600,"message":"expected active turn id"}`)).toBe(true);
    expect(says("pi_rpc", `Codex turn steer failed: Codex turn/steer failed: {"code":-32000,"message":"pi_steer_not_delivered: no turn takes it"}`)).toBe(true);
  });

  it("was not taken when it was never sent", () => {
    expect(says("codex", "Codex turn steer failed: Codex has no active provider turn")).toBe(true);
    expect(says("acpx", "turn.steer named a stale or inactive turn")).toBe(true);
  });

  it.each([
    ["codex", "Codex turn steer failed: Codex turn/steer response timed out"],
    ["codex", `Codex turn steer failed: Codex turn/steer response timed out; stderr: Codex turn/steer failed: {"code":1}`],
    ["codex", "Codex turn steer failed: Codex turn/steer process exited before responding (exitCode=Some(1), signal=None)"],
    ["codex", "Codex turn steer failed: Codex turn/steer returned an invalid error response"],
    ["codex", "Codex turn steer failed: Broken pipe (os error 32)"],
    ["pi_rpc", `Codex turn steer failed: Codex turn/steer failed: {"code":-32000,"message":"the connection to the model broke"}`],
    ["acpx", "turn.steer is duplicate or exceeds the turn control limit"],
  ])("can have been taken: %s, %s", (provider, message) => {
    expect(says(provider, message)).toBe(false);
  });

  it("can have been taken when the Runner itself doesn't know", () => {
    expect(says("codex", "", "execution_indeterminate")).toBe(false);
    expect(provesNotTaken("codex", null)).toBe(false);
  });
});

import { describe, expect, it } from "vitest";
import { interactionPermissionRefuses, resolveAgentInteractionPermissions } from "@paperclipai/shared";

const peer = "6f1c2b9e-1d2a-4c3b-9e8f-0a1b2c3d4e5f";
const other = "0d9e8f7a-6b5c-4d3e-8f2a-1b0c9d8e7f6a";

describe("incoming interaction permission values", () => {
  it("absent and true allow every sender; false refuses every sender", () => {
    for (const value of [undefined, null, true]) expect(interactionPermissionRefuses(value, peer)).toBe(false);
    expect(interactionPermissionRefuses(false, peer)).toBe(true);
  });

  it("an allowlist admits only its listed senders, and never an unknown one", () => {
    expect(interactionPermissionRefuses({ only: [peer] }, peer)).toBe(false);
    expect(interactionPermissionRefuses({ only: [peer] }, other)).toBe(true);
    expect(interactionPermissionRefuses({ only: [peer] }, null)).toBe(true);
  });

  it("a stored value that is no readable restriction fails closed, and reads as off", () => {
    for (const value of [{ only: [] }, { only: [peer], extra: true }, { only: [7] }, { only: peer }, {}, [peer], "true", "false", 0, 1]) {
      expect(interactionPermissionRefuses(value, peer), JSON.stringify(value)).toBe(true);
      expect(resolveAgentInteractionPermissions({ canReceiveCommentsFromAgents: value }).canReceiveCommentsFromAgents,
        JSON.stringify(value)).toBe(false);
    }
  });
});

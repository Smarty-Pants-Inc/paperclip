import { describe, expect, it } from "vitest";
import { NativeTurnStartRefusedError } from "../../contracts/native-session-backend.js";
import { CodexHarnessSession } from "./codex-harness-session.js";

/** A session opened in `effective`, on a harness that has `modes`. */
function session(effective: "default" | "plan", modes?: readonly ("default" | "plan")[]) {
  return new CodexHarnessSession({
    transport: { setServerRequestHandler() {}, async *notifications() {}, close: async () => undefined } as never,
    runId: "run", normalizedSessionId: "session", opened: { lineage: { threadId: "thread" }, context: { collaborationMode: effective } } as never,
    taskEnvelope: {} as never, conversationMode: "task", resumed: false, activeTurnId: null, sourceSequence: 0, now: () => new Date(),
    runnerInstanceId: "runner", driverKind: "codex", capabilities: {} as never, goalCapability: "disabled" as never,
    goalAvailability: "unavailable" as never, goalReasonCode: null, goalReason: null, dynamicTools: [],
    ...(modes ? { collaborationModes: modes } : {}),
  } as ConstructorParameters<typeof CodexHarnessSession>[0]);
}
const start = (effective: "default" | "plan", requested: "default" | "plan", modes?: readonly ("default" | "plan")[]) =>
  session(effective, modes).startTurn({ message: { role: "user", text: "Go" }, requestedCollaborationMode: requested }).then(() => null, (error: unknown) => error);

describe("a turn whose mode is not the session's", () => {
  it("is refused for good by a harness that has no such mode", async () => {
    const error = await start("default", "plan", ["default"]);
    expect(error).toBeInstanceOf(NativeTurnStartRefusedError);
    expect(error).toMatchObject({ code: "native_turn_start_refused", refusal: { kind: "collaboration_mode", requested: "plan" } });
  });

  it.each([
    ["default", "plan", ["default", "plan"]], ["plan", "default", ["default", "plan"]], ["default", "plan", undefined],
  ] as const)("opened in %s and asked for %s: a harness that has both keeps its ordinary recovery", async (effective, requested, modes) => {
    const error = await start(effective, requested, modes);
    expect(error).toEqual(new Error(`collaboration_mode_mismatch: requested ${requested}, effective ${effective}`));
    expect(error).not.toBeInstanceOf(NativeTurnStartRefusedError);
  });
});

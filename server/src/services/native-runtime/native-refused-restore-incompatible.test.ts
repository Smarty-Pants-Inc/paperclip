import { describe, expect, it } from "vitest";
import { NativeProviderStateIncompatibleError, NativeResumeRequirementUnmetError } from "../../vendor/paperclip-runner/index.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED, nativeCheckpointResumeRefusedAction } from "./native-checkpoint-resume-stop.js";
import { nativeSessionFailureDisposition, nativeSessionFailureSourceCode, refusedConversationRestoreFailure } from "./native-session-executor.js";

// Road's take, C1: the next message on a conversation refused on resume reached the runtime with that requirement,
// and its saved session could not be restored there. The runtime said "incompatible state", and the run's next action
// offered "Retry the task to continue in a fresh provider session", which the refusal forbids (Retry is refused for it).
// With the requirement, it is the refusal again: typed, terminal, and its copy promises no new conversation.
const requirement = { normalizedSessionId: "s", providerSessionId: "p-a", refusedRunId: "r" };
const incompatible = () => new NativeProviderStateIncompatibleError("checkpoint_restore_failed");

describe("a refused conversation whose saved session cannot be restored", () => {
  it("stays the typed refusal, never a fresh-session next action", () => {
    const failure = refusedConversationRestoreFailure(incompatible(), requirement);
    expect(failure).toBeInstanceOf(NativeResumeRequirementUnmetError);
    const code = nativeSessionFailureSourceCode(failure);
    expect(code).toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    expect(nativeSessionFailureDisposition(1, new Date(), code)).toMatchObject({ phase: "terminal_failure" });
    const copy = nativeCheckpointResumeRefusedAction(failure);
    expect(copy).toMatch(/No new conversation was started/);
    expect(copy).not.toMatch(/fresh provider session/);
    expect((failure as Error).message).toContain("checkpoint_restore_failed");
  });

  it("leaves the same failure alone on a conversation that was never refused, and other failures alone", () => {
    const plain = incompatible();
    expect(refusedConversationRestoreFailure(plain, null)).toBe(plain);
    const other = new Error("native_session_interrupted");
    expect(refusedConversationRestoreFailure(other, requirement)).toBe(other);
  });
});

import { describe, expect, it } from "vitest";
import { NATIVE_CHECKPOINT_RESUME_REFUSED, NativeCheckpointResumeRefusedError, findNativeCheckpointResumeRefusal, nativeCheckpointRefusalInRecovery,
  nativeCheckpointRefusalInStoredRunText, nativeCheckpointRefusalInText, nativeCheckpointRefusalProviderFailure,
  nativeCheckpointResumeRefusalEvidence, nativeCheckpointResumeRefusedAction } from "./native-checkpoint-resume-stop.js";
import { nativeSessionFailureDisposition, nativeSessionFailureSourceCode } from "./native-session-executor.js";
import { NativeResumeRequirementUnmetError } from "../../vendor/paperclip-runner/index.js";

// The Pi driver refuses to resume a
// pi_history_v1 conversation the history store could not restore, typed `pi_history_restore_refused`.
// runnerd commits the proxy's startup providerFailure on the failed command, and the transport throws
// with it on `runnerCommandResult`. The run must stop for a person: no same-run replacement, no
// automatic successor, so no new Pi session replaces the conversation.
const RESTORE_MESSAGE = "pi_history_restore_refused: this conversation's saved history could not be restored on this machine "
  + "(cause: pi_history_restore_response_403); it was not replaced by a new conversation, which would lose its context. "
  + "Ask an operator to recover the history store or the conversation's checkpoint (session 01a276b7-81e6-7096-acd7-041d4054bab3), then retry.";

// The shape runnerd-codex-transport's waitForRunnerCommand throws for a failed command (its real resume verbs).
function runnerdStartupFailure(providerFailure: Record<string, unknown> | undefined, commandType: "session.open" | "run.attach" = "session.open") {
  const error = new Error(`PRP command ${commandType} failed: {"result":{"code":"command_execution_failed","message":"Provider request failed"}}`);
  Object.defineProperty(error, "runnerCommandResult", { enumerable: false, value: { commandType, status: "failed", result: {
    code: "command_execution_failed", message: "Codex thread/resume failed",
    ...(providerFailure ? { providerFailure } : {}) } } });
  return error;
}

const piStartup = (providerCode: string | undefined, message: string) => ({ schema: "paperclip.provider-failure.v1",
  provider: "pi_rpc", phase: "startup", category: "invalid_request", retryability: "requires_action",
  message: `pi_startup_refused: ${message}`, ...(providerCode ? { providerCode } : {}) });

describe("a Pi history restore refusal stops the run", () => {
  it.each(["session.open", "run.attach"] as const)("is a checkpoint refusal by its providerCode (%s)", commandType => {
    const error = runnerdStartupFailure(piStartup("pi_history_restore_refused", RESTORE_MESSAGE), commandType);
    expect(findNativeCheckpointResumeRefusal(error)?.reason).toBe("pi_history_restore_refused");
    const code = nativeSessionFailureSourceCode(error);
    expect(code).toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    // Terminal at once: no same-run retry (no archive_before_replacement), no retry timer.
    expect(nativeSessionFailureDisposition(1, new Date(), code)).toMatchObject({ phase: "terminal_failure",
      failureCode: NATIVE_CHECKPOINT_RESUME_REFUSED, nextAttemptAt: null });
    // A refusal on a later attempt (after ordinary interruptions) is never converted to retry exhaustion:
    // the run row's final errorCode stays the typed refusal, which the resume-only fence reads.
    expect(nativeSessionFailureDisposition(3, new Date(), code)).toMatchObject({ phase: "terminal_failure",
      failureCode: NATIVE_CHECKPOINT_RESUME_REFUSED });
  });

  // The executor's recoverSession wrapper throws this before the runtime archives the saved
  // session and opens a replacement (before: archive_before_replacement, then a new session).
  it("stops the resume before any replacement", () => {
    const refusal = nativeCheckpointRefusalInRecovery({ recovered: false, reason: "Provider request failed",
      providerFailure: piStartup("pi_history_restore_refused", RESTORE_MESSAGE) });
    expect(refusal?.reason).toBe("pi_history_restore_refused");
    // The person's text names the safe cause and never promises a fresh start.
    const action = nativeCheckpointResumeRefusedAction(refusal);
    expect(action).toBe("The saved conversation could not be restored (pi_history_restore_response_403). No new conversation was started. "
      + "Repair the restore source, then retry this conversation.");
    expect(action).not.toMatch(/may start a new conversation/);
  });

  // What the run row keeps (resultJson.checkpointResumeRefusal), from the hook's refusal and from runnerd's failure.
  it("keeps the refusal's reason, providerCode and cause as run evidence", () => {
    const failure = piStartup("pi_history_restore_refused", RESTORE_MESSAGE);
    const fromHook = nativeCheckpointRefusalInRecovery({ recovered: false, reason: "Provider request failed", providerFailure: failure });
    const expected = { reason: "pi_history_restore_refused", providerCode: "pi_history_restore_refused",
      cause: "pi_history_restore_response_403" };
    expect(nativeCheckpointResumeRefusalEvidence(fromHook)).toEqual(expected);
    expect(nativeCheckpointResumeRefusalEvidence(runnerdStartupFailure(failure))).toEqual(expected);
    // A wrapper that aggregates attempts (errors[]) keeps it too.
    expect(nativeCheckpointResumeRefusalEvidence(new AggregateError([new Error("replacement failed"), runnerdStartupFailure(failure)],
      "native_session_recovery_failed"))).toEqual(expected);
    expect(nativeCheckpointResumeRefusalEvidence(new Error("runnerd exited while waiting for session.open"))).toBeNull();
    // The run row's providerFailure receipt is this refusal's own typed startup failure.
    expect(nativeCheckpointRefusalProviderFailure(runnerdStartupFailure(failure))).toMatchObject({ provider: "pi_rpc",
      phase: "startup", providerCode: "pi_history_restore_refused" });
  });

  // Only the authenticated typed startup failure counts for a live run; quoted words or a turn-phase code never do.
  it("never classifies a store refusal by its words or outside Pi startup", () => {
    expect(nativeCheckpointRefusalInText(`Codex thread/resume failed: pi_startup_refused: ${RESTORE_MESSAGE}`)).toBeNull();
    expect(nativeSessionFailureSourceCode(new Error(`pi_startup_refused: ${RESTORE_MESSAGE}`))).not.toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    const turn = runnerdStartupFailure({ ...piStartup("pi_history_restore_refused", RESTORE_MESSAGE), phase: "turn" });
    expect(findNativeCheckpointResumeRefusal(turn)).toBeNull();
    // A run already recorded with those words (before the refusal was typed) is still read as refused.
    expect(nativeCheckpointRefusalInStoredRunText(`native_session_recovery_failed: pi_startup_refused: ${RESTORE_MESSAGE}`))
      .toBe("pi_history_restore_refused");
  });

  // An unreadable refusal record is a store refusal too: stop, never replace.
  it("stops on an unreadable refusal record (pi_history_resume_refused)", () => {
    const words = "pi_history_resume_refused: this conversation's resume was refused; not replaced by a new conversation";
    const error = runnerdStartupFailure(piStartup("pi_history_resume_refused", words));
    expect(nativeSessionFailureSourceCode(error)).toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    expect(nativeCheckpointRefusalInStoredRunText(`pi_startup_refused: ${words}`)).toBe("pi_history_resume_refused");
  });

  // The runtime's resume requirement (no replacement, no fresh open, no other identity) stops the run with the same
  // typed refusal, so the next run's fence still holds; a more specific typed Pi refusal it carries wins.
  it("classifies the runtime's unmet resume requirement as the typed refusal", () => {
    const requirement = { normalizedSessionId: "s", providerSessionId: "p-a", refusedRunId: "r" };
    const unmet = new NativeResumeRequirementUnmetError(requirement, "no saved session was recovered for it");
    expect(findNativeCheckpointResumeRefusal(unmet)?.reason).toBe("pi_history_resume_refused");
    expect(nativeSessionFailureSourceCode(unmet)).toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    // The run's evidence keeps the positively bound provider session, so a later refusal cannot lose it.
    expect(nativeCheckpointResumeRefusalEvidence(unmet)).toMatchObject({ reason: "pi_history_resume_refused", boundProviderSessionId: "p-a" });
    // Checked, with no trusted owner: an explicit null, never left for a reader to fill from an incidental checkpoint.
    expect(nativeCheckpointResumeRefusalEvidence(new NativeResumeRequirementUnmetError({ ...requirement, providerSessionId: null }, "x")))
      .toMatchObject({ boundProviderSessionId: null });
    const carried = new NativeResumeRequirementUnmetError(requirement, "replacement refused");
    Object.defineProperty(carried, "recoveryProviderFailure", { value: piStartup("pi_history_restore_refused", RESTORE_MESSAGE) });
    expect(findNativeCheckpointResumeRefusal(carried)?.reason).toBe("pi_history_restore_refused");
  });

  // B6: a restored Pi conversation whose resume is unconfirmed is held, never replaced: typed, terminal, honest copy.
  it("holds an unconfirmed restore", () => {
    const held = new NativeCheckpointResumeRefusedError("pi_history_restore_unconfirmed",
      "pi_history_restore_unconfirmed: the restored conversation could not be resumed exactly; it was not replaced");
    expect(nativeSessionFailureSourceCode(held)).toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    expect(nativeCheckpointResumeRefusedAction(held)).toBe("Restore was not confirmed. The conversation is on hold for reconciliation.");
  });

  it("keeps the stale and missing refusals", () => {
    const error = runnerdStartupFailure(piStartup("pi_history_checkpoint_stale", "pi_history_checkpoint_stale: session x"));
    expect(nativeSessionFailureSourceCode(error)).toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
  });

  it("leaves other Pi startup failures retryable, the non-terminal history codes included", () => {
    const layout = runnerdStartupFailure(piStartup("pi_history_layout_required",
      "pi_history_layout_required: this environment requires the pi_history_v1 layout"));
    expect(nativeSessionFailureSourceCode(layout)).not.toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    const error = runnerdStartupFailure({ ...piStartup(undefined, "Pi exited before ready"), category: "unknown", retryability: "transient" });
    expect(findNativeCheckpointResumeRefusal(error)).toBeNull();
    expect(nativeSessionFailureSourceCode(error)).not.toBe(NATIVE_CHECKPOINT_RESUME_REFUSED);
    // The words alone, in another provider's failure, are not the Pi refusal.
    expect(findNativeCheckpointResumeRefusal(runnerdStartupFailure({ ...piStartup("pi_history_restore_refused", RESTORE_MESSAGE),
      provider: "codex" }))?.reason).not.toBe("pi_history_restore_refused");
  });
});

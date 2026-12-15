import { describe, expect, it } from "vitest";
import { NativeProviderTerminalFailure } from "../../vendor/paperclip-runner/index.js";
import { nativeSessionFailureDisposition, nativeSessionFailureSourceCode } from "./native-session-executor.js";

// R0d RED4 stall: a box deleted mid-turn. Once its connection closed, the remote-runner supervision probe got Boat's
// 404 for the deleted box, and the live turn's notification stream failed closed with that cause. The classifier read
// it as a permanent provider terminal, so the run ended with no same-run resume and the task sat until a person acted.
// It is runner (box) loss: recoverable, the same run resumes from the last saved turn on a new box.
const closed = (cause: string) => new NativeProviderTerminalFailure("notification_transport_failed", false,
  `Notification transport failed closed: ${cause}`);

describe("a box lost mid-turn behind the notification terminal", () => {
  it("is runner loss, recoverable, when supervision found the box deleted (Boat 404)", () => {
    const lost = closed("runner_process_termination_unconfirmed: runnerd process supervision failed: Boat API call failed (404)");
    const code = nativeSessionFailureSourceCode(lost);
    expect(code).toBe("runner_sandbox_lost");
    expect(nativeSessionFailureDisposition(1, new Date(), code)).toMatchObject({ phase: "retryable_failure" });
  });

  it("is runner loss when the transport typed it", () => {
    expect(nativeSessionFailureSourceCode(closed("runner_sandbox_lost: The box running this conversation was deleted or stopped.")))
      .toBe("runner_sandbox_lost");
  });

  it("keeps every other notification and provider terminal as it was", () => {
    expect(nativeSessionFailureSourceCode(closed("native_runner_process_exited: runner exited"))).toBe("native_runner_process_exited");
    // Not proof the box is gone: another Boat failure stays a provider terminal.
    expect(nativeSessionFailureSourceCode(closed("runner_process_termination_unconfirmed: runnerd process supervision failed: Boat API call failed (500)")))
      .toBe("native_provider_terminal_failed");
    expect(nativeSessionFailureSourceCode(closed("provider stream ended"))).toBe("native_provider_terminal_failed");
    expect(nativeSessionFailureSourceCode(new NativeProviderTerminalFailure("turn_binding_mismatch", false, "binding mismatch")))
      .toBe("native_event_replay_conflict");
  });
});

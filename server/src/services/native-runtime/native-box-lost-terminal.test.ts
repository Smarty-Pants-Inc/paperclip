import { describe, expect, it } from "vitest";
import { NativeProviderTerminalFailure } from "../../vendor/paperclip-runner/index.js";
import { nativeSessionFailureDisposition, nativeSessionFailureSourceCode } from "./native-session-executor.js";

// R0d RED4 stall: a box deleted mid-turn. Once its connection closed, the remote-runner supervision probe failed, and
// the live turn's notification stream failed closed with that cause (supervision now names a box the provider's
// inspection found deleted). The classifier read
// it as a permanent provider terminal, so the run ended with no same-run resume and the task sat until a person acted.
// It is runner (box) loss: recoverable, the same run resumes from the last saved turn on a new box.
const closed = (cause: string) => new NativeProviderTerminalFailure("notification_transport_failed", false,
  `Notification transport failed closed: ${cause}`);

describe("a box lost mid-turn behind the notification terminal", () => {
  it("is runner loss, recoverable, when supervision's inspection found the box deleted", () => {
    const lost = closed("runner_process_termination_unconfirmed: runnerd process supervision failed: runner_sandbox_lost: the box running this conversation was deleted or stopped (provider inspection of its lease).");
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
    // Not proof the box is gone: a failed command call (404 for a missing command too, or 500) stays as it was.
    for (const status of ["404", "500"]) expect(nativeSessionFailureSourceCode(closed(
      `runner_process_termination_unconfirmed: runnerd process supervision failed: Boat API call failed (${status})`)))
      .toBe("native_provider_terminal_failed");
    expect(nativeSessionFailureSourceCode(closed("provider stream ended"))).toBe("native_provider_terminal_failed");
    expect(nativeSessionFailureSourceCode(new NativeProviderTerminalFailure("turn_binding_mismatch", false, "binding mismatch")))
      .toBe("native_event_replay_conflict");
  });
});

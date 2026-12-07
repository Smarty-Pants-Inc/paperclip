import { currentRunFailureText } from "./native-exact-resume-failure.js";

/** Only this run's exact current refusal, never a suffix family or a historical chain. */
export function hasRetainedSandboxBindingRefusal(run: { error?: string | null; resultJson?: unknown } | undefined) {
  return currentRunFailureText(run)?.trim() === "native_controller_recovery_missing_evidence:retained_sandbox_binding";
}

/**
 * A failed run whose own session can never be resumed: a person's Retry of it starts fresh.
 * A lost resume state has its own error code; the retained-binding refusal is a plain server
 * error finalized under a generic code, so the run's current failure text must be exactly it.
 */
export function sessionCannotContinue(run: { error?: string | null; errorCode?: string | null; resultJson?: unknown } | undefined) {
  return run?.errorCode === "native_provider_state_incompatible"
    || hasRetainedSandboxBindingRefusal(run);
}

export function resolveSessionContinuity(_provider: unknown, setting: unknown): "paperclip" {
  return setting === "paperclip" ? setting : "paperclip";
}

/** The page-only marker a fresh native session writes (paperclip-control-plane-port.ts). */
export const NATIVE_FRESH_SESSION_MARKER = "New session · Earlier messages and files are still available.";

export function decideNativeContinuation(input: {
  hasSession: boolean; resetRequired?: boolean; wakeReset?: boolean;
}): { continue: boolean; promptOnly: boolean } {
  const retained = input.hasSession && !input.resetRequired && !input.wakeReset;
  return { continue: retained, promptOnly: false };
}

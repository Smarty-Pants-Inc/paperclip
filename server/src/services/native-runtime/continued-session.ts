/** The page-only marker a fresh native session writes (paperclip-control-plane-port.ts). */
export const NATIVE_FRESH_SESSION_MARKER = "New session · Earlier messages are still available.";

export function decideNativeContinuation(input: {
  hasSession: boolean; resetRequired?: boolean; wakeReset?: boolean;
}): { continue: boolean } {
  return { continue: input.hasSession && !input.resetRequired && !input.wakeReset };
}

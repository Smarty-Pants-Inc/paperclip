/** The page-only marker a fresh native session writes (paperclip-control-plane-port.ts). */
export const NATIVE_FRESH_SESSION_MARKER = "New session · Earlier messages are still available.";

// Fork: name only the receiver whose acquisition exhausted the save wait.
export function nativeFreshSessionMarker(runId: string, context: Record<string, unknown>) {
  return context.unsavedOwnerHandoffRunId === runId
    ? "New session · Your last turn couldn't be saved, so this goes on in a new conversation. Earlier messages are still available."
    : NATIVE_FRESH_SESSION_MARKER;
}

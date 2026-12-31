/** The page-only marker a fresh native session writes (paperclip-control-plane-port.ts). */
export const NATIVE_FRESH_SESSION_MARKER = "New session · Earlier messages are still available.";

// Fork: name only the receiver whose acquisition exhausted the save wait.
export function nativeFreshSessionMarker(runId: string, context: Record<string, unknown>) {
  // A last turn that was never saved comes first: the person has to be told that it is missing.
  if (context.unsavedOwnerHandoffRunId === runId) {
    return "New session · Your last turn couldn't be saved, so this goes on in a new conversation. Earlier messages are still available.";
  }
  if (context.savedConversationLostRunId === runId || context.forceFreshSession === true && typeof context.refusedBackupSourceRunId === "string" &&
      context.refusedBackupSourceRunId === context.previousRunId) {
    return "New session · Your saved conversation couldn't be opened, so this answer comes in a new conversation. Earlier messages are still available.";
  }
  return context.forceFreshSession === true && typeof context.refusedBackupSourceRunId === "string" &&
      context.refusedBackupSourceRunId === context.previousRunId
    ? "New session · Your saved conversation couldn't be opened, so this answer comes in a new conversation. Earlier messages are still available."
    : NATIVE_FRESH_SESSION_MARKER;
}

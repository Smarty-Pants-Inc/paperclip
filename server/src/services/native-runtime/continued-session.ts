/** The page-only marker a fresh native session writes (paperclip-control-plane-port.ts). */
export const NATIVE_FRESH_SESSION_MARKER = "New session · Earlier messages are still available.";

// Fork: name only the receiver whose acquisition exhausted the save wait, or the first conversation after a turn whose files are gone.
export function nativeFreshSessionMarker(runId: string, context: Record<string, unknown>, filesLost = false) {
  if (context.savedConversationLostRunId === runId || context.forceFreshSession === true && typeof context.refusedBackupSourceRunId === "string" &&
      context.refusedBackupSourceRunId === context.previousRunId) {
    return "New session · Your saved conversation couldn't be opened, so this answer comes in a new conversation. Earlier messages are still available.";
  }
  return filesLost || context.unsavedOwnerHandoffRunId === runId
    ? "New session · Your last turn couldn't be saved, so this goes on in a new conversation. Earlier messages are still available."
    : NATIVE_FRESH_SESSION_MARKER;
}

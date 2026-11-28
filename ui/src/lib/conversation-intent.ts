/** Reserved conversation runs are not work until a message attaches to them. */
export function isHiddenIntentRun(run: unknown): boolean {
  if (!run || typeof run !== "object" || Array.isArray(run)) return false;
  const context = (run as Record<string, unknown>).contextSnapshot;
  if (!context || typeof context !== "object" || Array.isArray(context)) return false;
  const intent = (context as Record<string, unknown>).conversationIntent;
  if (!intent || typeof intent !== "object" || Array.isArray(intent)) return false;
  const state = (intent as Record<string, unknown>).state;
  return state === "waiting" || state === "expired";
}

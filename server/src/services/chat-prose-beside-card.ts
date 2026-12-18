/**
 * The deployment setting that makes a person's chat read the model's final prose as the reply even when the run owns a pending card or ends yielded with its turn unfinished (the
 * card stays the action). Off by default: unset, the upstream rule holds (a run's own card owns the response). A deployment turns it on by setting
 * PAPERCLIP_CHAT_PROSE_BESIDE_CARD=1 in the server's environment. It is read at each call, so tests and operators need no restart-time wiring.
 */
export const CHAT_PROSE_BESIDE_CARD_ENV = "PAPERCLIP_CHAT_PROSE_BESIDE_CARD";

export function chatProseBesideCardEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const value = env[CHAT_PROSE_BESIDE_CARD_ENV]?.trim().toLowerCase();
  return value === "1" || value === "true" || value === "on";
}

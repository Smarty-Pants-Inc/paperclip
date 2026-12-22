import { PROMPT_INJECTION_DEADLINE_MS, type PromptInjectionFallbackReason } from "@paperclipai/shared";
import type { PromptInjectionProviderOutcome } from "./prompt-injection-provider.js";

/**
 * Every tool result waits for its check. When a connection does not answer, each one would wait for the whole deadline,
 * so after two checks in a row with no answer the built-in patterns decide for a minute. Then one check tries again.
 * A provider that is full says itself how long to wait. This is one process's own memory: a restart, or another server
 * process, starts with no pause.
 */
const NO_ANSWER_LIMIT = 2;
const NO_ANSWER_PAUSE_MS = 60_000;
const MAX_RETRY_AFTER_MS = 5 * 60_000;
// A reply can break a streak of unanswered requests, but cannot retract a different reply's Retry-After.
const retryDeadlines = new Map<string, number>();
const silence = new Map<string, { noAnswer: number; until: number; reason: PromptInjectionFallbackReason }>();

/** Recheck only the provider's deadline at admission, without claiming the trial after silence. */
export function promptInjectionRetryPending(key: string) {
  return (retryDeadlines.get(key) ?? 0) > Date.now();
}

/** Why the patterns decide now, or null when a check may be sent. */
export function promptInjectionPause(key: string): PromptInjectionFallbackReason | null {
  const now = Date.now();
  const retryAt = retryDeadlines.get(key);
  if (retryAt !== undefined) {
    if (now < retryAt) return "provider_rate_limited";
    retryDeadlines.delete(key);
  }
  const state = silence.get(key);
  if (!state?.until) return null;
  if (now < state.until) return state.reason;
  // After silence, this check tries and the others wait for its result, at most one deadline.
  state.until = now + PROMPT_INJECTION_DEADLINE_MS;
  return null;
}

export function recordPromptInjectionOutcome(key: string, outcome: PromptInjectionProviderOutcome, source: "gateway" | "settings_test") {
  const { errorCode, noAnswer, retryAt } = outcome;
  if (errorCode === "input_too_large") return;
  if (errorCode === "provider_rate_limited" && retryAt) {
    const until = Math.min(retryAt, Date.now() + MAX_RETRY_AFTER_MS);
    retryDeadlines.set(key, Math.max(retryDeadlines.get(key) ?? 0, until));
  }
  if (errorCode && noAnswer) {
    const count = (silence.get(key)?.noAnswer ?? 0) + 1;
    silence.set(key, { noAnswer: count, reason: errorCode, until: count < NO_ANSWER_LIMIT ? 0 : Date.now() + NO_ANSWER_PAUSE_MS });
  } else if (source === "gateway" || !silence.get(key)?.until) silence.delete(key);
}

/** Only the complete settings test can end a provider's wait early, not an individual sample. */
export function clearPromptInjectionPause(key: string) {
  retryDeadlines.delete(key);
  silence.delete(key);
}

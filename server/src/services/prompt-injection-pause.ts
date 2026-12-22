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
const connections = new Map<string, { noAnswer: number; until: number; reason: PromptInjectionFallbackReason }>();

/** Why the patterns decide now, or null when a check may be sent. */
export function promptInjectionPause(key: string): PromptInjectionFallbackReason | null {
  const state = connections.get(key);
  if (!state?.until) return null;
  if (Date.now() < state.until) return state.reason;
  // After silence, this check tries and the others wait for its result, at most one deadline.
  if (state.noAnswer) state.until = Date.now() + PROMPT_INJECTION_DEADLINE_MS;
  else connections.delete(key);
  return null;
}

export function recordPromptInjectionOutcome(key: string, outcome: PromptInjectionProviderOutcome) {
  const { errorCode, noAnswer, retryAt } = outcome;
  if (errorCode === "input_too_large") return;
  if (errorCode && noAnswer) {
    const count = (connections.get(key)?.noAnswer ?? 0) + 1;
    connections.set(key, { noAnswer: count, reason: errorCode, until: count < NO_ANSWER_LIMIT ? 0 : Date.now() + NO_ANSWER_PAUSE_MS });
  } else if (errorCode === "provider_rate_limited" && retryAt) {
    connections.set(key, { noAnswer: 0, reason: errorCode, until: Math.min(retryAt, Date.now() + MAX_RETRY_AFTER_MS) });
  } else connections.delete(key);
}

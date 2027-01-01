export const QUESTION_KEY_PREFIX = "paperclip-runner-question:";

/** The idempotency key of the card a run's runtime question is projected to. */
export function nativeQuestionInteractionKey(runId: string, requestId: string): string {
  return `${QUESTION_KEY_PREFIX}${runId}:${requestId}`;
}

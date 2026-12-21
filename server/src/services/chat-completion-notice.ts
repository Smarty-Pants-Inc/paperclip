/**
 * The system warning posted when a completion report is exhausted. Its client
 * request key marks it as product-owned text, never a person's message: the
 * fresh-session handoff leaves it out (native-session-handoff.ts).
 */
export const CHAT_COMPLETION_EXHAUSTED_NOTICE_KEY_PREFIX = "chat-completion-exhausted:";
export const chatCompletionExhaustedNoticeKey = (deliveryId: string) =>
  `${CHAT_COMPLETION_EXHAUSTED_NOTICE_KEY_PREFIX}${deliveryId}`;

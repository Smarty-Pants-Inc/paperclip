/**
 * The comment request id prefix of a primary agent's message to another person's primary agent
 * (primary-agent-messages.ts). addComment's same-run, same-text dedupe also compares the request id when it
 * starts with this prefix, so each idempotency key is its own message.
 */
export const PRIMARY_AGENT_MESSAGE_REQUEST_PREFIX = "primary-agent-message:";

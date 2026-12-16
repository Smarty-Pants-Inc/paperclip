/** What a person's chat message does when it is sent while the agent's reply is in progress: steered into the live
 * turn, held for the next run, or the reply ended so it is answered at once. The agent's own default is
 * runtimeConfig.heartbeat.chatDelivery; the choice a person makes for one message wins over it. The key sits in
 * heartbeat, which the session fingerprint leaves out, so changing it never starts a new session. */
export const AGENT_CHAT_DELIVERIES = ["steer", "queue", "interrupt"] as const;
export type AgentChatDelivery = (typeof AGENT_CHAT_DELIVERIES)[number];

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The agent's saved default, or null when it has none or the saved value is not one of the three words. */
export function readAgentChatDelivery(runtimeConfig: unknown): AgentChatDelivery | null {
  const value = record(record(runtimeConfig).heartbeat).chatDelivery;
  return AGENT_CHAT_DELIVERIES.find(choice => choice === value) ?? null;
}

/**
 * The delivery intent to save with a person's chat message, or undefined when the message is simply sent (the live
 * turn is then steered automatically, as before). A choice made for this message wins: 'steer' means no intent.
 * With no choice, the agent's default 'queue' or 'interrupt' applies, and only while a reply is running: with
 * no live run there is nothing to hold back or end, so the message is sent normally.
 */
export function chatDeliveryForSend(input: {
  requested?: { mode: AgentChatDelivery; runId: string | null } | null;
  agentDefault: AgentChatDelivery | null;
  liveRunId: string | null;
}): { mode: "queue" | "interrupt"; runId: string | null } | undefined {
  if (input.requested) {
    return input.requested.mode === "steer" ? undefined : { mode: input.requested.mode, runId: input.requested.runId };
  }
  if (input.agentDefault === "queue" || input.agentDefault === "interrupt") {
    return input.liveRunId ? { mode: input.agentDefault, runId: input.liveRunId } : undefined;
  }
  return undefined;
}

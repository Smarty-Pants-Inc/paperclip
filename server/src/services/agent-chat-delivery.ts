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
  // TEMPORARY, until an Interrupt keeps the chat's session: a SAVED default of 'interrupt' is read as 'steer' for a
  // plain Send, because an Interrupt that ends the session is not what a saved default should do. A person's explicit
  // Interrupt (the `requested` branch above) is unchanged. Remove this branch, and the default 'interrupt' applies again, once it does.
  if (input.agentDefault === "queue") {
    return input.liveRunId ? { mode: input.agentDefault, runId: input.liveRunId } : undefined;
  }
  return undefined;
}

/** Who wrote a message into an agent's chat: a person, another agent, or an external chat (GitHub). */
export type ChatMessageSource = "person" | "agent" | "external";

/** The receiving agent as the resolver reads it. Only a Runner agent carries the default, as for a person's Send. */
export type ChatDeliveryAgent = { adapterType?: string | null; runtimeConfig?: unknown } | null | undefined;

function ownChatDelivery(agent: ChatDeliveryAgent): AgentChatDelivery | null {
  return agent?.adapterType === "paperclip_runner" ? readAgentChatDelivery(agent.runtimeConfig) : null;
}

/** The agent's own default holds every message into its chat for its next run: people's, other agents' and GitHub's. */
export function agentChatHoldsMessages(agent: ChatDeliveryAgent): boolean {
  return ownChatDelivery(agent) === "queue";
}

/**
 * Whether a message into an agent's chat may be steered into the agent's live turn. The agent's own default decides
 * first, for every message into its chat:
 * - 'steer' steers people's, other agents' and GitHub's messages;
 * - 'queue' holds them all for the next run;
 * - 'interrupt' ends the running reply for a PERSON's message only (the person's send saves that intent); any other
 *   message is steered, so an automated stream cannot cancel every reply.
 * Only a Runner agent carries the default (a person's Send reads it for Runner agents only). With no default, for any
 * other agent, or outside a chat, the instance setting PAPERCLIP_AGENT_CHAT_STEERING decides, exactly as before:
 * a person's message unless it is 'false'; another agent's message in a chat goes in without an announced turn only
 * when it is 'true'; an external chat's message always. A person's choice for one message wins over all of this.
 */
export function chatMessageSteers(input: {
  agent: ChatDeliveryAgent; inChat: boolean; source: ChatMessageSource;
  /** Parked input (left out of a run's opening, with no other route) or a person's explicit Steer for this run: 'queue' does not hold it. */
  exempt?: boolean;
}): boolean {
  const own = input.inChat ? ownChatDelivery(input.agent) : null;
  if (own) return own !== "queue" || input.exempt === true;
  const instance = process.env.PAPERCLIP_AGENT_CHAT_STEERING;
  if (input.source === "person") return instance !== "false";
  if (input.source === "agent") return !input.inChat || instance === "true";
  return true;
}

/**
 * Whether a person may Steer a message into the agent's chat by hand. Any default of the agent's own allows it (the
 * person's choice for one message wins over 'queue' too); with none, the instance setting decides, as before.
 */
export function chatManualSteeringAllowed(input: { agent: ChatDeliveryAgent; inChat: boolean }): boolean {
  if (input.inChat && ownChatDelivery(input.agent) !== null) return true;
  return process.env.PAPERCLIP_AGENT_CHAT_STEERING !== "false";
}

/**
 * A person's explicit Steer of one chat message, chosen at Send: it is carried on that message's own wake, for the run it
 * was sent into, so the selection under lock steers it even when the agent's default is 'queue'.
 */
export const CHAT_EXPLICIT_STEER_KEY = "chatExplicitSteer" as const;

export function chatExplicitSteerPayload(runId: string): Record<string, unknown> {
  return { [CHAT_EXPLICIT_STEER_KEY]: { runId } };
}

/** Whether a wake carries a person's explicit Steer for this run. */
export function wakeCarriesExplicitSteer(payload: unknown, runId: string): boolean {
  const record = payload && typeof payload === "object" && !Array.isArray(payload) ? payload as Record<string, unknown> : {};
  const steer = record[CHAT_EXPLICIT_STEER_KEY];
  return Boolean(steer && typeof steer === "object" && (steer as Record<string, unknown>).runId === runId);
}

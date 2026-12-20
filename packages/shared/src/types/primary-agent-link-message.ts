/**
 * Messages between one person's primary agents in two companies, over their link. A primary agent sends text to
 * the same person's primary agent in the other company; the other server stores it as a comment in the person's
 * private thread there and wakes that primary agent once. Each message has one id on both servers.
 */

/** Where an outbound message stands on the sending server. `not_confirmed` waits for the other server's answer. */
export const PRIMARY_AGENT_LINK_MESSAGE_STATES = ["not_confirmed", "delivered", "refused", "cancelled", "undelivered"] as const;
export type PrimaryAgentLinkMessageState = (typeof PRIMARY_AGENT_LINK_MESSAGE_STATES)[number];

/**
 * What became of the wake an inbound message owes its primary agent. `pending` is stored with the comment and
 * reconciled until it is asked; `requested` means the durable wake request exists (the heartbeat owns what follows).
 */
export const PRIMARY_AGENT_LINK_WAKE_STATES = ["pending", "requested", "skipped"] as const;
export type PrimaryAgentLinkWakeState = (typeof PRIMARY_AGENT_LINK_WAKE_STATES)[number];

/** The wake reason of a delivered link message. Never `issue_commented`: a link message is no person's word. */
export const PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON = "primary_agent_link_message";

/** The machine codes of an agent's own message routes. */
export const PRIMARY_AGENT_LINK_MESSAGE_REFUSAL_CODES = {
  notAPrimaryAgent: "not_a_primary_agent",
  notLinkPerson: "not_link_person",
  responsiblePersonMismatch: "responsible_person_mismatch",
  runNotTaskBound: "run_not_task_bound",
  scopedCredential: "scoped_credential",
  sourcePrivate: "source_private",
  linkStopped: "link_stopped",
  linkPaused: "link_paused",
  needsReissue: "needs_reissue",
  idempotencyConflict: "idempotency_conflict",
  linkRateLimited: "link_rate_limited",
} as const;
export type PrimaryAgentLinkMessageRefusalCode =
  (typeof PRIMARY_AGENT_LINK_MESSAGE_REFUSAL_CODES)[keyof typeof PRIMARY_AGENT_LINK_MESSAGE_REFUSAL_CODES];

/** Messages one half may send or receive in an hour. */
export const PRIMARY_AGENT_LINK_MESSAGES_PER_HOUR = 120;

/** One of the calling primary agent's own links, for its person on this run. Nothing about the other company but its label. */
export interface PrimaryAgentLinkForAgent {
  linkId: string;
  peerCompanyLabel: string | null;
  state: "open" | "waiting_for_peer" | "stopped" | "paused" | "needs_reissue";
  threadIssueId: string | null;
}

/** What a send answers: the message's id on both servers, where it is, and whether this call made anything new. */
export interface PrimaryAgentLinkMessageReceipt {
  linkId: string;
  messageId: string;
  threadIssueId: string;
  commentId: string;
  state: PrimaryAgentLinkMessageState;
  reason: string | null;
  replayed: boolean;
}

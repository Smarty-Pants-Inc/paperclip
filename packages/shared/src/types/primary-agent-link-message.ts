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
  responsiblePersonMissing: "responsible_person_missing",
  linkAgentMismatch: "link_agent_mismatch",
  runNotTaskBound: "run_not_task_bound",
  scopedCredential: "scoped_credential",
  sourcePrivate: "source_private",
  linkStopped: "link_stopped",
  linkPaused: "link_paused",
  needsReissue: "needs_reissue",
  idempotencyConflict: "idempotency_conflict",
  linkRateLimited: "link_rate_limited",
  /** The half holds as many messages as a server keeps for one link. */
  linkLimit: "link_limit",
  /** The agent has answered as often as it may without a word from its person. */
  waitsForPerson: "waits_for_person",
  messageTooLong: "message_too_long",
  messageInvalid: "message_invalid",
  /** The text holds a whole value registered as secret for the run that writes it, or a key or password by its shape. Nothing is saved, nothing leaves. */
  messageHoldsSecret: "message_holds_secret",
} as const;
export type PrimaryAgentLinkMessageRefusalCode =
  (typeof PRIMARY_AGENT_LINK_MESSAGE_REFUSAL_CODES)[keyof typeof PRIMARY_AGENT_LINK_MESSAGE_REFUSAL_CODES];

/**
 * What a settlement or an attempt records about the other server's answer: only these codes, never its text. Any
 * other code it sends is recorded as `peer_code_unrecognized`.
 */
export const PRIMARY_AGENT_LINK_PEER_CODE_UNRECOGNIZED = "peer_code_unrecognized";

/**
 * How long, and how many times, a delivered message's wake is asked again when it could not be asked. Then the wake
 * obligation settles as `wake_expired`, once.
 */
export const PRIMARY_AGENT_LINK_WAKE_RETRY_DEADLINE_MS = 24 * 60 * 60 * 1000;
export const PRIMARY_AGENT_LINK_WAKE_MAX_ATTEMPTS = 12;

/** Messages one half may send or receive in an hour. */
export const PRIMARY_AGENT_LINK_MESSAGES_PER_HOUR = 120;
/** Messages one half keeps for good, sent and received together. Nothing is deleted to make room, so what a link stores has a fixed upper bound. */
export const PRIMARY_AGENT_LINK_MESSAGES_IN_ALL = 100_000;

/**
 * How often one message is tried because its sender repeats the call. Each try leaves one audit row, so this bounds them; after it
 * the same call only says where the message stands, and the outbox goes on by its own schedule until the deadline.
 */
export const PRIMARY_AGENT_LINK_REPEATED_SEND_ATTEMPTS = 50;

/**
 * How often an agent may answer from the link's thread without a word from its person. Two agents that answer each
 * other would go on for ever: each half stops at its own limit and waits for its person to write.
 */
export const PRIMARY_AGENT_LINK_REPLIES_WITHOUT_PERSON = 10;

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

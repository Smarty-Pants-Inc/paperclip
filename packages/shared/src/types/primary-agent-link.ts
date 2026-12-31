/**
 * Links between one person's primary agents in two companies, on one server or on two.
 *
 * A link is the standing permission for a person's primary agent in one company to message that same person's
 * primary agent in another company. Each company keeps its own half of the link; each half governs both
 * directions at its own end. Only an instance admin makes a link. The person stops and restarts their own;
 * an instance admin may stop any one link; the company setting and the server's kill switch pause all of a
 * company's or a server's links while they are set, without being written onto any link.
 */

/** What a half shows: computed at every read from its stored stops, the live settings and the other half's last answer. */
export const PRIMARY_AGENT_LINK_STATES = ["open", "waiting_for_peer", "stopped", "paused", "needs_reissue"] as const;
export type PrimaryAgentLinkState = (typeof PRIMARY_AGENT_LINK_STATES)[number];

/** The four stops stored on a half. */
export const PRIMARY_AGENT_LINK_STOP_KINDS = ["person", "admin", "membership_ended", "primary_agent_replaced"] as const;
export type PrimaryAgentLinkStopKind = (typeof PRIMARY_AGENT_LINK_STOP_KINDS)[number];

/** The two stored ends; only a new make with a later `checkedAt` remakes an ended half. */
export const PRIMARY_AGENT_LINK_ENDED_REASONS = ["membership_ended", "primary_agent_replaced"] as const;
export type PrimaryAgentLinkEndedReason = (typeof PRIMARY_AGENT_LINK_ENDED_REASONS)[number];

/**
 * Why a half cannot be used right now, in the order they are checked. The first four are stored on the half;
 * the rest are read live at each call.
 */
export const PRIMARY_AGENT_LINK_BLOCKS = [
  "person_stopped",
  "admin_stopped",
  "membership_ended",
  "primary_agent_replaced",
  "links_disabled",
  "kill_switch_on",
  "company_setting_off",
  "member_inactive",
  "no_primary_agent",
  "needs_reissue",
] as const;
export type PrimaryAgentLinkBlock = (typeof PRIMARY_AGENT_LINK_BLOCKS)[number];

/** The blocks that are stored on the half (a stop); every other block is a live pause. */
export const PRIMARY_AGENT_LINK_STORED_BLOCKS: readonly PrimaryAgentLinkBlock[] = [
  "person_stopped",
  "admin_stopped",
  "membership_ended",
  "primary_agent_replaced",
];

/** The coarse answer one half gives the other when it refuses: never the exact reason. */
export const PRIMARY_AGENT_LINK_PEER_REFUSALS = ["stopped", "paused"] as const;
export type PrimaryAgentLinkPeerRefusal = (typeof PRIMARY_AGENT_LINK_PEER_REFUSALS)[number];

/** What one server may send the other. `message` is registered by the messaging layer. */
export const PRIMARY_AGENT_LINK_EXCHANGE_KINDS = ["hello", "stop", "message", "account_link", "act"] as const;
export type PrimaryAgentLinkExchangeKind = (typeof PRIMARY_AGENT_LINK_EXCHANGE_KINDS)[number];

export const PRIMARY_AGENT_LINK_AUDIT_EVENT_TYPES = [
  "link_made",
  "link_remade",
  "link_stopped",
  "link_restarted",
  "link_reissue_needed",
  "link_reissued",
  "peer_confirmed",
  "peer_refused",
  "exchange_refused",
  "message_attempt",
  "kill_switch_changed",
  "links_enabled_changed",
  "company_setting_changed",
  "message_sent",
  "message_received",
  "act_sent",
  "act_received",
  "acts_reissue_needed",
] as const;
export type PrimaryAgentLinkAuditEventType = (typeof PRIMARY_AGENT_LINK_AUDIT_EVENT_TYPES)[number];

/** Every machine code a link route or the exchange between servers answers with. */
/**
 * Maximum live replay keys per half. A stop supersedes older keys before this limit is applied.
 * Extra hellos and repeated stops at capacity are refused with 429 `statement_limit`.
 */
export const PRIMARY_AGENT_LINK_SEEN_STATEMENTS_PER_HALF = 20;

export const PRIMARY_AGENT_LINK_REFUSAL_CODES = {
  // Admin routes (make, list, stop, restart, re-issue, audit).
  instanceAdminRequired: "instance_admin_required",
  linksDisabled: "links_disabled",
  peerConflict: "peer_conflict",
  companySettingOff: "company_setting_off",
  killSwitchOn: "kill_switch_on",
  noPrimaryAgent: "no_primary_agent",
  memberInactive: "member_inactive",
  selfLink: "self_link",
  invalidPeerServer: "invalid_peer_server",
  peerServerNotApproved: "peer_server_not_approved",
  noPublicOrigin: "no_public_origin",
  checkedAtInFuture: "checked_at_in_future",
  checkedAtRequired: "checked_at_required",
  // The person's own routes.
  signedInPersonRequired: "signed_in_person_required",
  claimRequired: "claim_required",
  // The exchange between servers.
  assertionInvalid: "assertion_invalid",
  noLink: "no_link",
  claimInvalid: "claim_invalid",
  claimExpired: "claim_expired",
  claimReplayed: "claim_replayed",
  linkLimit: "link_limit",
  stopped: "stopped",
  paused: "paused",
  messageIdConflict: "message_id_conflict",
  bodyTooLarge: "body_too_large",
  envelopeInvalid: "envelope_invalid",
  linkRateLimited: "link_rate_limited",
  staleGeneration: "stale_generation",
  statementReplayed: "statement_replayed",
  statementLimit: "statement_limit",
  // An agent's own routes (messages).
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
} as const;
export type PrimaryAgentLinkRefusalCode =
  (typeof PRIMARY_AGENT_LINK_REFUSAL_CODES)[keyof typeof PRIMARY_AGENT_LINK_REFUSAL_CODES];

/**
 * The settlement of one message in one direction: written once per link, direction and message. A message
 * whose acknowledgement was lost is `not_confirmed`, with the reason `may_have_arrived`, until the other half has said
 * whether it has it; that is not a settlement.
 */
export const PRIMARY_AGENT_LINK_MESSAGE_SETTLEMENTS = ["delivered", "refused", "cancelled", "undelivered"] as const;
export type PrimaryAgentLinkMessageSettlement = (typeof PRIMARY_AGENT_LINK_MESSAGE_SETTLEMENTS)[number];

/** Answers from the other half that end a message (`refused`); retrying with the same id cannot change them. */
export const PRIMARY_AGENT_LINK_TERMINAL_EXCHANGE_CODES = [
  "no_link",
  "stopped",
  "paused",
  "stale_generation",
  "message_id_conflict",
  "envelope_invalid",
  "body_too_large",
  "link_limit",
] as const;
/**
 * Answers after which the same message may be tried again, with a fresh statement and the same message id:
 * no answer (unreachable or a lost acknowledgement), a server error, a rate limit, a refused statement
 * (which also counts toward "needs re-issue").
 */
export const PRIMARY_AGENT_LINK_RETRIABLE_EXCHANGE_CODES = ["unreachable", "server_error", "link_rate_limited", "assertion_invalid"] as const;
/** After a retriable answer, the next attempts wait these long; then every 6 hours until the deadline. */
export const PRIMARY_AGENT_LINK_RETRY_SCHEDULE_MS = [30_000, 120_000, 600_000, 3_600_000, 21_600_000] as const;
/**
 * A message not settled within this long of acceptance becomes `undelivered`, whatever it waited on (re-issue included). One
 * that left this server without an answer is only no longer tried: it stays `not_confirmed`, `may_have_arrived`.
 */
export const PRIMARY_AGENT_LINK_DELIVERY_DEADLINE_MS = 24 * 60 * 60 * 1000;

/** Request header carrying the signed statement on every call between servers. */
export const PRIMARY_AGENT_LINK_ASSERTION_HEADER = "Paperclip-Primary-Agent-Link-Assertion";
/** The JWT `typ` of a link statement; a connection token (`typ: JWT`) is refused. */
export const PRIMARY_AGENT_LINK_ASSERTION_TYP = "paperclip-primary-agent-link+jwt";
/** The path every server serves for calls from the other half; also the statement's audience path. */
export const PRIMARY_AGENT_LINK_EXCHANGE_PATH = "/api/primary-agent-link-exchange";
/** A statement lives this long (`exp` - `iat`, with `nbf` = `iat`). */
export const PRIMARY_AGENT_LINK_ASSERTION_LIFETIME_SECONDS = 60;
/**
 * Clock difference allowed between the two servers, on each side of the statement's lifetime. A statement is
 * accepted from `iat` - 30 s to `exp` + 30 s: a total window of at most 120 seconds. `hello` and `stop` are
 * also refused when their id was seen before; a message's id makes nothing new when repeated.
 */
export const PRIMARY_AGENT_LINK_CLOCK_SKEW_SECONDS = 30;
/** The largest exchange request body a server reads. */
export const PRIMARY_AGENT_LINK_EXCHANGE_MAX_BODY_BYTES = 128 * 1024;
/** The longest message text, the same as a chat message. */
export const PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS = 20_000;
/** `sub` of a link statement: the sender's own user id on the sending server. */
export const PRIMARY_AGENT_LINK_SUBJECT_PREFIX = "primary-agent-link-user:";
/** A company's link issuer path below the server origin; its key set is this path plus `/jwks.json`. */
export function primaryAgentLinkIssuerPath(companyId: string) {
  return `/oidc/companies/${companyId}/primary-agent-links`;
}

export interface PrimaryAgentLinkPeer {
  /** The other server's origin (`scheme://host[:port]`), lower-case. Equal to this server's own for one server. */
  server: string;
  companyId: string;
  /** The person's user id on the other server. */
  userId: string;
}

export interface PrimaryAgentLinkStops {
  person: { at: string } | null;
  admin: { at: string; byUserId: string | null } | null;
  ended: { reason: PrimaryAgentLinkEndedReason; at: string } | null;
}

/** An instance admin's view of one half. */
export interface PrimaryAgentLink {
  id: string;
  companyId: string;
  userId: string;
  primaryAgentId: string | null;
  peer: PrimaryAgentLinkPeer;
  checkedAt: string;
  state: PrimaryAgentLinkState;
  blocks: PrimaryAgentLinkBlock[];
  stops: PrimaryAgentLinkStops;
  /** The first stored stop, in check order, or null. */
  stoppedBy: PrimaryAgentLinkStopKind | null;
  stoppedAt: string | null;
  peerConfirmedAt: string | null;
  peerRefusal: PrimaryAgentLinkPeerRefusal | null;
  peerRefusalAt: string | null;
  /**
   * The exchange's own events on this half, kept as counts with the last time and generations (they write no
   * audit row): confirmations, refusals by the other half, refusals here, and times a re-issue was needed.
   */
  exchange: PrimaryAgentLinkExchangeState;
  /** This half's stop generation, the other half's as it last stated, and whether both are confirmed now. */
  stopGeneration: number;
  peerGeneration: number | null;
  pairConfirmed: boolean;
  reissueNeeded: boolean;
  reissueReason: string | null;
  /** An act came signed with a key that has no trusted path: acts wait for a re-issue. Messages are not affected. */
  actsNeedReissue: boolean;
  /** The other company's keys this half trusts for acts, by id and how each came to be trusted. */
  trustedKeys: Array<{ kid: string; via: string; at: string }> | null;
  threadIssueId: string | null;
  madeBy: string | null;
  /** How this half was made: an instance admin's admin route, or the signed-in person's own account link. */
  madeByKind: "admin" | "person";
  /** The account-link row that ties both halves of a person-made link, or null for an admin-made half. */
  accountLinkId: string | null;
  madeAt: string;
  updatedAt: string;
}

export interface PrimaryAgentLinkExchangeState {
  confirmations: number;
  lastConfirmedAt: string | null;
  peerRefusals: number;
  lastPeerRefusalAt: string | null;
  /** This half's generation the other half refused. */
  lastPeerRefusalGeneration: number | null;
  refusalsHere: number;
  lastRefusalHereAt: string | null;
  lastRefusalHereReason: string | null;
  /** This half's generation and the other half's stated one when this half last refused it. */
  lastRefusalHereGenerations: { local: number | null; peer: number | null } | null;
  reissuesNeeded: number;
}

/** The person's own view of one of their halves. Nothing about the other company but the label they were given. */
export interface PrimaryAgentLinkForPerson {
  id: string;
  companyId: string;
  peerCompanyLabel: string | null;
  state: PrimaryAgentLinkState;
  blocks: PrimaryAgentLinkBlock[];
  stoppedBy: PrimaryAgentLinkStopKind | null;
  peerRefusal: PrimaryAgentLinkPeerRefusal | null;
  /** True only when the person's own Stop is set: they restart only what they stopped. */
  canRestart: boolean;
  canStop: boolean;
  /** Acts on this link wait for an instance admin's re-issue; messages are not affected. */
  actsNeedReissue: boolean;
  threadIssueId: string | null;
  peerConfirmedAt: string | null;
  /** When both halves last confirmed their generations. */
  lastConfirmedAt: string | null;
  /**
   * What this person's primary agent here is still running for the link (filled once messages exist; null
   * until then). It never describes the other company's work: only local runs started by a link message.
   */
  runningWork: PrimaryAgentLinkRunningWork[] | null;
  /** True while this person's primary agent has answered so often without a word from them that it waits for one. */
  waitsForPerson?: true;
}

export interface PrimaryAgentLinkRunningWork {
  runId: string;
  issueId: string | null;
  status: string;
  startedAt: string | null;
}

export interface MakePrimaryAgentLinkResult {
  link: PrimaryAgentLink;
  created: boolean;
  remade: boolean;
}

export interface MakeOwnAccountLinkResult {
  /** The person's own view of both halves (the initiating company's first, the other company's second). */
  links: PrimaryAgentLinkForPerson[];
  created: boolean;
  remade: boolean;
}

export interface PrimaryAgentLinkAuditEvent {
  id: string;
  companyId: string;
  linkId: string | null;
  event: PrimaryAgentLinkAuditEventType;
  direction: "outbound" | "inbound" | null;
  userId: string | null;
  primaryAgentId: string | null;
  messageId: string | null;
  inReplyToMessageId: string | null;
  result: string | null;
  reason: string | null;
  claimedMessageId: string | null;
  wakeRequestId: string | null;
  stopKind: PrimaryAgentLinkStopKind | null;
  localGeneration: number | null;
  peerGeneration: number | null;
  /** For an act: its id on both servers, its listed operation, the status it settled with and the answer's size. */
  actId: string | null;
  operation: string | null;
  httpStatus: number | null;
  sizeBytes: number | null;
  /** On the sending server: the run and the task that sent the act. */
  runId: string | null;
  taskId: string | null;
  /** On the receiving server: who the act came from, built from this half's own stored fields only. */
  originLabel: string | null;
  /** For an act: the hash of its request, the attempt and when it settled; kept for the audit's life. */
  requestSha256: string | null;
  attempt: string | null;
  settledAt: string | null;
  /** On the sending server: the person's chat message that started the run that sent the act. */
  originCommentId: string | null;
  actorType: "user" | "agent" | "system";
  actorId: string;
  createdAt: string;
}

/**
 * The body of a call between servers. Its SHA-256 is bound into the signed statement, and its `kind` must
 * equal the statement's. No company name is ever sent: the person's label for the other company comes only
 * from the instance admin's make call.
 */
export interface PrimaryAgentLinkExchangeEnvelope {
  kind: PrimaryAgentLinkExchangeKind;
  /** The sender half's current stop generation. */
  generation: number;
  /** For `message`: the receiving half's generation the message was accepted against (the confirmed generations). */
  peerGeneration?: number;
  messageId?: string;
  inReplyToMessageId?: string | null;
  /** For `message`: the sending primary agent, signed in the body; a marker only, never authority. */
  senderAgentId?: string;
  body?: string;
  /** For `stop`: the coarse reason the sender's half refuses now. */
  refusal?: PrimaryAgentLinkPeerRefusal;
  /** For `account_link`: the single-use token minted on the peer by the signed-in person. */
  claimId?: string;
  claimToken?: string;
  /**
   * For `act`: the act's id on both servers, the hash of its request, the attempt (`run` or `status`), and for
   * `run` the operation and its arguments.
   */
  actId?: string;
  requestSha256?: string;
  attempt?: "run" | "status";
  operation?: string;
  arguments?: Record<string, string | number | boolean | null>;
}

/** The claims of a signed link statement. */
export interface PrimaryAgentLinkAssertionClaims {
  iss: string;
  sub: string;
  aud: string;
  to_company: string;
  to_user: string;
  kind: PrimaryAgentLinkExchangeKind;
  body_sha256: string;
  iat: number;
  nbf: number;
  exp: number;
  jti: string;
  /**
   * Only from a half that an instance admin made and that is confirmed at that moment, and never in a `stop`:
   * the keys the sending company publishes for links now (its active key and a planned next one), each by id and
   * public-key thumbprint, signed by the key that signs this statement. A receiver that verified the statement with a
   * key it already trusts for acts trusts these too: each next key is vouched for by the key before it.
   */
  link_keys?: Array<{ kid: string; thumbprint: string }>;
}

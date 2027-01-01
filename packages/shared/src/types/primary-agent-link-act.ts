/**
 * Acts over a primary agent link: a person's primary agent in one company makes one listed call as the same
 * person's primary agent in the other company, and reads back a projection of what that call answered.
 *
 * The receiving server runs the call through its own routes, as its own primary agent for the person its half
 * names, with every route guard, permission decision and activity row a run's call gets. An act carries only what
 * that primary agent may already do there, as that server's own checks decide. It answers only a projection: the
 * fields named for each operation, or the code and reason of a refusal. Nothing else crosses.
 */

/**
 * The operations an act may name: one registry, here (the names), in the validators (each operation's arguments)
 * and on the receiving server (how each runs and what it answers). A further operation is one entry in each.
 * Each runs as and targets only the receiving half's current primary agent, for the half's person:
 * - `agent.model.read`: the agent's id, model, status, configuration revision and the time it was last updated;
 * - `agent.model.update`: the model only, on the same harness, provider and AI connection binding, with the
 *   configuration revision the caller last read (a competing edit is refused by the route's own revision check).
 * Anything else is refused before it runs (`operation_not_allowed`).
 */
export const PRIMARY_AGENT_LINK_ACT_OPERATIONS = ["agent.model.read", "agent.model.update"] as const;
export type PrimaryAgentLinkActOperation = (typeof PRIMARY_AGENT_LINK_ACT_OPERATIONS)[number];

/** One act's attempt: `run` asks the other server to run it once; `status` asks what became of it and runs nothing. */
export const PRIMARY_AGENT_LINK_ACT_ATTEMPTS = ["run", "status"] as const;
export type PrimaryAgentLinkActAttempt = (typeof PRIMARY_AGENT_LINK_ACT_ATTEMPTS)[number];

/**
 * Where one act stands, on either server, under its one identity (the link, the act id and the hash of the request):
 * - `in_progress`: accepted and not yet answered;
 * - `settled`: answered once, with the status and the projection (or a refusal before anything ran);
 * - `outcome_unknown`: no usable answer reached the sender, or the receiving server stopped while running it. It
 *   may have run; it never runs again. The sender asks the other server what became of it (a status query), and
 *   the agent reads the agent's model to learn where it stands;
 * - `not_executed` (sender only): the other server has no record of it and can no longer accept the attempt, so it
 *   never ran there. A later run the person's own message started may send it again with the same key.
 */
export const PRIMARY_AGENT_LINK_ACT_STATES = ["in_progress", "settled", "outcome_unknown", "not_executed"] as const;
export type PrimaryAgentLinkActState = (typeof PRIMARY_AGENT_LINK_ACT_STATES)[number];

/** Acts one half may send, and one half may take, in an hour (each end counts its own). Repeats answered from a receipt are not counted. */
export const PRIMARY_AGENT_LINK_ACTS_PER_HOUR = 60;
/**
 * At most this many `act` statement ids are kept for one half while they are current (about 91 s each), apart from
 * the 20 kept for `hello` and `stop`: acts never crowd out a stop.
 */
export const PRIMARY_AGENT_LINK_ACT_STATEMENTS_PER_HALF = 20;
/**
 * How long a receipt and its projection are kept on each server. Past it the receipt is expired, whether or not it was
 * purged yet: a read and a repeat are refused `act_receipt_expired` with the status from the act's audit row, which
 * stays for the audit's life, and the act never runs again.
 */
export const PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
/**
 * How often each server purges every receipt past its retention, with its projection. It also purges at start, and a
 * half prunes its own at each new act. The act's audit row is never purged with it.
 */
export const PRIMARY_AGENT_LINK_ACT_RECEIPT_PURGE_INTERVAL_MS = 60 * 60 * 1000;
/** The sender repeats an unsettled act only within this long of sending it. */
export const PRIMARY_AGENT_LINK_ACT_REPEAT_WINDOW_MS = 24 * 60 * 60 * 1000;
/**
 * How long a receiving server lets an act stay `in_progress`: the exchange's 15-second answer timeout plus a
 * 45-second margin for a slow route and for clocks between processes. The sender has stopped waiting by then; an act
 * still in progress after it was left by a stopped process (or is hung) and becomes `outcome_unknown`, at the next
 * repeat or status query and at server start. It never runs again.
 */
export const PRIMARY_AGENT_LINK_ACT_IN_PROGRESS_BOUND_MS = 60 * 1000;
/** After an unanswered attempt the sending server asks what became of the act by itself, with backoff, for this long. */
export const PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_WINDOW_MS = 10 * 60 * 1000;
export const PRIMARY_AGENT_LINK_ACT_STATUS_QUERY_SCHEDULE_MS = [5_000, 15_000, 45_000, 120_000, 240_000, 600_000] as const;
/** The maximum UTF-8 JSON size of an exchange answer or a complete agent-facing act receipt. */
export const PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES = 16 * 1024;
/** The keys one half trusts for acts: those recorded at the first confirmation and at a re-issue, and those a trusted key signed for. */
export const PRIMARY_AGENT_LINK_TRUSTED_KEYS_PER_HALF = 8;

/** The machine codes of acts: the sending agent's routes and the exchange between servers. */
export const PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES = {
  /** The operation is not on the act list (some are later work, such as answering a card; some never will be). */
  operationNotAllowed: "operation_not_allowed",
  /** The arguments do not fit the operation (a model change takes the model and the revision only). */
  argumentsInvalid: "act_arguments_invalid",
  /** The same act id (the same key from the same task) was already used for another request. */
  idempotencyConflict: "idempotency_conflict",
  rateLimited: "act_rate_limited",
  /** The other server's last confirming answer to this half's `hello` did not list `act`. */
  peerCannotAct: "peer_cannot_act",
  /** The receiving primary agent is paused: only a model change of itself runs. Not the link's `paused`. */
  receiverAgentPaused: "receiver_agent_paused",
  /** The receiving primary agent is terminated, awaiting approval or still being set up: nothing runs. */
  receiverAgentUnavailable: "receiver_agent_unavailable",
  /** The act was signed with a key that has no trusted path for this half: acts wait for an instance admin's re-issue. */
  actsNeedReissue: "acts_need_reissue",
  /** The other server answered as a build that does not take acts. Nothing more is claimed. */
  notSupported: "act_not_supported",
  /** The other server cannot run acts now (no route dispatcher in that process). */
  unavailable: "act_unavailable",
  /** The act is still running on the other server. */
  inProgress: "act_in_progress",
  /** An unsettled act older than the repeat window is not sent again: read the agent to learn its state. */
  repeatExpired: "act_repeat_expired",
  /** The act's receipt is past its retention: its projection is gone, its status stands, and it never runs again. */
  receiptExpired: "act_receipt_expired",
  /** Only a half that an instance admin made carries acts; one the person made carries messages and stops. */
  linkNotAdminMade: "act_link_not_admin_made",
  /** The receiving half authorizes only its own mapped primary agent. */
  targetNotMapped: "act_target_not_mapped",
  /** An act never changes a run or tells a running turn to end. */
  targetRunning: "act_target_running",
  /** The receiver refuses a reset that would discard a task session. */
  sessionPresent: "act_session_present",
  /** The lifetime act audit budget of the half or its company is full. */
  auditLimit: "act_audit_limit",
  /** A session holds goal state or durable goal actions that a reset would delete. */
  goalHistoryPresent: "act_goal_history_present",
  /** The model projection would not fit in the bounded exchange answer. */
  projectionTooLarge: "act_projection_too_large",
  /** The run's task is not the person's own chat, or its start was not the person's own message in it. */
  originNotPerson: "origin_not_person",
  /** The person's message was joined in the run by input the person did not write. */
  originMixed: "origin_mixed",
  /** The run's start is not recorded, or a record is missing or has a form the check does not know. */
  originUnproven: "origin_unproven",
  /** The person has written again in the chat since the messages this turn began with: their newest word comes first. */
  personWroteAgain: "person_wrote_again",
  /** The person decided or wrote on what this turn asked them, and not only with a plain yes that it has. */
  personDeclined: "person_declined",
} as const;
export type PrimaryAgentLinkActRefusalCode =
  (typeof PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES)[keyof typeof PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES];

/** `agent.model.read`. */
export interface PrimaryAgentLinkActModelReadProjection {
  agentId: string;
  model: string | null;
  status: string | null;
  configurationRevision: string;
  updatedAt: string | null;
}

/** `agent.model.update`. */
export interface PrimaryAgentLinkActModelChangeProjection {
  agentId: string;
  model: string | null;
  previousModel: string | null;
  /** Each true when that setting is what it was before the change, as the receiving server compared them. */
  unchanged: { provider: boolean; harness: boolean; binding: boolean };
  configurationRevision: string;
  revisionAt: string | null;
}

export type PrimaryAgentLinkActProjection = PrimaryAgentLinkActModelReadProjection | PrimaryAgentLinkActModelChangeProjection;

/** A refusal by the route the act ran through, or by the act's own rules: its machine code and reason only. */
export interface PrimaryAgentLinkActRefusal {
  code: string | null;
  reason: string | null;
}

/** What the sending agent's act routes answer. Its answer stays in the calling run's own record. */
export interface PrimaryAgentLinkActReceipt {
  linkId: string;
  actId: string;
  operation: string;
  state: PrimaryAgentLinkActState;
  /** The HTTP status of the call the other server ran, or of its refusal; null unless settled. */
  status: number | null;
  result: PrimaryAgentLinkActProjection | null;
  refusal: PrimaryAgentLinkActRefusal | null;
  /** True when the projection is no longer kept (the receipt outlived it); the status still stands. */
  projectionExpired: boolean;
  /** Present only for a success whose result did not fit the exchange or this receipt. The status still stands. */
  projectionOmitted?: true;
  /** True when this call made nothing new: the answer comes from the act's receipt. */
  replayed: boolean;
}

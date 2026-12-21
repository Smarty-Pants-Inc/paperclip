/**
 * Acts over a primary agent link: a person's primary agent in one company makes one listed call as the same
 * person's primary agent in the other company, and reads back a projection of what that call answered.
 *
 * The receiving server runs the call through its own routes, as its own primary agent for the person its half
 * names, with every route guard, permission decision and activity row a run's call gets. It answers only a
 * projection: the fields named for each operation, or the code and reason of a refusal. Nothing else crosses.
 */

/**
 * The operations an act may name. Each one runs as the receiving half's current primary agent, for the half's
 * person, against an agent of that company (by default the primary agent itself):
 * - `agent.read`: the agent's id, model, configuration revision and the time of that revision;
 * - `agent.model.update`: the model only, on the same harness, provider and AI connection, with the configuration
 *   revision the caller last read (a competing edit is refused by the route's own revision check);
 * - `agent.last_run.read`: the agent's last run: its id, status, model, and start and end times.
 * Anything else is refused before it runs (`act_operation_not_allowed`).
 */
export const PRIMARY_AGENT_LINK_ACT_OPERATIONS = ["agent.read", "agent.model.update", "agent.last_run.read"] as const;
export type PrimaryAgentLinkActOperation = (typeof PRIMARY_AGENT_LINK_ACT_OPERATIONS)[number];

/** While the receiving primary agent is paused, only these run: they wake nothing, resume nothing and change no budget. */
export const PRIMARY_AGENT_LINK_ACT_PAUSED_OPERATIONS: readonly PrimaryAgentLinkActOperation[] = ["agent.model.update"];

/**
 * Where one act stands, on either server, under its one identity (the link, the act id and the hash of the request):
 * - `in_progress`: accepted and not yet answered;
 * - `settled`: answered once, with the status and the projection (or a refusal before anything ran);
 * - `outcome_unknown`: the sender got no usable answer. It may have run. A repeat with the same identity reads the
 *   other server's receipt; a timeout is never taken as a failure.
 */
export const PRIMARY_AGENT_LINK_ACT_STATES = ["in_progress", "settled", "outcome_unknown"] as const;
export type PrimaryAgentLinkActState = (typeof PRIMARY_AGENT_LINK_ACT_STATES)[number];

/** Acts one half may send, and one half may take, in an hour (each end counts its own). Repeats answered from a receipt are not counted. */
export const PRIMARY_AGENT_LINK_ACTS_PER_HOUR = 60;
/**
 * At most this many `act` statement ids are kept for one half while they are current (about 91 s each), apart from
 * the 20 kept for `hello` and `stop`: acts never crowd out a stop.
 */
export const PRIMARY_AGENT_LINK_ACT_STATEMENTS_PER_HALF = 20;
/**
 * How long a receipt is kept on each server. The sender repeats an unsettled act only within the repeat window, so a
 * repeat always finds the receiving receipt while it exists; after that the receipt holds no more than its projection.
 */
export const PRIMARY_AGENT_LINK_ACT_RECEIPT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
export const PRIMARY_AGENT_LINK_ACT_REPEAT_WINDOW_MS = 24 * 60 * 60 * 1000;
/** The largest answer to any exchange call the sender reads, on the HTTP path and in process alike. */
export const PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES = 16 * 1024;
/** The key ids one half trusts for acts: those recorded at the make and at a re-issue, and those a trusted key introduced. */
export const PRIMARY_AGENT_LINK_TRUSTED_KEYS_PER_HALF = 8;

/** The machine codes of acts: the sending agent's route and the exchange between servers. */
export const PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES = {
  /** The operation is not on the list, or is one an act may never run. */
  operationNotAllowed: "act_operation_not_allowed",
  /** The arguments do not fit the operation (a model change takes the model and the revision only). */
  argumentsInvalid: "act_arguments_invalid",
  /** The act id was already used on this link with another request. */
  conflict: "act_conflict",
  rateLimited: "act_rate_limited",
  /** The receiving primary agent is paused: only a model change runs. */
  agentPaused: "agent_paused",
  /** The receiving primary agent is terminated, awaiting approval or still being set up: nothing runs. */
  agentUnavailable: "agent_unavailable",
  /** The statement was signed with a key this half has no trust decision for. An instance admin re-issues the half. */
  keyNotTrusted: "key_not_trusted",
  /** The other server answered as a build that does not take acts. Nothing more is claimed. */
  notSupported: "act_not_supported",
  /** The other server cannot run acts now (no route dispatcher in that process). */
  unavailable: "act_unavailable",
  /** An unsettled act older than the repeat window is not sent again: read the agent to learn its state. */
  repeatExpired: "act_repeat_expired",
  /** The run that asks has no recorded initiating delivery. */
  originMissing: "act_origin_missing",
  /** The run's task is not the person's own chat with this primary agent. */
  originNotChat: "act_origin_not_chat",
  /** The run was started by a message the person did not write (another agent's or person's comment, or none). */
  originNotPerson: "act_origin_not_person",
  /** The run was started by a routine, a schedule, a monitor or another automatic wake. */
  originScheduled: "act_origin_scheduled",
  /** The run continues earlier work rather than answering a new message. */
  originContinuation: "act_origin_continuation",
  /** The run is a retry. */
  originRetry: "act_origin_retry",
  /** The run's inputs include one the person did not write. */
  originMixedInputs: "act_origin_mixed_inputs",
} as const;
export type PrimaryAgentLinkActRefusalCode =
  (typeof PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES)[keyof typeof PRIMARY_AGENT_LINK_ACT_REFUSAL_CODES];

/** `agent.read`. */
export interface PrimaryAgentLinkActAgentProjection {
  agentId: string;
  model: string | null;
  configurationRevision: string;
  /** When the agent's configuration last changed. */
  revisionAt: string | null;
}

/** `agent.model.update`. */
export interface PrimaryAgentLinkActModelChangeProjection {
  agentId: string;
  previousModel: string | null;
  model: string | null;
  /** True when the harness, the provider and the AI connection binding are what they were before the change. */
  providerHarnessAndBindingUnchanged: boolean;
  configurationRevision: string;
  revisionAt: string | null;
}

/** `agent.last_run.read`. */
export interface PrimaryAgentLinkActLastRunProjection {
  agentId: string;
  run: {
    runId: string;
    status: string;
    model: string | null;
    startedAt: string | null;
    finishedAt: string | null;
  } | null;
}

export type PrimaryAgentLinkActProjection =
  | PrimaryAgentLinkActAgentProjection
  | PrimaryAgentLinkActModelChangeProjection
  | PrimaryAgentLinkActLastRunProjection;

/** A refusal by the route the act ran through, or by the act's own rules: its machine code and reason only. */
export interface PrimaryAgentLinkActRefusal {
  code: string | null;
  reason: string | null;
}

/** What the sending agent's act route answers. Its answer stays in the calling run's own record. */
export interface PrimaryAgentLinkActReceipt {
  linkId: string;
  actId: string;
  operation: string;
  state: PrimaryAgentLinkActState;
  /** The HTTP status of the call the other server ran, or of its refusal; null while the outcome is unknown. */
  status: number | null;
  result: PrimaryAgentLinkActProjection | null;
  refusal: PrimaryAgentLinkActRefusal | null;
  /** True when this call made nothing new: the answer comes from the act's receipt. */
  replayed: boolean;
}

/** One of the calling primary agent's own links, for its person on this run. Nothing about the other company but its label. */
export interface PrimaryAgentLinkForAgent {
  linkId: string;
  peerCompanyLabel: string | null;
  state: "open" | "waiting_for_peer" | "stopped" | "paused" | "needs_reissue";
  threadIssueId: string | null;
}

import { z } from "zod";
import {
  PRIMARY_AGENT_LINK_EXCHANGE_KINDS,
  PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS,
  PRIMARY_AGENT_LINK_PEER_REFUSALS,
} from "../types/primary-agent-link.js";
import { primaryAgentLinkActArgumentsSchema } from "./primary-agent-link-act.js";

const peerServerSchema = z.string().trim().min(1).max(2048);
/** An account id that somebody typed in, before it is stored or sent: never an email address or a name with a space or a dot. */
const peerAccountIdSchema = z.string().trim().min(1).max(256)
  .regex(/^[A-Za-z0-9][A-Za-z0-9_-]*$/, "Give the account id, not an email address or a name: only letters, digits, - and _.");

/** R1: an instance admin makes (or reads back, or remakes) one half. Only public facts cross: an address and two ids. */
export const makePrimaryAgentLinkSchema = z.object({
  userId: z.string().trim().min(1).max(256),
  peer: z.object({
    server: peerServerSchema,
    companyId: z.string().uuid(),
    userId: peerAccountIdSchema,
    companyName: z.string().trim().max(200).optional().nullable(),
  }).strict(),
  /** The evidence date of the checked line that these two logins are one person. */
  checkedAt: z.string().datetime({ offset: true }),
}).strict();
export type MakePrimaryAgentLink = z.infer<typeof makePrimaryAgentLinkSchema>;

/**
 * A signed-in person links their own accounts in two companies on one server, or across two servers with a
 * claim token minted on the peer. The actor is the person; no admin-supplied user id or evidence date is taken.
 * `peer.server` may be omitted (or equal this server's own origin) for the one-server path.
 */
export const makeOwnAccountLinkSchema = z.object({
  peer: z.object({
    server: peerServerSchema.optional(),
    companyId: z.string().uuid(),
    userId: peerAccountIdSchema,
    companyName: z.string().trim().max(200).optional().nullable(),
  }).strict(),
  claimToken: z.string().trim().min(1).max(4096).optional(),
}).strict();
export type MakeOwnAccountLink = z.infer<typeof makeOwnAccountLinkSchema>;

/** The person signed in on the peer mints a single-use claim bound to their account, company and the other origin. */
export const createAccountLinkClaimSchema = z.object({
  peer: z.object({
    server: peerServerSchema,
    companyId: z.string().uuid(),
    userId: peerAccountIdSchema,
  }).strict(),
}).strict();
export type CreateAccountLinkClaim = z.infer<typeof createAccountLinkClaimSchema>;

export const listPrimaryAgentLinksQuerySchema = z.object({
  userId: z.string().trim().min(1).max(256).optional(),
}).strict();
export type ListPrimaryAgentLinksQuery = z.infer<typeof listPrimaryAgentLinksQuerySchema>;

export const primaryAgentLinkAuditQuerySchema = z.object({
  linkId: z.string().uuid().optional(),
  limit: z.coerce.number().int().min(1).max(500).default(100),
}).strict();
export type PrimaryAgentLinkAuditQuery = z.infer<typeof primaryAgentLinkAuditQuerySchema>;

/**
 * A rotation of the company's link signing keys: `begin` publishes a next key (and says hello to the company's halves
 * with it named), `complete` makes it sign once it has been published 24 hours, `emergency` replaces every key at once.
 */
export const primaryAgentLinkKeyRotationSchema = z.object({ step: z.enum(["begin", "complete", "emergency"]) }).strict();

/** Admin stop and restart take no fields. */
export const primaryAgentLinkEmptyBodySchema = z.object({}).strict();

/**
 * Re-issue: clears "needs re-issue" and re-binds the half to this server's current address. A new address for
 * the other server is a new bind: it needs a fresh `checkedAt`, later than the half's.
 */
export const reissuePrimaryAgentLinkSchema = z.object({
  peer: z.object({ server: peerServerSchema }).strict().optional(),
  checkedAt: z.string().datetime({ offset: true }).optional(),
}).strict();
export type ReissuePrimaryAgentLink = z.infer<typeof reissuePrimaryAgentLinkSchema>;

/** The body of a call from the other half. Text only; its hash is bound into the signed statement. */
export const primaryAgentLinkExchangeEnvelopeSchema = z.object({
  kind: z.enum(PRIMARY_AGENT_LINK_EXCHANGE_KINDS),
  generation: z.number().int().min(0).max(2_147_483_647),
  peerGeneration: z.number().int().min(0).max(2_147_483_647).optional(),
  messageId: z.string().uuid().optional(),
  inReplyToMessageId: z.string().uuid().optional().nullable(),
  senderAgentId: z.string().uuid().optional(),
  body: z.string().max(PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS).optional(),
  refusal: z.enum(PRIMARY_AGENT_LINK_PEER_REFUSALS).optional(),
  claimId: z.string().uuid().optional(),
  claimToken: z.string().trim().min(1).max(256).optional(),
  // An act: its id on both servers, its request's hash and attempt, and for a run the operation and its arguments
  // (checked by the receiver against its own list). Any other field is refused, as for every kind.
  actId: z.string().uuid().optional(),
  requestSha256: z.string().regex(/^[0-9a-f]{64}$/).optional(),
  attempt: z.enum(["run", "status"]).optional(),
  operation: z.string().min(1).max(64).optional(),
  arguments: primaryAgentLinkActArgumentsSchema.optional(),
}).strict();
export type PrimaryAgentLinkExchangeEnvelopeInput = z.infer<typeof primaryAgentLinkExchangeEnvelopeSchema>;

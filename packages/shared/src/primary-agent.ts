import { z } from "zod";
import { multilineTextSchema } from "./validators/text.js";

export interface PrimaryAgentPreference {
  companyId: string;
  userId: string;
  primaryAgentId: string | null;
  initialized: boolean;
  /** The person's own choice: false keeps their primary agent off other people's SMARTIES list. Default true. */
  listed: boolean;
  /** The person's own switch: their primary agent may answer the cards and approvals that are theirs, and read their Inbox, in a run their own chat message started. Default false. */
  answersEnabled?: boolean;
  /** When the person confirmed the switch's wider meaning ("acts with my authority here") once; absent until then. */
  authorityConfirmedAt?: string;
  /** Present once the person has set their switch, on or off: from then on no Retry grant counts on their primary agent. */
  answersEverSet?: true;
}

export const updatePrimaryAgentSchema = z.object({
  primaryAgentId: z.string().uuid(),
}).strict();

export type UpdatePrimaryAgent = z.infer<typeof updatePrimaryAgentSchema>;

/** A primary agent's message to another person's primary agent, addressed by the person. */
export const primaryAgentMessageSchema = z.object({
  body: multilineTextSchema.pipe(z.string().trim().min(1).max(20000)),
  idempotencyKey: z.string().trim().min(1).max(240),
}).strict();

export type PrimaryAgentMessage = z.infer<typeof primaryAgentMessageSchema>;

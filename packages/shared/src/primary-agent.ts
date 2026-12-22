import { z } from "zod";
import { multilineTextSchema } from "./validators/text.js";

/** start: it starts at once, for the person who asked. wait: it waits for the owner's yes. no: it is refused. */
export const PRIMARY_AGENT_HANDOVER_CHOICES = ["start", "wait", "no"] as const;
export type PrimaryAgentHandoverChoice = (typeof PRIMARY_AGENT_HANDOVER_CHOICES)[number];

export interface PrimaryAgentPreference {
  companyId: string;
  userId: string;
  primaryAgentId: string | null;
  initialized: boolean;
  /** The person's own choice: false keeps their primary agent off other people's SMARTIES list. Default true. */
  listed: boolean;
  /** The person's own choice for work that somebody else's agent gives their primary agent. Default "start". */
  handover: PrimaryAgentHandoverChoice;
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

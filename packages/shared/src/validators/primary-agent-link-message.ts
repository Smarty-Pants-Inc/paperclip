import { z } from "zod";
import { PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS } from "../types/primary-agent-link.js";

/** A primary agent's message to the same person's primary agent in another company: text only. */
export const sendPrimaryAgentLinkMessageSchema = z.object({
  body: z.string().trim().min(1).max(PRIMARY_AGENT_LINK_MESSAGE_MAX_CHARS),
  idempotencyKey: z.string().trim().min(1).max(240),
  inReplyToMessageId: z.string().uuid().optional().nullable(),
}).strict();
export type SendPrimaryAgentLinkMessage = z.infer<typeof sendPrimaryAgentLinkMessageSchema>;

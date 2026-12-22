import { z } from "zod";
import { PRIMARY_AGENT_HANDOVER_CHOICES } from "./primary-agent.js";

/** PUT /companies/:companyId/primary-agent/me/listing: only the signed-in person, for their own row. */
export const updatePrimaryAgentListingSchema = z.object({
  listed: z.boolean(),
}).strict();

export type UpdatePrimaryAgentListing = z.infer<typeof updatePrimaryAgentListingSchema>;

/** PUT /companies/:companyId/primary-agent/me/handover: only the signed-in person, for their own row. */
export const updatePrimaryAgentHandoverSchema = z.object({
  handover: z.enum(PRIMARY_AGENT_HANDOVER_CHOICES),
}).strict();

export type UpdatePrimaryAgentHandover = z.infer<typeof updatePrimaryAgentHandoverSchema>;

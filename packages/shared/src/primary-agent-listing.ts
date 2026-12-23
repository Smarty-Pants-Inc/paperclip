import { z } from "zod";

/** PUT /companies/:companyId/primary-agent/me/listing: only the signed-in person, for their own row. */
export const updatePrimaryAgentListingSchema = z.object({
  listed: z.boolean(),
}).strict();

export type UpdatePrimaryAgentListing = z.infer<typeof updatePrimaryAgentListingSchema>;

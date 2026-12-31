import { z } from "zod";

/** PUT /companies/:companyId/primary-agent/me/listing: only the signed-in person, for their own row. */
export const updatePrimaryAgentListingSchema = z.object({
  listed: z.boolean(),
}).strict();

export type UpdatePrimaryAgentListing = z.infer<typeof updatePrimaryAgentListingSchema>;

/** PUT /companies/:companyId/primary-agent/me/answers: only the signed-in person, for their own row. */
export const updatePrimaryAgentAnswersSchema = z.object({
  enabled: z.boolean(),
}).strict();

export type UpdatePrimaryAgentAnswers = z.infer<typeof updatePrimaryAgentAnswersSchema>;

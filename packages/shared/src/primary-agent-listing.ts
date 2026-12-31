import { z } from "zod";

/** PUT /companies/:companyId/primary-agent/me/listing: only the signed-in person, for their own row. */
export const updatePrimaryAgentListingSchema = z.object({
  listed: z.boolean(),
}).strict();

export type UpdatePrimaryAgentListing = z.infer<typeof updatePrimaryAgentListingSchema>;

/** The switch's wider meaning, which its page names when the person confirms it: "My Smarty acts with my authority here". */
export const PRIMARY_AGENT_AUTHORITY_MEANING = "acts_with_my_authority" as const;

/**
 * PUT /companies/:companyId/primary-agent/me/answers: only the signed-in person, for their own row. `confirmMeaning`
 * is sent only by the page that shows the wider label: with the switch on (or turned on by this call), it records that
 * the person confirmed that meaning once. A call without it (an older page) sets the switch and confirms nothing.
 */
export const updatePrimaryAgentAnswersSchema = z.object({
  enabled: z.boolean(),
  confirmMeaning: z.literal(PRIMARY_AGENT_AUTHORITY_MEANING).optional(),
}).strict();

export type UpdatePrimaryAgentAnswers = z.infer<typeof updatePrimaryAgentAnswersSchema>;

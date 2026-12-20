import { z } from "zod";

export interface PrimaryAgentPreference {
  companyId: string;
  userId: string;
  primaryAgentId: string | null;
  initialized: boolean;
  /** The person's own choice: false keeps their primary agent off other people's SMARTIES list. Default true. */
  listed: boolean;
}

export const updatePrimaryAgentSchema = z.object({
  primaryAgentId: z.string().uuid(),
}).strict();

export type UpdatePrimaryAgent = z.infer<typeof updatePrimaryAgentSchema>;

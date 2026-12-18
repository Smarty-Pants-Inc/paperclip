import { z } from "zod";

export const companyRecoveryActionsQuerySchema = z.object({
  status: z.enum(["open", "recent"]).default("open"),
  since: z.iso.datetime({ offset: true }).optional(),
  limit: z.coerce.number().int().min(1).max(100).default(50),
  offset: z.coerce.number().int().nonnegative().default(0),
}).strict();

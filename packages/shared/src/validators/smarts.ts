import { z } from "zod";

export const SMARTS_LIST_DEFAULT_LIMIT = 50;
export const SMARTS_LIST_MAX_LIMIT = 100;
/** The most pinned Smarts one request may ask the titles of. */
export const SMARTS_LIST_MAX_IDS = 100;

const smartIdsSchema = z.string().max(SMARTS_LIST_MAX_IDS * 40)
  .transform(value => [...new Set(value.split(",").map(id => id.trim().toLowerCase()).filter(Boolean))])
  .pipe(z.array(z.string().guid()).min(1).max(SMARTS_LIST_MAX_IDS));

export const listSmartsQuerySchema = z.object({
  q: z.string().trim().max(160).optional(),
  /** Comma-separated document ids: answers with these only, in one page. */
  ids: smartIdsSchema.optional(),
  limit: z.coerce.number().int().min(1).max(SMARTS_LIST_MAX_LIMIT).optional().default(SMARTS_LIST_DEFAULT_LIMIT),
  cursor: z.string().min(1).max(200).optional(),
});

/** A Smart is one of Paperclip's own documents. Its id is the document's, so its address outlives its title. */
export const smartSchema = z.object({
  id: z.string().guid(),
  title: z.string(),
  /** It opens in the editor for this person. Any other document opens as in its task. */
  living: z.boolean(),
  /** Where the document is kept, for the calls that read and write a task's documents. */
  issueId: z.string().guid(),
  documentKey: z.string(),
  /** The task it belongs to; null when it was made on the Smarts page. */
  task: z.object({ identifier: z.string(), title: z.string() }).nullable(),
  project: z.object({ id: z.string().guid(), name: z.string() }).nullable(),
  updatedAt: z.string(),
});

export const smartsListSchema = z.object({
  smarts: z.array(smartSchema),
  nextCursor: z.string().nullable(),
});

export const createSmartSchema = z.object({
  title: z.string().trim().min(1).max(200),
  /** The project whose people may open it; null for everybody in the organization. */
  projectId: z.string().guid().nullable().optional(),
}).strict();

export type ListSmartsQuery = z.infer<typeof listSmartsQuerySchema>;
export type Smart = z.infer<typeof smartSchema>;
export type SmartsList = z.infer<typeof smartsListSchema>;
export type CreateSmart = z.infer<typeof createSmartSchema>;

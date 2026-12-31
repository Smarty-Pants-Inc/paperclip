import { z } from "zod";

const sidebarOrderedIdSchema = z.string().guid();

export const sidebarOrderPreferenceSchema = z.object({
  orderedIds: z.array(sidebarOrderedIdSchema),
  updatedAt: z.coerce.date().nullable(),
  pinnedNavigation: z.array(z.string()).nullable().optional(),
});

export const upsertSidebarOrderPreferenceSchema = z.object({
  orderedIds: z.array(sidebarOrderedIdSchema),
});

export type UpsertSidebarOrderPreference = z.infer<typeof upsertSidebarOrderPreferenceSchema>;

const pinList = z.array(z.string().min(1).max(256)).max(4096);
const pinWrite = z.object({ expectedUserId: z.string().min(1), pinnedNavigation: pinList }).strict();

// Pin updates must not overwrite the project order (and vice versa).
export const upsertCompanySidebarPreferenceSchema = z.union([
  upsertSidebarOrderPreferenceSchema.strict(),
  pinWrite.extend({ importOnly: z.literal(true) }),
  pinWrite.extend({ importOnly: z.literal(false).optional(), expectedPinnedNavigation: pinList.nullable() }),
]);

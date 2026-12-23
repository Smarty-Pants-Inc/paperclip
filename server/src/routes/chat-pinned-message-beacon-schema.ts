import { z } from "zod";
import { HEARTBEAT_RUN_STATUSES } from "@paperclipai/shared";

// The request body alone, with no service imports, so the OpenAPI registry can read it without an import cycle.

/**
 * What a chat page held while a person's message stayed pinned at the bottom although a run linked to it had
 * drawn work. Ids, flags and one small number only: never message text, headers or tokens.
 */
export const chatPinnedMessageBeaconSchema = z.object({
  commentId: z.uuid(),
  runId: z.uuid(),
  linkedByWindow: z.boolean(),
  linkedBySnapshot: z.boolean(),
  openingReadSeen: z.boolean(),
  outputSeen: z.boolean(),
  windowRowStatus: z.enum([...HEARTBEAT_RUN_STATUSES, "none", "other"]),
  windowRowStartedAt: z.boolean(),
  socketConnected: z.boolean(),
  visibilityState: z.enum(["visible", "hidden", "prerender", "other"]),
  secondsPinned: z.number().int().min(0).max(86_400),
}).strict();

export type ChatPinnedMessageBeacon = z.infer<typeof chatPinnedMessageBeaconSchema>;

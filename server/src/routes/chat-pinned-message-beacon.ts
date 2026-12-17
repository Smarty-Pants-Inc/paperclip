import { Router } from "express";
import { z } from "zod";
import { HEARTBEAT_RUN_STATUSES } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { assertBoard, assertCompanyAccess, getActorInfo } from "./authz.js";

const DEFAULT_RATE_LIMIT_WINDOW_MS = 60_000;
const DEFAULT_MAX_BEACONS_PER_WINDOW = 20;
const MAX_TRACKED_ACTORS = 2_000;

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

export interface ChatPinnedMessageBeaconRouteOptions {
  windowMs?: number;
  maxPerWindow?: number;
  now?: () => number;
  log?: (fields: ChatPinnedMessageBeacon, message: string) => void;
}

/**
 * Diagnostic receipt for a chat message that stays pinned while its run already works. The page sends it at most
 * once per message per load; the server writes one info log line with exactly the fields above and stores nothing.
 */
export function chatPinnedMessageBeaconRoutes(options: ChatPinnedMessageBeaconRouteOptions = {}) {
  const router = Router();
  const windowMs = options.windowMs ?? DEFAULT_RATE_LIMIT_WINDOW_MS;
  const maxPerWindow = options.maxPerWindow ?? DEFAULT_MAX_BEACONS_PER_WINDOW;
  const now = options.now ?? Date.now;
  const log = options.log ?? ((fields, message) => logger.info(fields, message));
  const actorBuckets = new Map<string, { windowStart: number; count: number }>();

  function allowActor(actorKey: string): boolean {
    const current = now();
    const bucket = actorBuckets.get(actorKey);
    if (!bucket || current - bucket.windowStart >= windowMs) {
      if (actorBuckets.size >= MAX_TRACKED_ACTORS) {
        for (const [key, entry] of actorBuckets) if (current - entry.windowStart >= windowMs) actorBuckets.delete(key);
        if (actorBuckets.size >= MAX_TRACKED_ACTORS) {
          const oldestKey = actorBuckets.keys().next().value;
          if (oldestKey !== undefined) actorBuckets.delete(oldestKey);
        }
      }
      actorBuckets.set(actorKey, { windowStart: current, count: 1 });
      return true;
    }
    if (bucket.count >= maxPerWindow) return false;
    bucket.count += 1;
    return true;
  }

  router.post(
    "/companies/:companyId/issues/:issueId/pinned-message-beacon",
    (req, res) => {
      const parsed = chatPinnedMessageBeaconSchema.safeParse(req.body);
      if (!parsed.success) {
        // The request log records the body of a failed request; a rejected beacon's body is never kept.
        req.body = {};
        res.status(400).json({ error: "Invalid pinned-message beacon" });
        return;
      }
      req.body = parsed.data;
      assertBoard(req);
      assertCompanyAccess(req, req.params.companyId as string);
      if (!z.uuid().safeParse(req.params.issueId).success) {
        res.status(400).json({ error: "Invalid issue id" });
        return;
      }
      if (!allowActor(getActorInfo(req).actorId)) {
        res.status(429).json({ error: "Too many pinned-message beacons" });
        return;
      }
      const body = req.body as ChatPinnedMessageBeacon;
      // Exactly the validated fields, in a fixed order: nothing from the request beyond them.
      log({
        commentId: body.commentId,
        runId: body.runId,
        linkedByWindow: body.linkedByWindow,
        linkedBySnapshot: body.linkedBySnapshot,
        openingReadSeen: body.openingReadSeen,
        outputSeen: body.outputSeen,
        windowRowStatus: body.windowRowStatus,
        windowRowStartedAt: body.windowRowStartedAt,
        socketConnected: body.socketConnected,
        visibilityState: body.visibilityState,
        secondsPinned: body.secondsPinned,
      }, "chat pinned message beacon");
      res.status(204).end();
    },
  );

  return router;
}

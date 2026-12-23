import type { RequestHandler } from "express";
import { and, eq } from "drizzle-orm";
import { z } from "zod";
import { issueComments, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { activityService } from "../services/activity.js";
import { accessService, issueService } from "../services/index.js";
import { assertBoard, assertCompanyAccess, getAccessibleResource, getActorInfo } from "./authz.js";

import { chatPinnedMessageBeaconSchema, type ChatPinnedMessageBeacon } from "./chat-pinned-message-beacon-schema.js";

export type { ChatPinnedMessageBeacon };

const DEFAULT_RATE_LIMIT_WINDOW_MS = 60_000;
const DEFAULT_MAX_BEACONS_PER_WINDOW = 20;
const MAX_TRACKED_ACTORS = 2_000;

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
export function chatPinnedMessageBeaconHandler(db: Db, options: ChatPinnedMessageBeaconRouteOptions = {}): RequestHandler {
  const access = accessService(db);
  const issues = issueService(db);
  const activity = activityService(db);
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

  return async (req, res) => {
    const parsed = chatPinnedMessageBeaconSchema.safeParse(req.body);
    // The request log records the body on failure. Never retain a rejected body's contents.
    req.body = parsed.success ? parsed.data : {};
    const companyId = req.params.companyId as string;
    const issueId = req.params.issueId as string;
    if (!parsed.success || !z.uuid().safeParse(companyId).success || !z.uuid().safeParse(issueId).success) {
      res.status(400).json({ error: "Invalid pinned-message beacon" });
      return;
    }
    assertBoard(req);
    assertCompanyAccess(req, companyId);
    const viewerUserId = getActorInfo(req).actorId;
    if (!allowActor(viewerUserId)) {
      res.status(429).json({ error: "Too many pinned-message beacons" });
      return;
    }
    const body = parsed.data;
    // Bind every id to the same readable issue. Use one response for all mismatches.
    const notFound = { error: "Not found" };
    const issue = await getAccessibleResource(req, res, issues.getById(issueId).then(found =>
      found?.companyId === companyId ? found : null), "Not found", notFound);
    if (!issue) return;
    const readable = await access.decide({
      actor: req.actor,
      action: "issue:read",
      resource: {
        type: "issue",
        companyId: issue.companyId,
        issueId: issue.id,
        projectId: issue.projectId,
        parentIssueId: issue.parentId,
        assigneeAgentId: issue.assigneeAgentId,
        assigneeUserId: issue.assigneeUserId,
        status: issue.status,
      },
    });
    const [comment] = readable.allowed ? await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.id, body.commentId), eq(issueComments.issueId, issue.id), eq(issueComments.companyId, issue.companyId))) : [];
    const runs = comment ? await activity.runsForIssue(issue.companyId, issue.id, viewerUserId, undefined, [body.runId],
      { skipLivenessBackfill: true }) : [];
    if (!runs.some(run => run.runId === body.runId)) {
      res.status(404).json(notFound);
      return;
    }
    // The strict schema admits only the diagnostic fields, never the message text.
    log(body, "chat pinned message beacon");
    res.status(204).end();
  };
}

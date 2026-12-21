import { and, eq, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { extractUserMentionIds, type LiveEvent } from "@paperclipai/shared";
import { touchedByUserCondition } from "../services/issue-participation.js";

const TASK_ACTIONS = new Set(["issue.created", "issue.updated", "issue.comment_added"]);
const RUN_STATUSES = new Set(["failed", "timed_out", "cancelled"]);
// Fork: one shared access check, decoration and serialization per live event and access class.
export type TaskToastEligibilityCache = {
  runIssueId?: Promise<string | null>;
  issue?: Promise<{ found: boolean; description: string | null }>;
};
function cachedRead<T>(cache: TaskToastEligibilityCache | undefined, key: "runIssueId" | "issue", read: () => Promise<T>): Promise<T> {
  if (!cache) return read();
  const values = cache as Record<string, unknown>;
  const existing = values[key] as Promise<T> | undefined;
  if (existing) return existing;
  const pending = read();
  values[key] = pending;
  pending.catch(() => { if (values[key] === pending) delete values[key]; });
  return pending;
}

/** Relevance only: the caller must authorize the event before invoking this. */
// Fork: one shared access check, decoration and serialization per live event and access class.
export async function taskToastEligible(db: Db, event: LiveEvent, userId: string | null,
  cache?: TaskToastEligibilityCache): Promise<boolean> {
  if (!userId) return false;
  const { payload, companyId } = event;
  let issueId: string | null = null;
  if (event.type === "activity.logged" && payload.entityType === "issue" && TASK_ACTIONS.has(String(payload.action))) {
    issueId = typeof payload.entityId === "string" ? payload.entityId : null;
  } else if (event.type === "heartbeat.run.status" && RUN_STATUSES.has(String(payload.status))) {
    if (typeof payload.runId !== "string") return false;
    // Fork: one shared access check, decoration and serialization per live event and access class.
    const runId = payload.runId;
    issueId = await cachedRead(cache, "runIssueId", async () => {
      const [run] = await db.select({ issueId: heartbeatRuns.issueId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).limit(1);
      return run?.issueId ?? null;
    });
  }
  if (!issueId) return false;

  // Fork: one shared access check, decoration and serialization per live event and access class.
  const issue = await cachedRead(cache, "issue", async () => {
    const [row] = await db.select({ description: issues.description }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).limit(1);
    return row ? { found: true, description: row.description ?? null } : { found: false, description: null };
  });
  if (!issue.found) return false;
  if (extractUserMentionIds(issue.description ?? "").includes(userId)) return true;
  // Keep the correlated predicate in WHERE, as in Mine. Drizzle strips table
  // qualifiers from SQL selections, which would bind inner IDs incorrectly.
  const [participation] = await db.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, issueId), touchedByUserCondition(companyId, userId),
  )).limit(1);
  if (participation) return true;

  // Match a complete link for this exact viewer in PostgreSQL. The existing
  // body_search GIN trigram index supports this regex; LIMIT 1 bounds the
  // history returned to each connection instead of parsing every comment.
  const exactId = userId.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const href = `user://(?:[^/\\s?#)]+@)?${exactId}|user:///+${exactId}`;
  const mentionLink = `\\[[^\\]]*\\]\\((?:${href})(?:[?#][^\\s)]*)?\\)`;
  const [comment] = await db.select({ body: issueComments.body }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    isNull(issueComments.deletedAt), sql`${issueComments.body} ~ ${mentionLink}`,
  )).limit(1);
  return !!comment && extractUserMentionIds(comment.body).includes(userId);
}

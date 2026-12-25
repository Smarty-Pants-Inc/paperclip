import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { activityLog, issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { queuedInteractionId } from "./queued-interaction-response.js";

/** Where a person's plain message starts a turn and an answer didn't. A closed task only takes a message. */
const RESTING = ["todo", "blocked", "backlog"], CLOSED = ["done", "cancelled"];

/** The status a run with a person's words may start from. The version holds until the checkout. */
export type StartsLikeMessage = { status: string; statusVersion: number };

/**
 * A run that carries a person's words may start wherever their plain message may, whatever put the task there: a turn that fell, a Stop, the server.
 * The later word counts: what the person said before they set the task to Blocked or Backlog, closed it, or pressed Stop, does not start it. The activity
 * log says who set the status and when. Without such a row nobody knows: an answer alone waits for in_progress as before.
 */
export async function startsLikeMessage(db: Pick<Db, "select">, input: { companyId: string; issueId: string; context: Record<string, unknown> }): Promise<StartsLikeMessage | null> {
  const interactionId = queuedInteractionId(input.context), carried = input.context.carriedQuestionCommentIds;
  const commentIds = [...queuedCommentIdsFromRunContext(input.context), ...(Array.isArray(carried) ? carried.filter((id): id is string => typeof id === "string") : [])];
  const [task] = await db.select({ status: issues.status, statusVersion: issues.statusVersion }).from(issues)
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  if (!task || ![...RESTING, ...CLOSED].includes(task.status)) return null;
  const [answer] = interactionId ? await db.select({ at: issueThreadInteractions.resolvedAt }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.id, interactionId), eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
    eq(issueThreadInteractions.status, String(input.context.interactionStatus)), isNotNull(issueThreadInteractions.resolvedByUserId))) : [];
  const [message] = commentIds.length ? await db.select({ at: issueComments.createdAt }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), inArray(sql`${issueComments.id}::text`, commentIds), isNotNull(issueComments.authorUserId)))
    .orderBy(desc(issueComments.createdAt)).limit(1) : [];
  if (!message && (!answer?.at || CLOSED.includes(task.status))) return null;
  const said = Math.max(answer?.at?.getTime() ?? 0, message?.at.getTime() ?? 0);
  // An edit names its status, the decision at a turn's end names where it goes to.
  const to = sql<string>`coalesce(${activityLog.details}->>'status', ${activityLog.details}->>'toStatus')`;
  const [set] = await db.select({ status: to, by: activityLog.actorType, at: activityLog.createdAt, reason: sql<string | null>`${activityLog.details}->>'reason'` })
    .from(activityLog).where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId),
      eq(activityLog.action, "issue.updated"), sql`${to} is not null`)).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  const known = set?.status === task.status;
  if (!known && !message) return null;
  if (known && set.by === "user" && (set.status !== "todo" || set.reason === "stopped_while_waiting") && set.at.getTime() > said) return null;
  return { status: task.status, statusVersion: Number(task.statusVersion) };
}

import { and, desc, eq, inArray, isNotNull, or, sql } from "drizzle-orm";
import { activityLog, issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { isUuidLike } from "@paperclipai/shared";

/** Where a person's plain message starts a turn and an answer didn't. A closed task only takes a message. */
const RESTING = ["todo", "blocked", "backlog"], CLOSED = ["done", "cancelled"];

/** The card that this run answers, as queuedInteractionId reads it. That file opens the whole dispatch module, which asks this one. */
function answeredCardId(context: Record<string, unknown>): string | null {
  return context.mutation === "interaction" && context.externalChatContinuation !== true && ["accepted", "answered", "rejected"].includes(String(context.interactionStatus))
    && typeof context.interactionId === "string" && isUuidLike(context.interactionId) ? context.interactionId : null;
}

/** The status a run with a person's words may start from. The version holds until the checkout. */
export type StartsLikeMessage = { status: string; statusVersion: number };

/** Whoever edits a state through the page or the API writes its row in the activity log right after it. */
const ROW_DUE_MS = 5_000, LOOK_AGAIN_MS = 250;

/**
 * A run that carries a person's words may start wherever their plain message may, whatever put the task there: a turn that fell, a Stop, the server.
 * The later word counts: what the person said before they set the task to Blocked or Backlog, closed it, or pressed Stop, does not start it. The activity
 * log says who set the state and when. In the moment between an edit and its row nobody knows; then it looks again until the row is there.
 */
export async function startsLikeMessage(db: Pick<Db, "select">, input: { companyId: string; issueId: string; context: Record<string, unknown> }): Promise<StartsLikeMessage | null> {
  for (;;) {
    const seen = await lookOnce(db, input);
    if (seen !== "row due") return seen;
    await new Promise(resolve => setTimeout(resolve, LOOK_AGAIN_MS));
  }
}

async function lookOnce(db: Pick<Db, "select">, input: { companyId: string; issueId: string; context: Record<string, unknown> }): Promise<StartsLikeMessage | null | "row due"> {
  const interactionId = answeredCardId(input.context), carried = input.context.carriedQuestionCommentIds;
  const commentIds = [...queuedCommentIdsFromRunContext(input.context), ...(Array.isArray(carried) ? carried.filter((id): id is string => typeof id === "string") : [])];
  const [task] = await db.select({ status: issues.status, statusVersion: issues.statusVersion, blockedAt: issues.blockedTransitionAt, updatedAt: issues.updatedAt }).from(issues)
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
  // An edit names its state, the decision at a turn's end names where it goes to. A rescue of the task's files moves the task without naming a state.
  const rescue = sql`${activityLog.action} like 'issue.%workspace%'`;
  const to = sql<string>`coalesce(case when ${rescue} then ${task.status}::text end, ${activityLog.details}->>'status', ${activityLog.details}->>'toStatus')`;
  const [set] = await db.select({ status: to, by: activityLog.actorType, at: activityLog.createdAt, reason: sql<string | null>`${activityLog.details}->>'reason'` })
    .from(activityLog).where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId),
      or(inArray(activityLog.action, ["issue.created", "issue.updated"]), rescue), sql`${to} is not null`)).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  if (set?.status !== task.status) {
    // Nobody parks a task on todo without a row: a message that opens it again writes none, and a Stop writes its own with it.
    if (task.status === "todo") { if (!set && !message) return null; }
    else {
      if (!message) return null;
      if (Date.now() - (task.status === "blocked" && task.blockedAt || task.updatedAt).getTime() < ROW_DUE_MS) return "row due";
      // The server has set it, long ago. A closed task stays closed.
      if (CLOSED.includes(task.status)) return null;
    }
  } else if (set.by === "user" && (set.status !== "todo" || set.reason === "stopped_while_waiting") && set.at.getTime() > said) return null;
  return { status: task.status, statusVersion: Number(task.statusVersion) };
}

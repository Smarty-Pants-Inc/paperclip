import { and, desc, eq, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { activityLog, issueComments, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { standingPersonBlock } from "./native-runtime/person-block.fork.js";

type Reader = Pick<Db, "select">;
type AnswerRun = { companyId: string; issueId: string; context: Record<string, unknown> };
export type StartsLikeMessage = { status: string; statusVersion: number };

type State = Pick<typeof issues.$inferSelect, "companyId" | "id" | "status" | "blockedTransitionAt">;
export type OnMissingEntry = "release" | "decide";

/** Only a read can raise this, before the gate writes anything. Let its transaction unwind first. */
class MissingEntry extends Error {
  constructor(readonly task: State) { super("The task edit has no matching activity yet"); }
}

/** Run the gate again from scratch, never with the old task or run. A chat becomes active before checkout,
 * so its first gate cannot leave the wait to checkout. The final dispatch fences only read what stands then. */
export async function withAnswerEntry<T>(db: Reader, read: (onMissing: OnMissingEntry) => Promise<T>): Promise<T> {
  // An enclosing transaction cannot be released here.
  if ("rollback" in db) return read("decide");
  try {
    return await read("release");
  } catch (error) {
    if (!(error instanceof MissingEntry)) throw error;
    // No connection held between reads. Bound both elapsed time and the number of looks, regardless of clock changes.
    const end = performance.now() + 2_500;
    for (let delay = 10; delay <= 1280; delay *= 2) {
      const left = end - performance.now();
      if (left <= 0) break;
      await new Promise(resolve => setTimeout(resolve, Math.min(delay, left)));
      if (performance.now() >= end) break;
      const [row] = await latestChange(db, error.task);
      if (row?.status === error.task.status) break;
    }
    return read("decide");
  }
}

/** The gate uses the status. Checkout also needs the version, and asks again if it changed. */
export async function startsLikeMessage(db: Reader, input: AnswerRun, onMissing?: OnMissingEntry): Promise<StartsLikeMessage | null> {
  if (!onMissing) return withAnswerEntry(db, mode => startsLikeMessage(db, input, mode));
  const [task] = await db.select({
    id: issues.id, companyId: issues.companyId, status: issues.status, statusVersion: issues.statusVersion,
    blockedTransitionAt: issues.blockedTransitionAt, completedAt: issues.completedAt, cancelledAt: issues.cancelledAt,
  }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  if (!task) return null;
  const closed = task.status === "done" || task.status === "cancelled";
  if (!closed && !["todo", "blocked", "backlog"].includes(task.status)) return null;

  const words = await lastWords(db, input);
  if (!words || (closed && !words.hasMessage)) return null;

  const setter = await whoSetThisState(db, task);
  if (setter.kind === "person" && setter.at > words.at) return null;
  // Nothing will come that says more, so an answer alone waits at once.
  if (setter.kind === "unrecorded" && !words.hasMessage) return null;
  if (setter.kind === "unknown") {
    if (onMissing === "release") throw new MissingEntry(task);
    // Without a record a message can still run, but an answer alone waits for the next turn.
    if (!words.hasMessage) return null;
    const closedAt = task.status === "done" ? task.completedAt : task.cancelledAt;
    if (closed && (!closedAt || closedAt > words.at)) return null;
  }
  // On a closed task the caller runs beside it, without checkout.
  return { status: task.status, statusVersion: Number(task.statusVersion) };
}

/** When did the person last speak in the input this run brings? A withdrawn card can return just messages. */
async function lastWords(db: Reader, { companyId, issueId, context }: AnswerRun) {
  if (context.externalChatContinuation === true) return null;
  const { interactionId, interactionStatus } = context;
  // As in answersNotBrought: a tool result is not a person's yes or no to the agent.
  const [answer] = context.mutation === "interaction" && typeof interactionId === "string" && isUuidLike(interactionId)
    && typeof interactionStatus === "string" && ["answered", "accepted", "rejected"].includes(interactionStatus)
    ? await db.select({ at: issueThreadInteractions.resolvedAt }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId),
      eq(issueThreadInteractions.id, interactionId), eq(issueThreadInteractions.status, interactionStatus),
      inArray(issueThreadInteractions.kind, ["ask_user_questions", "request_confirmation", "request_checkbox_confirmation"]),
      isNotNull(issueThreadInteractions.resolvedByUserId), isNull(issueThreadInteractions.resolvedByAgentId),
      sql`${issueThreadInteractions.payload}->'toolAction' is null`,
    )) : [];
  const ids = [
    ...queuedCommentIdsFromRunContext(context),
    ...queuedCommentIdsFromRunContext({ wakeCommentIds: context.carriedQuestionCommentIds }),
  ].filter(isUuidLike);
  const [message] = ids.length ? await db.select({ at: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids),
    isNotNull(issueComments.authorUserId), isNull(issueComments.authorAgentId),
  )).orderBy(desc(issueComments.createdAt)).limit(1) : [];
  const at = message && (!answer?.at || message.at > answer.at) ? message.at : answer?.at;
  return at ? { at, hasMessage: Boolean(message) } : null;
}

type Setter = { kind: "person"; at: Date } | { kind: "other" } | { kind: "unknown" } | { kind: "unrecorded" };

async function whoSetThisState(db: Reader, task: State): Promise<Setter> {
  // Saved under the task lock, including when the person repeats a block. The ordinary edit can be logged later.
  const blockedAt = await standingPersonBlock(db, task);
  if (blockedAt) return { kind: "person", at: blockedAt };

  const [row] = await latestChange(db, task);
  if (row?.status !== task.status) {
    if (task.status !== "todo") return { kind: "unknown" };
    // Stop records To do in the same transaction. Reopening and workspace rescue can leave no status row at all, but such a
    // task has a past in the log. Of a task without any entry nobody can say how it came to To do.
    return { kind: row || await hasActivity(db, task) ? "other" : "unrecorded" };
  }
  if (row.by === "user" && (task.status !== "todo" || row.reason === "stopped_while_waiting")) {
    return { kind: "person", at: row.at };
  }
  return { kind: "other" };
}

async function hasActivity(db: Reader, task: State) {
  const [entry] = await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id))).limit(1);
  return entry !== undefined;
}

/** Read the last state change, not the last mention of the task or of its files. */
function latestChange(db: Reader, task: State) {
  const status = sql<string>`coalesce(${activityLog.details}->>'status', ${activityLog.details}->>'toStatus')`;
  return db.select({
    status, by: activityLog.actorType, at: activityLog.createdAt, reason: sql<string | null>`${activityLog.details}->>'reason'`,
  }).from(activityLog).where(and(
    eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
    inArray(activityLog.action, ["issue.created", "issue.updated"]), sql`${status} is not null`,
  )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
}

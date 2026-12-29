import { and, desc, eq, gt, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, issues, type Db, type heartbeatRuns } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import type { HeartbeatRunSqlAlias } from "../pre-dispatch-execution-evidence.js";

/** Saved with a person's block, in the same transaction (issues.ts `update`), and tied to that block by its time. */
export const PERSON_BLOCKED_ACTION = "issue.blocked_by_person";

/**
 * What the mark says. A new block has its own time, `blockedAt`. A person can also say Blocked again, or enter what the task waits for,
 * on a task that is blocked already: the block keeps its time, so such a mark names it as `standingBlockAt`, which the check at a run's
 * end does not read.
 */
export function personBlockMark(input: { newBlockAt: Date | null; standingBlockAt: Date | null; awaitsTasks: boolean }) {
  return { ...(input.newBlockAt ? { blockedAt: input.newBlockAt.toISOString() }
    : { standingBlockAt: input.standingBlockAt?.toISOString() ?? null, saidAt: new Date().toISOString() }),
  ...(input.awaitsTasks ? { awaitsTasks: true } : {}) };
}

/** The decision's reason when a run ends on a task that a person blocked while the run worked. */
export const PERSON_BLOCK_PRESERVED_REASON = "person_block_preserved";

/**
 * The task's current block is a person's, set since this run started. Every new block has a new time, so a block that
 * the server set later does not match the person's row and still yields to the run.
 */
export async function personBlockedTaskDuringRun(
  db: Pick<Db, "select">,
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "blockedTransitionAt">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "startedAt" | "createdAt">,
): Promise<boolean> {
  if (issue.status !== "blocked" || !issue.blockedTransitionAt || issue.blockedTransitionAt < (run.startedAt ?? run.createdAt)) return false;
  const [mark] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, issue.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id), eq(activityLog.action, PERSON_BLOCKED_ACTION),
    sql`${activityLog.details}->>'blockedAt' = ${issue.blockedTransitionAt.toISOString()}`)).limit(1);
  return Boolean(mark);
}

type BlockedIssue = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "blockedTransitionAt">;

/** The person's last word on the block that stands now, or null: nobody said one, or a later block took its place. */
export async function lastWordOnBlock(db: Pick<Db, "select">, issue: BlockedIssue): Promise<{ saidAt: Date; awaitsTasks: boolean } | null> {
  if (issue.status !== "blocked") return null;
  // Said under the task's lock. The row's own time is the start of the save, which can be older than a run that the save waited for.
  const saidAt = sql<string>`coalesce(${activityLog.details}->>'saidAt', ${activityLog.details}->>'blockedAt')`;
  const [mark] = await db.select({ saidAt, details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, issue.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id), eq(activityLog.action, PERSON_BLOCKED_ACTION)))
    .orderBy(desc(saidAt)).limit(1);
  if (!mark) return null;
  const block = mark.details?.blockedAt ?? mark.details?.standingBlockAt ?? null;
  return block === (issue.blockedTransitionAt?.toISOString() ?? null)
    ? { saidAt: new Date(mark.saidAt), awaitsTasks: mark.details?.awaitsTasks === true } : null;
}

/** When a person said the Blocked that stands now, or null: nobody did, a later block took its place, or the person named the tasks to
 * wait for, and then their end decides. */
export async function standingPersonBlock(db: Pick<Db, "select">, issue: BlockedIssue): Promise<Date | null> {
  const word = await lastWordOnBlock(db, issue);
  return word && !word.awaitsTasks ? word.saidAt : null;
}

/**
 * When the task was set aside, Blocked or in the backlog, and whether a person did it. Null when it wasn't, and for a task that was in
 * the backlog from the start. The history says who moved a task there; the route writes that entry together with the move.
 */
export async function setAside(db: Pick<Db, "select">, issue: BlockedIssue): Promise<{ at: Date; byPerson: boolean; awaitsTasks?: boolean } | null> {
  if (issue.status !== "backlog") {
    const word = await lastWordOnBlock(db, issue), at = word?.saidAt ?? (issue.status === "blocked" ? issue.blockedTransitionAt : null);
    return at && { at, byPerson: word !== null, awaitsTasks: word?.awaitsTasks };
  }
  const status = sql<string>`${activityLog.details}->>'status'`;
  const [step] = await db.select({ status, at: activityLog.createdAt, actorType: activityLog.actorType }).from(activityLog).where(and(
    eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id),
    eq(activityLog.action, "issue.updated"), sql`${status} is not null`)).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  return step?.status === "backlog" ? { at: step.at, byPerson: step.actorType === "user" } : null;
}

/** A person moved the task to the backlog since this run was made. A run that ends without a result leaves it there, as a finished one does. */
export async function parkedDuringRun(db: Pick<Db, "select">, issue: BlockedIssue, run: Pick<typeof heartbeatRuns.$inferSelect, "createdAt">) {
  const aside = issue.status === "backlog" ? await setAside(db, issue) : null;
  return Boolean(aside?.byPerson && aside.at > run.createdAt);
}

/** What the page says about a message that such a block holds. */
export const PERSON_BLOCK_WAIT = { reason: "task_blocked", message: "Your message waits: the task is set to Blocked." };
/** The same for a message on a task that the person who pressed Stop then moved to the backlog. */
export const PERSON_BACKLOG_WAIT = { reason: PERSON_BLOCK_WAIT.reason, message: "Your message waits: the task is in the backlog." };

/**
 * A run that was held back for a person's Blocked or backlog never started, and gave everything back that it had been made for. So it is no
 * attempt at the task: a recovery pass that asks for the task's last run looks past it, and the run before it counts again, with a person's
 * Stop of that one. The status comes first, so the large results of other runs aren't read. Never null: a run without a result counts, as ever.
 */
export const notHeldBackSql = (alias: HeartbeatRunSqlAlias = "heartbeat_runs") =>
  sql.raw(`(${alias}.status <> 'cancelled' or (${alias}.result_json @> '{"heldByPerson": true}'::jsonb) is not true)`);

/** An automatic start may not take a task out of the backlog, or override a person's later Blocked.
 * A server block or a message written after the person's decision still goes through ordinary admission. */
export async function messageWaitForPersonDecision(db: Pick<Db, "select">, task: { companyId: string; issueId: string }, at: Date) {
  const [issue] = await db.select({ id: issues.id, companyId: issues.companyId, status: issues.status, blockedTransitionAt: issues.blockedTransitionAt,
    updatedAt: issues.updatedAt }).from(issues).where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.issueId)));
  if (issue?.status === "backlog") {
    const aside = await setAside(db, issue);
    return aside && aside.at < at ? null : PERSON_BACKLOG_WAIT;
  }
  const saidAt = issue ? await standingPersonBlock(db, issue) : null;
  return saidAt !== null && saidAt > at ? PERSON_BLOCK_WAIT : null;
}

export async function personBlockedSince(db: Pick<Db, "select">, task: { companyId: string; issueId: string }, at: Date): Promise<boolean> {
  return await messageWaitForPersonDecision(db, task, at) === PERSON_BLOCK_WAIT;
}

/**
 * A person blocked the task after this waiting run was asked for: nothing that was asked for before starts it. The caller holds the task's
 * lock. Not when the run carries a comment: it would reach nobody, because the next run isn't handed what an ended one carried. And not
 * when a person has pressed Retry afterwards, or decided on what the agent asked for. All of these can join a run that waits already.
 */
export async function personBlockedWaitingRun(db: Pick<Db, "select">, issue: BlockedIssue & Pick<typeof issues.$inferSelect, "assigneeAgentId">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "agentId" | "status" | "createdAt" | "wakeupRequestId" | "contextSnapshot">): Promise<boolean> {
  if (run.status !== "queued" || issue.assigneeAgentId !== run.agentId) return false;
  const saidAt = await standingPersonBlock(db, issue);
  if (!saidAt) return false;
  if (run.createdAt >= saidAt) {
    // A run made out of a wake that waited behind another run is younger than the request for it.
    const [request] = run.wakeupRequestId ? await db.select({ at: agentWakeupRequests.requestedAt }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.id, run.wakeupRequestId))) : [];
    if (!request || request.at >= saidAt) return false;
  }
  if (run.contextSnapshot?.wakeCommentId || queuedCommentIdsFromRunContext(run.contextSnapshot).length) return false;
  // "Retry now" on a planned run is noted in the run itself; any other Retry is a request that joined it.
  const context = run.contextSnapshot;
  if (context?.retryNowRequestedByActorType === "user" && String(context.retryNowRequestedAt) > saidAt.toISOString()) return false;
  const [asked] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.requestedByActorType, "user"),
    gt(agentWakeupRequests.requestedAt, saidAt),
    sql`(coalesce(${agentWakeupRequests.payload}->>'approvalId', ${agentWakeupRequests.payload}->>'interactionId') is not null
      or (${agentWakeupRequests.payload} ? 'taskRetry' and ${agentWakeupRequests.payload}#>>'{taskRetry,initiatedBy}' is null))`)).limit(1);
  return !asked;
}

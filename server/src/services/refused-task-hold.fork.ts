// Fork: a task whose last turn the AI provider refused waits for a person. Every road that could start it by itself
// asks here, under the task's lock, and keeps what it wanted to say until a person continues the task.
import { and, desc, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, statusDecisions, type Db, type issues } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON } from "@paperclipai/shared";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { ISSUE_BLOCKERS_RESOLVED_WAKE_REASON, ISSUE_CHILDREN_COMPLETED_WAKE_REASON } from "./issue-dependency-wakeups.js";
import { PROVIDER_POLICY_REFUSAL } from "./native-runtime/native-provider-failure.js";

/** Fork: whether only a person continues a refused task. Off unless PAPERCLIP_HOLD_REFUSED_TASKS is "true", until an agent may hand such
 * a task to another provider. Off, a refusal is treated as before this hold: one at the first request stops the task, and an agent's note
 * doesn't restart it; one after some work goes on by itself once; and any agent may hand the task on. */
export const holdsRefusedTasks = () => process.env.PAPERCLIP_HOLD_REFUSED_TASKS === "true";

type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "assigneeAgentId" | "conversationAgentId">;

/** The agent whose turn the provider refused, while that is the last turn this agent finished on the task. */
async function lastTurnRefusedFor(db: Pick<Db, "select">, companyId: string, issueId: string): Promise<string | null> {
  const [last] = await db.select({ agentId: heartbeatRuns.agentId, reasonCode: statusDecisions.reasonCode,
    applicationState: statusDecisions.applicationState,
    // A later turn that a person started can end without a decision of its own. It has its own recovery.
    followed: sql<boolean>`exists (select 1 from heartbeat_runs later where later.company_id = ${companyId}
      and (later.native_issue_id = ${issueId} or later.issue_id = ${issueId}) and later.agent_id = ${heartbeatRuns.agentId}
      and later.created_at > ${heartbeatRuns.createdAt} and later.started_at is not null and later.finished_at is not null)` })
    .from(statusDecisions).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, statusDecisions.runId),
      eq(heartbeatRuns.companyId, statusDecisions.companyId)))
    .where(and(eq(statusDecisions.companyId, companyId), eq(statusDecisions.issueId, issueId)))
    .orderBy(desc(statusDecisions.decisionVersion)).limit(1);
  return last?.reasonCode === PROVIDER_POLICY_REFUSAL && last.applicationState === "applied" && !last.followed ? last.agentId : null;
}

export async function refusedTaskAwaitsPerson(db: Pick<Db, "select">, task: Task): Promise<boolean> {
  if (task.status !== "blocked" || task.conversationAgentId || !task.assigneeAgentId) return false;
  return await lastTurnRefusedFor(db, task.companyId, task.id) === task.assigneeAgentId;
}

/** Whether a person asked for this start by an act on this task. Finishing another task, or a message scheduled earlier,
 * carries a person's name too and is none. A decision card's answer carries no name, and only a person can give it. */
export function isPersonsStart(actorType: string | null | undefined, ...reasons: unknown[]): boolean {
  const byItself: unknown[] = [ISSUE_CHILDREN_COMPLETED_WAKE_REASON, ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
    ISSUE_BLOCKER_STALLED_WAKE_REASON, "scheduled_monitor"];
  return reasons.includes("decision_decided") || (actorType === "user" && !reasons.some(reason => byItself.includes(reason)));
}

/** Keeps a start for the person's turn. A sweep that asks again finds its first request. */
export async function saveStartForPerson(tx: Db, start: typeof agentWakeupRequests.$inferInsert): Promise<void> {
  if (start.idempotencyKey) {
    const [saved] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, start.companyId), eq(agentWakeupRequests.agentId, start.agentId),
      eq(agentWakeupRequests.idempotencyKey, start.idempotencyKey), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    )).limit(1);
    if (saved) return;
  }
  await notifyDeferredExecutionWork(tx, { companyId: start.companyId });
  await tx.insert(agentWakeupRequests).values({ ...start, status: "deferred_issue_execution" });
}

/** Whether a person's own message was merged into this saved start. */
export async function holdsPersonsMessage(tx: Pick<Db, "select">, companyId: string, wakeId: string): Promise<boolean> {
  // Any match suffices. Walk the company/agent/status index in agent order rather
  // than narrowing by agent or payload issueId, which old receipts need not share.
  const [merged] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "coalesced"),
    eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${agentWakeupRequests.payload}->>'coalescedIntoWakeupRequestId' = ${wakeId}`,
  )).orderBy(agentWakeupRequests.agentId).limit(1);
  return Boolean(merged);
}

/** What finished subtasks and other agents' answers had to say while the task waited goes into the turn a person started.
 * A turn of their own behind it would be dropped when that turn finishes the task. */
export async function carrySavedStarts(tx: Db, run: { id: string; companyId: string; agentId: string }, issueId: string): Promise<void> {
  if (!holdsRefusedTasks() || await lastTurnRefusedFor(tx, run.companyId, issueId) !== run.agentId) return;
  const childResults = sql`${agentWakeupRequests.payload}->${DEFERRED_WAKE_CONTEXT_KEY}::text->'childIssueSummaries'`;
  const saved = (await tx.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      or(sql`jsonb_typeof(${childResults}) = 'array'`, and(sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
        sql`${agentWakeupRequests.payload}->>'interactionId' is not null`, ne(agentWakeupRequests.requestedByActorType, "user"))),
      or(and(eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId)),
        // The turn has already taken this one for its comment.
        and(eq(agentWakeupRequests.status, "coalesced"), eq(agentWakeupRequests.runId, run.id))),
    )).orderBy(desc(agentWakeupRequests.requestedAt), desc(agentWakeupRequests.id)).for("update"))
    // One that also holds a message keeps its own turn.
    .filter(wake => wake.status === "coalesced" || !queuedCommentIdsFromWakePayload(wake.payload).length);
  if (!saved.length) return;
  // Each report lists every subtask, so the latest one says it all.
  const { childIssueIds, childIssueSummaries, childIssueSummaryTruncated } = saved
    .map(wake => wake.payload?.[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown> | undefined)
    .find(context => Array.isArray(context?.childIssueSummaries)) ?? ({} as Record<string, unknown>);
  const savedInteractionIds = saved.flatMap(wake => typeof wake.payload?.interactionId === "string" ? [wake.payload.interactionId] : []);
  const carried = { childIssueIds, childIssueSummaries, childIssueSummaryTruncated,
    ...(savedInteractionIds.length ? { savedInteractionIds } : {}) };
  await tx.update(heartbeatRuns).set({
    contextSnapshot: sql`${JSON.stringify(carried)}::jsonb || coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb)`,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  const taken = saved.filter(wake => wake.status === "deferred_issue_execution").map(wake => wake.id), now = new Date();
  if (taken.length) await tx.update(agentWakeupRequests).set({ status: "coalesced", runId: run.id, finishedAt: now, updatedAt: now })
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), inArray(agentWakeupRequests.id, taken)));
}

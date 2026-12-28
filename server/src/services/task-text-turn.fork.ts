// Fork: an agent at work gets one more turn when the title or text of its task changes.
// The task update saves the owed turn as a deferred wake in its own transaction. The release
// drain promotes it as it promotes a waiting comment, and drops it when the agent has the text.
import { randomUUID } from "node:crypto";
import { and, desc, eq, gte, isNotNull, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

const MUTATION = "task_text_change";
/** The turn's prompt names this reason. The changed brief gives a kept session the whole opening again. */
const WAKE_REASON = "issue_text_changed";

export const taskTextWakeSql = sql`${agentWakeupRequests.payload}->>'mutation' = 'task_text_change'`;

type Task = typeof issues.$inferSelect;
type Text = { title: string; description: string | null };
type Scope = { companyId: string; issueId: string; agentId: string };

const sameText = (a: Text, b: Text) => a.title === b.title && (a.description ?? "") === (b.description ?? "");

const savedTurns = (scope: Omit<Scope, "agentId"> & { agentId?: string }) => and(
  eq(agentWakeupRequests.companyId, scope.companyId),
  scope.agentId ? eq(agentWakeupRequests.agentId, scope.agentId) : undefined,
  eq(agentWakeupRequests.status, "deferred_issue_execution"),
  sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
  taskTextWakeSql,
);

const agentRuns = (scope: Scope) => and(
  eq(heartbeatRuns.companyId, scope.companyId),
  eq(heartbeatRuns.agentId, scope.agentId),
  sql`${boundRunIssueIdSql()} = ${scope.issueId}`,
  isNotNull(heartbeatRuns.startedAt),
);

/**
 * The title and text the agent's latest turn on this task was given; null when no turn records them.
 * A Runner turn is read from its sealed input: a turn resumed after a restart keeps that input
 * while its run context is read again from the task.
 */
async function lastGivenText(tx: Db, scope: Scope): Promise<Text | null> {
  const given = sql`coalesce(${heartbeatRuns.runnerProfileJson}#>'{nativeExecutionInput,task}',
    ${heartbeatRuns.contextSnapshot}->'paperclipIssue')`;
  const [run] = await tx.select({ task: sql<Text | null>`jsonb_build_object('title', ${given}->>'title', 'description', ${given}->>'description')` })
    .from(heartbeatRuns)
    .where(and(agentRuns(scope), sql`${given}->>'title' is not null`))
    .orderBy(desc(heartbeatRuns.startedAt)).limit(1);
  return run?.task ?? null;
}

/** An agent that closed the task never had the change, so the task opens again. A person's close stands. */
async function closedByPerson(tx: Db, companyId: string, issueId: string) {
  const [close] = await tx.select({ actorType: activityLog.actorType }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issueId),
    sql`coalesce(${activityLog.details}->>'toStatus', ${activityLog.details}->>'status') = 'done'`,
  )).orderBy(desc(activityLog.createdAt)).limit(1);
  return close?.actorType === "user";
}

async function drop(tx: Db, scope: Parameters<typeof savedTurns>[0], reason: string) {
  await tx.update(agentWakeupRequests)
    .set({ status: "cancelled", finishedAt: new Date(), updatedAt: new Date(), error: reason })
    .where(savedTurns(scope));
}

/**
 * Runs in the task update's transaction, under the task's row lock. `since` is when the person
 * began to type, or else when the save arrived: a turn at work at any time from then on owes one more.
 */
export async function saveTaskTextTurn(tx: Db, input: {
  before: Task; after: Task; actorAgentId?: string | null; actorUserId?: string | null; since: Date;
}) {
  const { before, after, actorAgentId, actorUserId, since } = input;
  if (after.conversationAgentId) return;
  const task = { companyId: after.companyId, issueId: after.id };
  const closes = before.status !== after.status && (after.status === "done" || after.status === "cancelled");
  if (closes && actorUserId) await drop(tx, task, "A person closed the task");
  if (before.assigneeAgentId && before.assigneeAgentId !== after.assigneeAgentId) {
    await drop(tx, { ...task, agentId: before.assigneeAgentId }, "The task has another assignee");
  }
  const agentId = after.assigneeAgentId;
  if (sameText(before, after) || !agentId || actorAgentId === agentId) return;
  if (after.status === "cancelled" || (closes && actorUserId)) return;
  const scope = { ...task, agentId };
  const given = await lastGivenText(tx, scope);
  if (given && sameText(given, after)) return drop(tx, scope, "The text is back to what the agent's turn started with");

  // A plug-in may name no one; its change counts too.
  const actor = actorUserId
    ? { requestedByActorType: "user", requestedByActorId: actorUserId }
    : { requestedByActorType: actorAgentId ? "agent" : "system", requestedByActorId: actorAgentId ?? null };
  // One owed turn however many saves; a person's change outranks an agent's for Stop and Pause.
  const [saved] = await tx.update(agentWakeupRequests)
    .set({ ...(actorUserId ? actor : {}), updatedAt: new Date() })
    .where(savedTurns(scope)).returning({ id: agentWakeupRequests.id });
  if (saved) return notifyDeferredExecutionWork(tx, { companyId: after.companyId, requestId: saved.id });

  const [turn] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(agentRuns(scope), or(eq(heartbeatRuns.status, "running"), gte(heartbeatRuns.finishedAt, since))))
    .limit(1);
  if (!turn) return;
  if (after.status === "done" && await closedByPerson(tx, after.companyId, after.id)) return;

  const id = randomUUID();
  await tx.insert(agentWakeupRequests).values({
    id,
    companyId: after.companyId,
    agentId,
    source: "automation",
    triggerDetail: "system",
    reason: WAKE_REASON,
    status: "deferred_issue_execution",
    ...actor,
    payload: {
      issueId: after.id,
      mutation: MUTATION,
      [DEFERRED_WAKE_CONTEXT_KEY]: {
        issueId: after.id, taskId: after.id, source: "issue.text_change", wakeReason: WAKE_REASON,
      },
    },
  });
  // The deferred-receipt worker starts it when no run holds the task, also after a restart.
  await notifyDeferredExecutionWork(tx, { companyId: after.companyId, requestId: id });
}

/** A person's Stop holds their own change as it holds their waiting comment: it starts no turn. */
export async function dropStoppedTaskTextTurn(tx: Db, scope: Scope, userId: string) {
  await tx.update(agentWakeupRequests)
    .set({ status: "cancelled", finishedAt: new Date(), updatedAt: new Date(), error: "A person pressed Stop" })
    .where(and(savedTurns(scope), eq(agentWakeupRequests.requestedByActorId, userId)));
}

/** Why the release drain must not start this saved turn, or null when the turn is still owed. */
export async function spentTaskTextTurn(tx: Db, scope: Scope) {
  const [task] = await tx.select({
    title: issues.title, description: issues.description, assigneeAgentId: issues.assigneeAgentId,
  }).from(issues).where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId)));
  if (task?.assigneeAgentId !== scope.agentId) return "The task has another assignee";
  const given = await lastGivenText(tx, scope);
  return given && sameText(given, task) ? "The agent already had this title and text" : null;
}

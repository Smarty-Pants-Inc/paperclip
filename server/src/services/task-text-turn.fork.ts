// Fork: an agent at work gets one more turn when the title or text of its task changes.
// The task update saves the owed turn as a deferred wake in its own transaction. The release
// drain promotes it as it promotes a waiting comment, and drops it when the agent has the text.
import { randomUUID } from "node:crypto";
import { and, desc, eq, gte, isNotNull, notInArray, or, sql } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { evaluateAgentInvokabilityFromDb } from "./agent-invokability.js";
import { notifyDeferredExecutionWork } from "./deferred-execution-notifications.js";
import { isHeartbeatWakeOnDemandEnabled } from "./heartbeat-policy.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

const MUTATION = "task_text_change";
/** The turn's prompt names this reason. The changed brief gives a kept session the whole opening again. */
const WAKE_REASON = "issue_text_changed";

export const taskTextWakeSql = sql`${agentWakeupRequests.payload}->>'mutation' = 'task_text_change'`;

/** Only the server marks a wake as an owed text turn: a new wake from a caller may not. */
export const withoutTaskTextMark = <T extends { payload?: Record<string, unknown> | null }>(wake: T): T =>
  wake.payload?.mutation === MUTATION ? { ...wake, payload: { ...wake.payload, mutation: undefined } } : wake;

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
 * A comment for this agent would be skipped now, not saved: waking on demand is off, or the agent
 * cannot be started. A pause only holds.
 */
async function wakeRefused(tx: Db, companyId: string, agentId: string) {
  const [agent] = await tx.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
  if (!agent || !isHeartbeatWakeOnDemandEnabled(agent)) return true;
  const state = await evaluateAgentInvokabilityFromDb(tx, agent);
  return !state.invokable && state.reason !== "paused";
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
  // The time of the last save and everyone who saved tell a Stop whether the turn is the presser's alone.
  const savedAt = new Date();
  const savedBy = JSON.stringify({ [actor.requestedByActorId ?? "system"]: true });
  const [saved] = await tx.update(agentWakeupRequests)
    .set({
      ...(actorUserId ? actor : {}), updatedAt: savedAt,
      payload: sql`${agentWakeupRequests.payload} || jsonb_build_object('textSavedAt', ${savedAt.toISOString()}::text,
        'textSavedBy', coalesce(${agentWakeupRequests.payload}->'textSavedBy', '{}'::jsonb) || ${savedBy}::jsonb)`,
    })
    .where(savedTurns(scope)).returning({ id: agentWakeupRequests.id });
  if (saved) return notifyDeferredExecutionWork(tx, { companyId: after.companyId, requestId: saved.id });

  const [turn] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(agentRuns(scope), or(eq(heartbeatRuns.status, "running"), gte(heartbeatRuns.finishedAt, since))))
    .limit(1);
  if (!turn) return;
  if (after.status === "done" && await closedByPerson(tx, after.companyId, after.id)) return;
  if (await wakeRefused(tx, after.companyId, agentId)) return;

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
      textSavedAt: savedAt.toISOString(),
      textSavedBy: JSON.parse(savedBy),
      [DEFERRED_WAKE_CONTEXT_KEY]: {
        issueId: after.id, taskId: after.id, source: "issue.text_change", wakeReason: WAKE_REASON,
      },
    },
  });
  // The deferred-receipt worker starts it when no run holds the task, also after a restart.
  await notifyDeferredExecutionWork(tx, { companyId: after.companyId, requestId: id });
}

/**
 * A person's Stop holds their own change as it holds their waiting comment: what they saved up to
 * the press starts no turn. A change saved after the press is new input. Where anyone else changed
 * the text too, the turn stays owed, as their comment would stay.
 */
export async function dropStoppedTaskTextTurn(tx: Db, scope: Scope, userId: string, pressedAt: string) {
  await tx.update(agentWakeupRequests)
    .set({ status: "cancelled", finishedAt: new Date(), updatedAt: new Date(), error: "A person pressed Stop" })
    .where(and(savedTurns(scope), sql`(${agentWakeupRequests.payload}->'textSavedBy') - ${userId}::text = '{}'::jsonb`,
      sql`(${agentWakeupRequests.payload}->>'textSavedAt')::timestamptz <= ${pressedAt}::timestamptz`));
}

/**
 * A Stop releases nothing by itself. A person's text saved after the press is new input, as a message
 * they send then is, and goes through admission like one. The press is read from the stopped run.
 */
export async function savedAfterStop(db: Db, latest: { id: string; companyId: string }, wake: {
  requestedByActorType: string | null; payload: Record<string, unknown> | null;
}) {
  if (wake.payload?.mutation !== MUTATION || wake.requestedByActorType !== "user") return false;
  const [run] = await db.select({ pressedAt: sql<string | null>`case
    when ${heartbeatRuns.resultJson}->'personStop' is not null
      then coalesce(${heartbeatRuns.resultJson}#>>'{personStop,lastPressedAt}', ${heartbeatRuns.resultJson}#>>'{personStop,requestedAt}')
    when ${heartbeatRuns.resultJson}->>'cancelledByActorType' in ('user', 'board') then ${heartbeatRuns.resultJson}#>>'{cancellation,recordedAt}'
  end` }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, latest.companyId), eq(heartbeatRuns.id, latest.id)));
  return Boolean(run?.pressedAt) && Date.parse(String(wake.payload.textSavedAt)) > Date.parse(run!.pressedAt!);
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

/** Cancels the saved turn once a turn had its text; true when it did. */
export async function dropSpentTaskTextTurn(tx: Db, scope: Scope) {
  const reason = await spentTaskTextTurn(tx, scope);
  if (reason) await drop(tx, scope, reason);
  return reason !== null;
}

/**
 * Blockers let a waiting comment run because the saved comment is the proof. The proof of a text turn
 * is the server's own saved wake, while the agent has not had the text. The wake reason alone is not.
 */
export async function verifyTaskTextWake(db: Db, input: Scope & {
  contextSnapshot: Record<string, unknown> | null | undefined; wakeupRequestId: string | null | undefined;
}): Promise<boolean> {
  const context = input.contextSnapshot;
  // The server's retry of a text turn keeps its context, and is owed although the failed try had the text.
  const serverRetry = typeof context?.retryOfRunId === "string" && context.retryOfRunId.length > 0;
  if (context?.wakeReason !== WAKE_REASON || (!serverRetry && !input.wakeupRequestId)) return false;
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId),
    eq(agentWakeupRequests.agentId, input.agentId),
    serverRetry ? undefined : eq(agentWakeupRequests.id, input.wakeupRequestId!),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    notInArray(agentWakeupRequests.status, ["skipped", "cancelled"]),
    taskTextWakeSql,
  )).limit(1);
  return Boolean(wake) && (serverRetry || await spentTaskTextTurn(db, input) === null);
}

// Fork: an agent at work gets one more turn when the title or text of its task changes.
// The task update saves the owed turn as a deferred wake in its own transaction. The release
// drain promotes it as it promotes a waiting comment, and drops it when the agent has the text.
import { randomUUID } from "node:crypto";
import { and, desc, eq, gte, inArray, isNotNull, notInArray, or, sql } from "drizzle-orm";
import { activityLog, agents, agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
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

/** Someone who changed the text since the agent last had it, with the time of their last save. */
type Saver = { type: "user" | "agent" | "system"; id: string | null; at: string };

const saversOf = (payload: Record<string, unknown> | null) => (payload?.textSavedBy ?? []) as Saver[];

/** What a saved turn says of the people and agents it is owed to, the last one to save at the end. A person outranks an agent, for Stop and Pause. */
function owedTo(savers: Saver[]) {
  const first = savers.findLast(saver => saver.type === "user") ?? savers.at(-1)!;
  return { requestedByActorType: first.type, requestedByActorId: first.id, updatedAt: new Date(),
    payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{textSavedBy}', ${JSON.stringify(savers)}::jsonb)` };
}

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
  if (sameText(before, after) || !agentId) return;
  if (after.status === "cancelled" || (closes && actorUserId)) return;
  const scope = { ...task, agentId };
  const given = await lastGivenText(tx, scope);
  if (given && sameText(given, after)) return drop(tx, scope, "The text is back to what the agent's turn started with");
  // A waiting comment may have delivered the change. Check before an edit hides what that turn received.
  const delivered = given && sameText(given, before);
  if (actorAgentId === agentId) {
    if (delivered) await drop(tx, scope, "The agent already had this title and text");
    return;
  }

  // A plug-in may name no one; its change counts too.
  const saver: Saver = { type: actorUserId ? "user" : actorAgentId ? "agent" : "system", id: actorUserId ?? actorAgentId ?? null,
    at: new Date().toISOString() };
  // One owed turn however many saves. It names everyone who saved, so that a Stop takes back the presser's change alone.
  const [saved] = await tx.select().from(agentWakeupRequests).where(savedTurns(scope)).for("update");
  if (saved) {
    const others = delivered ? [] : saversOf(saved.payload).filter(one => one.type !== saver.type || one.id !== saver.id);
    await tx.update(agentWakeupRequests).set(owedTo([...others, saver]))
      .where(and(eq(agentWakeupRequests.companyId, after.companyId), eq(agentWakeupRequests.id, saved.id)));
    return notifyDeferredExecutionWork(tx, { companyId: after.companyId, requestId: saved.id });
  }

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
    requestedByActorType: saver.type,
    requestedByActorId: saver.id,
    payload: {
      issueId: after.id,
      mutation: MUTATION,
      textSavedBy: [saver],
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
 * the text too, the turn stays owed to them, as their comment would stay, until they press as well.
 * `lockedWakeIds`: a Stop that has locked the task's wakes works on those only. True when nobody is left and the turn is off.
 */
export async function dropStoppedTaskTextTurn(tx: Db, scope: Scope, userId: string, pressedAt: string, lockedWakeIds?: string[]) {
  const [saved] = await tx.select().from(agentWakeupRequests).where(and(savedTurns(scope),
    !lockedWakeIds ? undefined : lockedWakeIds.length ? inArray(agentWakeupRequests.id, lockedWakeIds) : sql`false`)).for("update");
  const savers = saversOf(saved?.payload ?? null);
  const left = savers.filter(saver => saver.type !== "user" || saver.id !== userId || !(Date.parse(saver.at) <= Date.parse(pressedAt)));
  if (!saved || left.length === savers.length) return false;
  if (!left.length) {
    await drop(tx, scope, "A person pressed Stop");
    return true;
  }
  await tx.update(agentWakeupRequests).set(owedTo(left))
    .where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.id, saved.id)));
  return false;
}

/**
 * A Stop releases nothing by itself. A person's text saved after the press is new input, as a message
 * they send then is, and goes through admission like one. The press is read from the stopped run.
 */
export async function savedAfterStop(db: Db, latest: { id: string; companyId: string }, wake: { payload: Record<string, unknown> | null }) {
  const people = wake.payload?.mutation === MUTATION ? saversOf(wake.payload).filter(saver => saver.type === "user") : [];
  if (!people.length) return false;
  const [run] = await db.select({ pressedAt: sql<string | null>`case
    when ${heartbeatRuns.resultJson}->'personStop' is not null
      then coalesce(${heartbeatRuns.resultJson}#>>'{personStop,lastPressedAt}', ${heartbeatRuns.resultJson}#>>'{personStop,requestedAt}')
    when ${heartbeatRuns.resultJson}->>'cancelledByActorType' in ('user', 'board') then ${heartbeatRuns.resultJson}#>>'{cancellation,recordedAt}'
  end` }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, latest.companyId), eq(heartbeatRuns.id, latest.id)));
  const pressedAt = run?.pressedAt;
  return Boolean(pressedAt) && people.some(saver => Date.parse(saver.at) > Date.parse(pressedAt!));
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

/** Recheck a queued text-only turn under the task lock. A retry repeats work, even with the same text. */
export async function spentQueuedTextTurn(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "companyId" | "agentId" | "contextSnapshot" | "retryOfRunId" | "startedAt">, issueId: string) {
  const context = run.contextSnapshot;
  if (run.startedAt || run.retryOfRunId || context?.wakeReason !== WAKE_REASON ||
      context.wakeCommentId || queuedCommentIdsFromRunContext(context).length) return false;
  return await spentTaskTextTurn(tx, { companyId: run.companyId, agentId: run.agentId, issueId }) !== null;
}

/** Otherwise assignment recovery would replace the cancelled start. Never reverse a later task decision. */
export async function canUndoTextReopen(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string) {
  if (!run.wakeupRequestId || run.retryOfRunId || run.contextSnapshot?.wakeReason !== WAKE_REASON) return false;
  const [owned] = await tx.select({ id: issues.id }).from(issues).innerJoin(agentWakeupRequests, and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id), taskTextWakeSql,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}->>'textReopenedVersion' = ${issues.statusVersion}::text`,
  )).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(issues.status, "todo"),
    eq(issues.assigneeAgentId, run.agentId)));
  return Boolean(owned);
}

/** The wake a retry repeats: each retry names the run it repeats, back to the first try, and that one names its wake. */
async function isRetryOfTextTurn(db: Db, { companyId, issueId, agentId }: Scope, retryOfRunId: string) {
  const [wake] = await db.execute<{ id: string }>(sql`with recursive tries as (
      select id, retry_of_run_id, wakeup_request_id from ${heartbeatRuns}
      where company_id = ${companyId} and agent_id = ${agentId} and id = ${retryOfRunId}
      union
      select earlier.id, earlier.retry_of_run_id, earlier.wakeup_request_id from ${heartbeatRuns} earlier
      join tries on earlier.id = tries.retry_of_run_id
      where earlier.company_id = ${companyId} and earlier.agent_id = ${agentId}
    ) select ${agentWakeupRequests.id} from ${agentWakeupRequests} join tries on tries.wakeup_request_id = ${agentWakeupRequests.id}
    where ${agentWakeupRequests.companyId} = ${companyId} and ${agentWakeupRequests.agentId} = ${agentId}
      and ${agentWakeupRequests.payload}->>'issueId' = ${issueId} and ${taskTextWakeSql} limit 1`);
  return Boolean(wake);
}

/**
 * Blockers let a waiting comment run because the saved comment is the proof. The proof of a text turn
 * is the server's own saved wake, while the agent has not had the text. The wake reason alone is not.
 */
export async function verifyTaskTextWake(db: Db, input: Scope & {
  contextSnapshot: Record<string, unknown> | null | undefined; wakeupRequestId: string | null | undefined;
}): Promise<boolean> {
  const context = input.contextSnapshot;
  if (context?.wakeReason !== WAKE_REASON) return false;
  // The server's retry of a text turn keeps its context. It is owed although the try before had the text, and however that try left its wake.
  const retryOf = typeof context.retryOfRunId === "string" && isUuidLike(context.retryOfRunId) ? context.retryOfRunId : null;
  if (retryOf) return isRetryOfTextTurn(db, input, retryOf);
  if (!input.wakeupRequestId) return false;
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId),
    eq(agentWakeupRequests.agentId, input.agentId),
    eq(agentWakeupRequests.id, input.wakeupRequestId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    notInArray(agentWakeupRequests.status, ["skipped", "cancelled"]),
    taskTextWakeSql,
  )).limit(1);
  return Boolean(wake) && await spentTaskTextTurn(db, input) === null;
}

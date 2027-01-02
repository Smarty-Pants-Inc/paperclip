import { and, eq, gt, gte, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { activityLog, type Db, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { conflict } from "../../errors.js";
import { logActivityAfterCommit, SESSION_RESET_ACTION } from "../activity-log.js";
import { isFailedTurnContinuationRun } from "./native-failed-turn-continuation.js";
import { lastTurnRefused } from "./native-provider-failure-evidence.js";

/**
 * Fork: a task whose last turn was refused is not started again by an agent's comment or by the end of a blocker, however the
 * task's hold has changed since. The same text would go to the same provider, and the refusal would only repeat. A person can
 * start it. After a person has begun a fresh session it starts as any other task does.
 */

/** The last turn of this agent on the task that did anything was refused, and no person has begun a fresh session since. A saved
 * conversation that is gone lifts nothing: it also goes without a person (it expired, the agent's settings or a tool connection
 * changed, a run was interrupted), and a new one would open with the same text. */
export async function refusedTextStands(db: Db, task: { companyId: string; issueId: string; agentId: string }): Promise<boolean> {
  const last = await lastTurnRefused(db, task);
  return last !== null && !await freshSessionSince(db, task, last.id);
}

type Issue = typeof issues.$inferSelect;
/** The task's own settings are read when the caller has not read them. */
type AgentsTask = Pick<Issue, "id" | "companyId" | "conversationAgentId" | "assigneeAgentId"> & Partial<Pick<Issue, "assigneeAdapterOverrides">>;

/** The same for what an agent does (a comment, a new status): another model lifts it too, because the text would go to that one. */
export async function refusedTextStandsForAgents(db: Db, issue: AgentsTask): Promise<boolean> {
  if (issue.conversationAgentId || !issue.assigneeAgentId) return false;
  const task = { companyId: issue.companyId, issueId: issue.id, agentId: issue.assigneeAgentId }, last = await lastTurnRefused(db, task);
  if (!last || await freshSessionSince(db, task, last.id)) return false;
  const { goesToAnotherModel } = await import("./model-after-refusal.fork.js");
  return !await goesToAnotherModel(db, issue, last.id);
}

/**
 * An agent sets a task to work whose refused text still stands: the same text would only be refused once more. The task stays as it
 * is, and the agent hears why. `next` is the task as the request leaves it. A task that is at work already is left alone.
 */
export async function assertNoRefusedTextForAgent(db: Db, before: Pick<Issue, "status">, next: AgentsTask & Pick<Issue, "status">) {
  const works = (status: string) => status === "todo" || status === "in_progress";
  if (!works(next.status) || works(before.status) || !await refusedTextStandsForAgents(db, next)) return;
  throw conflict("A model refused this task's text, and no turn has worked since: another start would only be refused again. Nothing of this change was saved. "
    + "A person can start it. It can also start on another model, with another agent, or, after a change of the text, in a fresh session.", { code: "refused_text_stands", issueId: next.id });
}

/**
 * Where the note on the finished calls may stand (finishedCallsOfRefusedTurns): in the conversation of the refused turn, and in
 * a new one that only goes on with that turn for the same person (the server's own continuation, or a Retry of it). Another
 * conversation can belong to somebody else.
 */
export async function refusedTurnGoesOn(db: Db, task: { companyId: string; issueId: string; agentId: string }, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId" | "retryOfRunId" | "nativeSessionId" | "responsibleUserId">) {
  const last = await lastTurnRefused(db, task);
  if (!last) return () => false;
  const samePerson = last.responsibleUserId !== null && last.responsibleUserId === run.responsibleUserId;
  // What the server wrote into this run as the run it goes on from. A run after the refused one did nothing itself (lastTurnRefused).
  const from = [run.retryOfRunId, run.contextSnapshot?.previousRunId, parseObject(run.contextSnapshot?.explicitUserContinuation).previousRunId]
    .filter((id): id is string => typeof id === "string" && /^[0-9a-f-]{36}$/i.test(id));
  const goesOnFrom = async () => from.length > 0 && (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.nativeIssueId, task.issueId), eq(heartbeatRuns.agentId, task.agentId), inArray(heartbeatRuns.id, from),
    gte(heartbeatRuns.createdAt, last.createdAt))).limit(1)).length > 0;
  const continues = samePerson && (await goesOnFrom() || await isFailedTurnContinuationRun(db, run, task.issueId));
  return (sessionId: string | null) => continues || (sessionId !== null && sessionId === last.nativeSessionId);
}

/** Whether a person has begun a fresh session for this task, or for all of the agent's, after that run's turn was refused. A person can
 * press it while the run still saves its files, so the refusal itself counts, and the run's end only where its events are gone. */
async function freshSessionSince(db: Db, task: { companyId: string; issueId: string; agentId: string }, refusedRunId: string): Promise<boolean> {
  const refusedAt = sql`coalesce((select max(${heartbeatRunEvents.createdAt}) from ${heartbeatRunEvents} where ${heartbeatRunEvents.runId} = ${refusedRunId}
    and ${heartbeatRunEvents.eventType} = 'turn.failed'), (select ${heartbeatRuns.finishedAt} from ${heartbeatRuns} where ${heartbeatRuns.id} = ${refusedRunId}))`;
  const taskKey = sql`lower(${activityLog.details}->>'taskKey')`;
  const [reset] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "agent"),
    eq(activityLog.entityId, task.agentId), eq(activityLog.action, SESSION_RESET_ACTION), eq(activityLog.actorType, "user"), gt(activityLog.createdAt, refusedAt),
    sql`(${taskKey} is null or ${taskKey} in (${task.issueId}, (select lower(${issues.identifier}) from ${issues} where ${issues.id} = ${task.issueId})))`)).limit(1);
  return reset !== undefined;
}

/** What the refused task waited for has ended, or nobody is left who reviews it, and its refused text still stands: a person decides. In the
 * transaction that holds the task's lock, instead of the wake. Returns since when the task is blocked. */
export async function holdRefusedTaskAgain(tx: Db, issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "blockedTransitionAt">, why = "What this task waited for is done"): Promise<Date | null> {
  const unblockDescriptor = { owner: "board" as const, action: `${why}, but a model refused its text, and no turn has worked since. `
    + "Change the text and start a fresh session, or give the work to another agent." };
  // A hold that somebody has written since stays. The time makes the person's card a new one: an earlier one can be dismissed.
  const now = new Date();
  const [held] = await tx.update(issues).set({ status: "blocked", unblockDescriptor, blockedTransitionAt: now, updatedAt: now }).where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId),
    or(ne(issues.status, "blocked"), isNull(issues.unblockDescriptor)))).returning({ id: issues.id });
  if (!held) return issue.blockedTransitionAt;
  await logActivityAfterCommit(tx, { companyId: issue.companyId, actorType: "system", actorId: "refused-task", entityType: "issue", entityId: issue.id,
    action: "issue.updated", details: { status: "blocked", unblockDescriptor, source: "refused_task_held_again", _previous: { status: issue.status } } });
  return now;
}

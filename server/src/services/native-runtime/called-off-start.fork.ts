// Fork: a start fell while Pi opened the saved conversation, and the server's own next start was called off before it had a run, for example
// because a person made the task wait for another one or closed its hold. Nobody goes on for the fallen start then. What comes next does, in the
// saved conversation: a message or a Retry of the person that start acted for, an agent's comment for that person, or the wake after the wait.
// When that falls as well, nothing would answer by itself any more: the same run then goes on in a new conversation.
import { and, eq, inArray, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRuns, issueComments, issueRecoveryActions, type Db } from "@paperclipai/db";
import { fellOpeningConversation } from "./fallen-start.fork.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-recovery-wait-codes.js";
import { crashSourceStillSaved, previousStartCrashed } from "./native-terminal-hold.js";

type Fallen = { companyId: string; issueId: string; agentId: string; normalizedSessionId: string; runId: string };

/** Whether the server's own start after this fall was called off, and the conversation is still where the last good turn left it. The hold names
 * the conversation only after a first fall: when the start after it falls as well, a new conversation answers. A task that waits for a person's
 * answer gets no start of the server's own. Then that answer goes on for the fallen start, though the hold is still open (`byAnswer`). */
export async function ownStartCalledOff(db: Pick<Db, "select">, fallen: Fallen, byAnswer = false): Promise<boolean> {
  const { companyId, issueId, agentId, normalizedSessionId, runId } = fallen;
  const [hold] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions)
    .innerJoin(agentTaskSessions, and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
      eq(agentTaskSessions.taskKey, issueId), eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.lastRunId, runId),
      sql`${agentTaskSessions.sessionParamsJson}->>'sessionId' = ${normalizedSessionId}`))
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), inArray(issueRecoveryActions.status, byAnswer ? ["active", "escalated", "resolved", "cancelled"] : ["resolved", "cancelled"]),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`,
      sql`${issueRecoveryActions.evidence}->>'continuationDelivery' is distinct from 'pending'`,
      sql`${issueRecoveryActions.evidence}->>'continuationRunId' is null`,
      sql`${issueRecoveryActions.evidence}#>>'{crashSession,nativeSessionId}' = ${normalizedSessionId}`)).limit(1);
  return !!hold && fellOpeningConversation(db, fallen);
}

/** Whether this run goes on for it. Never one that asked for a new conversation, and never with another person's words in it. */
export async function goesOnForCalledOffStart(db: Pick<Db, "select">, fallen: Fallen, currentRunId: string): Promise<boolean> {
  const { companyId, issueId, agentId, runId } = fallen;
  const context = heartbeatRuns.contextSnapshot, person = heartbeatRuns.responsibleUserId;
  const [own] = await db.select({ byAnswer: sql<boolean>`coalesce(${context}->>'mutation' = 'interaction' and ${context}->>'interactionId' is not null, false)` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, currentRunId), eq(heartbeatRuns.agentId, agentId),
    sql`${context}->'forceFreshSession' is distinct from 'true'::jsonb`,
    sql`exists (select 1 from heartbeat_runs fallen where fallen.company_id = ${companyId} and fallen.id = ${runId}::uuid
      and fallen.responsible_user_id = ${person})`,
    sql`not exists (select 1 from agent_wakeup_requests asked where asked.company_id = ${companyId} and asked.id = ${heartbeatRuns.wakeupRequestId}
      and asked.requested_by_actor_type = 'user' and asked.requested_by_actor_id is distinct from ${person})`,
    sql`not exists (select 1 from ${issueComments} where ${issueComments.companyId} = ${companyId} and ${issueComments.issueId} = ${issueId}
      and ${issueComments.authorType} = 'user' and ${issueComments.authorUserId} is distinct from ${person}
      and (${issueComments.id}::text = ${context}->>'wakeCommentId' or ${context}->'wakeCommentIds' ? ${issueComments.id}::text))`));
  return !!own && ownStartCalledOff(db, fallen, own.byAnswer);
}

/** Whether the task's last two starts fell while Pi opened this conversation, and it is still the task's own. Then it may be the cause itself, so
 * the next message begins a new one, whoever writes it. */
export async function fellOpeningTwice(db: Pick<Db, "select">, task: { companyId: string; issueId: string; agentId: string }): Promise<boolean> {
  const { loadLatestAttemptRunIdsForIssues } = await import("../task-retry-eligibility.js");
  const runId = (await loadLatestAttemptRunIdsForIssues(db, task.companyId, [task.issueId])).get(task.issueId);
  const [run] = runId ? await db.select({ sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, task.companyId),
    eq(heartbeatRuns.id, runId), eq(heartbeatRuns.agentId, task.agentId))) : [];
  if (!runId || !run?.sessionId) return false;
  const last = { ...task, runId };
  return await fellOpeningConversation(db, { ...last, normalizedSessionId: run.sessionId }) && await previousStartCrashed(db, last, run.sessionId)
    && crashSourceStillSaved(db, last);
}

/** Whether this run is the second start in a row that falls while Pi opens the conversation, and nobody comes after it by itself. A message that
 * came back after the server's own start does come back once more (crash-start-returned.fork.ts), and the server's own start never leaves the
 * saved conversation. Whoever wrote: a new conversation shows nobody the old one. */
export async function lastTryInConversation(db: Pick<Db, "select">, run: Fallen): Promise<boolean> {
  const { companyId, issueId, agentId, runId } = run;
  const [before] = await db.select({ runId: agentTaskSessions.lastRunId }).from(agentTaskSessions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
      sql`${heartbeatRuns.contextSnapshot}->>'crashStartKept' is null`))
    .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"))).limit(1);
  return !!before?.runId && before.runId !== runId && fellOpeningConversation(db, { ...run, runId: before.runId });
}

/** `ownStartCalledOff` for the fallen run of which only the id is at hand. */
export async function calledOffAfter(db: Pick<Db, "select">, fallen: Omit<Fallen, "normalizedSessionId">, byAnswer = false): Promise<boolean> {
  const [run] = await db.select({ sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, fallen.companyId),
    eq(heartbeatRuns.id, fallen.runId), eq(heartbeatRuns.agentId, fallen.agentId)));
  return !!run?.sessionId && ownStartCalledOff(db, { ...fallen, normalizedSessionId: run.sessionId }, byAnswer);
}

import { and, desc, eq, exists, isNotNull, not, or, sql } from "drizzle-orm";
import { agentWakeupRequests, chatConversations, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";

/**
 * Ours. Is this conversation's saved history refused on resume, so that
 * nothing may replace it with a new conversation: not a wake, a retry, a safe-replacement or forced-fresh successor, a
 * continuation, and not a fresh box (the Pi driver's own record lives in a box's home, and a box is thrown away)?
 *
 * No new state: the control plane already holds the evidence. A typed refusal (stale or missing checkpoint, a restore the
 * store could not serve) fails its run with NATIVE_CHECKPOINT_RESUME_REFUSED (native-checkpoint-resume-stop.ts), and only
 * that typed code sets it. The conversation is refused while that run is the newest of its runs that was refused or that
 * succeeded BY RESUMING (a session.resumed event and no session.started: a success that opened a fresh or replacement
 * provider session restored nothing and lifts nothing). A run that failed for another reason, was cancelled, is still
 * queued or running, or succeeded in a replacement neither sets nor lifts it. A /new or a reset session has another id.
 */
export type NativeSessionResumeRefusal = { runId: string; finishedAt: Date | null };

const runHasEvent = (runId: typeof heartbeatRuns.id, companyId: typeof heartbeatRuns.companyId, eventType: string) =>
  exists(sql`(select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.runId} = ${runId}
    and ${heartbeatRunEvents.companyId} = ${companyId} and ${heartbeatRunEvents.eventType} = ${eventType})`);

export async function readNativeSessionResumeRefusal(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string,
  normalizedSessionId: string | null | undefined): Promise<NativeSessionResumeRefusal | null> {
  if (!normalizedSessionId) return null;
  const [latest] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.nativeSessionId, normalizedSessionId),
    isNotNull(heartbeatRuns.finishedAt),
    or(
      and(eq(heartbeatRuns.status, "succeeded"), runHasEvent(heartbeatRuns.id, heartbeatRuns.companyId, "session.resumed"),
        not(runHasEvent(heartbeatRuns.id, heartbeatRuns.companyId, "session.started"))),
      and(eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.errorCode, NATIVE_CHECKPOINT_RESUME_REFUSED))),
  )).orderBy(sql`${heartbeatRuns.finishedAt} desc`, desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return latest && latest.errorCode === NATIVE_CHECKPOINT_RESUME_REFUSED ? { runId: latest.id, finishedAt: latest.finishedAt } : null;
}

/**
 * A person's own explicit start-fresh, the way out of a refused conversation. The wakeup route marks the intent when it creates
 * the request (explicitStartFresh, set from the authenticated board actor and an explicit body flag, never from a later flag
 * such as a Retry's forceFreshSession). It counts only for the run that request created: an original on-demand wake requested
 * by that same user, not a retry, a successor, a task Retry or another actor's request.
 */
export async function isPersonExplicitStartFresh(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string, runId: string,
  context: Record<string, unknown>): Promise<Date | null> {
  const intent = context.explicitStartFresh as { actorId?: unknown } | null | undefined;
  const actorId = intent && typeof intent === "object" && typeof intent.actorId === "string" ? intent.actorId : null;
  if (!actorId || context.forceFreshSession !== true || context.taskRetryRequestId || context.retryOfRunId || context.previousRunId) return null;
  const [row] = await db.select({ retryOfRunId: heartbeatRuns.retryOfRunId, actorType: agentWakeupRequests.requestedByActorType,
    actorId: agentWakeupRequests.requestedByActorId, source: agentWakeupRequests.source, reason: agentWakeupRequests.reason,
    requestedAt: agentWakeupRequests.createdAt })
    .from(heartbeatRuns).innerJoin(agentWakeupRequests, eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).limit(1);
  // Returns when the person asked: it lifts the fence only if that was after the refusal it would lift (see the caller).
  return row && row.retryOfRunId === null && row.actorType === "user" && row.actorId === actorId
    && row.source === "on_demand" && row.reason !== "task_retry" ? row.requestedAt : null;
}

/** A task bound to an external chat (GitHub) continues a person's Retry in a fresh session as that person, never with the
 * external requester's authority: required identity isolation, not an ordinary reset, so the fence does not hold it. */
export async function isConnectedTaskRetry(db: Db | Parameters<Parameters<Db["transaction"]>[0]>[0], companyId: string,
  issueId: string | null | undefined, context: Record<string, unknown>): Promise<boolean> {
  if (!issueId || !context.taskRetryRequestId) return false;
  const [connected] = await db.select({ id: chatConversations.id }).from(chatConversations).where(and(
    eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
  return Boolean(connected);
}

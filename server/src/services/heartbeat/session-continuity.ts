// Ours: name the final fresh selection; never change session/reset eligibility.
import { and, desc, eq, ne, or, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { isNativeSessionId } from "../native-runtime/native-session-resume.js";

export const NAMED_FRESH_SESSION_NOTICE = "This reply started a new conversation: the agent does not have the earlier one in front of it. Your earlier messages and files are still here.";

export type FreshSessionReason =
  | "task_row_missing"
  | "task_session_empty"
  | "last_run_missing"
  | "same_run_last_run"
  | "non_native_session_id"
  | "bound_native_session_priority"
  | "resume_source_unavailable"
  | "checkpoint_rejected"
  | "persisted_input_without_checkpoint"
  | "other";

export interface FreshSessionContinuity {
  freshWithPriorConversation: true;
  reason: FreshSessionReason;
  previousProviderSessionId: string | null;
  previousNativeSessionId: string | null;
  /** Filled by the existing confirmed session.started marker transaction. */
  noticeId?: string;
}

/** Caller holds the run lock. This describes selection, never provider admission. */
export async function describeFreshSessionSelection(db: Db, input: {
  run: typeof heartbeatRuns.$inferSelect;
  taskKey: string;
  adapterType: string;
  taskResumeSessionId: string | null;
  previousNativeRunFound: boolean;
  hasCheckpoint: boolean;
  persistedInput: boolean;
  configFreshness?: Record<string, unknown>;
}): Promise<FreshSessionContinuity | null> {
  const { run } = input;
  const profile = parseObject(run.runnerProfileJson);
  const result = parseObject(run.resultJson);
  const resetRecorded = [input.configFreshness, result.configFreshness].some(value => {
    const session = parseObject(parseObject(value).session);
    return session.reset === true || session.credentialIdentityResetRunId === run.id;
  });
  if (input.hasCheckpoint || profile.sessionContinuity || result.sessionContinuity ||
      profile.continuityBreak || result.continuityBreak || resetRecorded) return null;
  // Bootstrap/harness-ready evidence used by the selector is not proof that
  // a provider conversation opened. Only an actual own-run session receipt is.
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    sql`${heartbeatRunEvents.eventType} in ('session.started', 'session.resumed', 'session.reconciled')`,
  )).limit(1);
  if (started) return null;

  const [pointer] = await db.select().from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId),
    eq(agentTaskSessions.adapterType, input.adapterType), eq(agentTaskSessions.taskKey, input.taskKey),
  )).limit(1);
  const pointerId = parseObject(pointer?.sessionParamsJson).sessionId;
  const pointerNativeId = isNativeSessionId(pointerId) ? pointerId
    : isNativeSessionId(pointer?.sessionDisplayId) ? pointer.sessionDisplayId : null;
  // A selected/bound native id alone is NOT evidence of a provider conversation.
  // Look past an emptied/deleted pointer, but never across company/agent/task or
  // into this run. Already committed provider output is the history witness;
  // an older queued run can start after a later-created conversation.
  const providerId = sql<string | null>`coalesce(
    (select e.payload#>>'{prpEvent,payload,providerSessionId}' from ${heartbeatRunEvents} e
      where e.company_id = "heartbeat_runs".company_id and e.run_id = "heartbeat_runs".id
        and e.event_type in ('session.started', 'session.resumed', 'session.reconciled')
        and nullif(e.payload#>>'{prpEvent,payload,providerSessionId}', '') is not null
      order by e.seq desc limit 1),
    nullif(${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}', ''))`;
  const [prior] = await db.select({ providerId, nativeSessionId: heartbeatRuns.nativeSessionId })
    .from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      ne(heartbeatRuns.id, run.id),
      sql`coalesce(nullif(${heartbeatRuns.contextSnapshot}->>'taskKey', ''),
        nullif(${heartbeatRuns.contextSnapshot}->>'taskId', ''), nullif(${heartbeatRuns.contextSnapshot}->>'issueId', ''),
        ${heartbeatRuns.issueId}::text, ${heartbeatRuns.nativeIssueId}::text) = ${input.taskKey}`,
      // A legacy session-out witnesses a conversation, but its normalized id
      // must not be mislabeled as the provider's own conversation id.
      or(sql`${providerId} is not null`, sql`nullif(${heartbeatRuns.sessionIdAfter}, '') is not null`),
    )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!prior && !pointerNativeId) return null;

  let reason: FreshSessionReason = "other";
  if (input.persistedInput) reason = "persisted_input_without_checkpoint";
  else if (run.nativeSessionId && run.nativeSessionId !== (input.taskResumeSessionId ?? pointerNativeId ?? prior?.nativeSessionId)) {
    reason = "bound_native_session_priority";
  } else if (!input.taskResumeSessionId) {
    if (!pointer) reason = "task_row_missing";
    else if (!pointerId) reason = "task_session_empty";
    else if (!pointer.lastRunId) reason = "last_run_missing";
    else if (pointer.lastRunId === run.id) reason = "same_run_last_run";
    else if (!isNativeSessionId(pointerId)) reason = "non_native_session_id";
  } else if (!input.previousNativeRunFound) reason = "resume_source_unavailable";
  else reason = "checkpoint_rejected";

  return { freshWithPriorConversation: true, reason, previousProviderSessionId: prior?.providerId ?? null,
    previousNativeSessionId: pointerNativeId ?? prior?.nativeSessionId ?? null };
}

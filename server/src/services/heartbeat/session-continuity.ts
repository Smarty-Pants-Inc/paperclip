// Ours: name the final fresh selection; never change session/reset eligibility.
import { and, eq, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentTaskSessions, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { isNativeSessionId } from "../native-runtime/native-session-resume.js";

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

/** Runs after admission, outside the run lock; never changes session selection. */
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
  // The issue road is served by heartbeat_runs_company_issue_created_idx.
  // Exclude this just-admitted run: it is not evidence of earlier conversation.
  const [issueHistory] = isUuidLike(input.taskKey) ? await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.issueId, input.taskKey), sql`${heartbeatRuns.id} <> ${run.id}`)).limit(1) : [];
  if (!pointer && !issueHistory) return null;
  const pointerId = parseObject(pointer?.sessionParamsJson).sessionId;
  const pointerNativeId = isNativeSessionId(pointerId) ? pointerId
    : isNativeSessionId(pointer?.sessionDisplayId) ? pointer.sessionDisplayId : null;
  // A selected/bound native id alone is NOT evidence of a provider conversation.
  // Look past an emptied/deleted pointer, but never across company/agent/task or
  // into this run. Already committed provider output is the history witness;
  // an older queued run can start after a later-created conversation.
  // Bound before evaluating the five-field coalesce or per-row event subplan.
  // Issue candidates use company_issue_created; pointer-only candidates use
  // company_agent_started. Deliberately inspect at most 64 recent candidates.
  const candidates = issueHistory ? sql`
    select id, company_id, native_session_id, runner_profile_json, context_snapshot,
      issue_id, native_issue_id, session_id_after, created_at
    from ${heartbeatRuns} where company_id = ${run.companyId} and issue_id = ${input.taskKey}
      and agent_id = ${run.agentId} and id <> ${run.id}
    order by created_at desc limit 64` : sql`
    select id, company_id, native_session_id, runner_profile_json, context_snapshot,
      issue_id, native_issue_id, session_id_after, created_at
    from ${heartbeatRuns} where company_id = ${run.companyId} and agent_id = ${run.agentId} and id <> ${run.id}
    order by started_at desc limit 64`;
  const priorRows = await db.execute(sql`with candidates as materialized (${candidates}),
    witnessed as materialized (
      select c.*, coalesce(
        (select e.payload#>>'{prpEvent,payload,providerSessionId}' from ${heartbeatRunEvents} e
          where e.company_id = c.company_id and e.run_id = c.id
            and e.event_type in ('session.started', 'session.resumed', 'session.reconciled')
            and nullif(e.payload#>>'{prpEvent,payload,providerSessionId}', '') is not null
          order by e.seq desc limit 1),
        nullif(c.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}', '')) as provider_id
      from candidates c where coalesce(nullif(c.context_snapshot->>'taskKey', ''),
        nullif(c.context_snapshot->>'taskId', ''), nullif(c.context_snapshot->>'issueId', ''),
        c.issue_id::text, c.native_issue_id::text) = ${input.taskKey})
    select provider_id as "providerId", native_session_id as "nativeSessionId" from witnessed
    where provider_id is not null or nullif(session_id_after, '') is not null
    order by created_at desc, id desc limit 1`);
  const prior = priorRows[0] as { providerId: string | null; nativeSessionId: string | null } | undefined;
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

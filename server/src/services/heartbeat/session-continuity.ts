// Ours: name the final fresh selection; never change session/reset eligibility.
import { and, eq, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentTaskSessions, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { publishActivity, type ActivityPublication } from "../activity-log.js";
import { writeFreshSessionMarker } from "../native-runtime/fresh-session-notice.js";
import { parseObject } from "../../adapters/utils.js";
import { isNativeSessionId } from "../native-runtime/native-session-resume.js";
import { logger } from "../../middleware/logger.js";
import { managedAiSessionIdentityCompatible, sharedGrantOtherPerson } from "../ai-connection-session.js";

export const WORKSPACE_SELECTION_RESET_REASON = "the task workspace selection changed";
export const DELETED_RUN_CONTENT_RESET_REASON = "the previous run's content was deleted";
export const PERSON_CHANGED_RESET_REASON = "this run acts for a different person than the saved conversation";
export const CONVERSATION_PERSON_RESET_REASON = "the saved conversation also ran for a different person";
export const CREDENTIAL_CHANGED_RESET_REASON = "the AI account's credential changed";

/**
 * Why a saved conversation's AI identity (`grant:person:secret:epoch`) does not continue on this run's. Names the reason only;
 * which runs reset is decided elsewhere. Only the person differs: the person reason. The identity is the same but the
 * conversation is not offered to this person (another person's turns ran in it): the conversation reason. Otherwise the
 * grant, the secret or the epoch changed.
 */
export function nameCredentialIdentityReset(stored: unknown, runtime: { identity: string; sessionIdentity: string }): string {
  if (managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity)) return CONVERSATION_PERSON_RESET_REASON;
  const onlyPerson = sharedGrantOtherPerson(stored, runtime.sessionIdentity) !== null
    || (runtime.sessionIdentity.endsWith(":0") && sharedGrantOtherPerson(stored, runtime.identity) !== null);
  return onlyPerson ? PERSON_CHANGED_RESET_REASON : CREDENTIAL_CHANGED_RESET_REASON;
}

type FreshSessionReason =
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
  reason: string;
  previousProviderSessionId: string | null;
  previousNativeSessionId: string | null;
  /** Filled by either writer under the shared confirmed-start marker lock. */
  noticeId?: string;
  /** Durable best-effort notice loss; naming itself still committed on the run. */
  noticeDropped?: { at: string; reason: "issue_lock_unavailable" };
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
  /** DB statement time of admission. Later own receipts belong to this selection. */
  selectionRecordedAt?: string;
}): Promise<FreshSessionContinuity | null> {
  const { run } = input;
  const profile = parseObject(run.runnerProfileJson);
  const result = parseObject(run.resultJson);
  const admission = parseObject(input.configFreshness?.session);
  // Only use this admission's server-prepared reasons. Keep credential resets and
  // existing fingerprint reasons on their original path. Without a task pointer,
  // the receipt can only contain explicit workspace or wake reasons.
  const reasons: unknown = admission.resetReasons;
  const reportedResetReason = !input.persistedInput && admission.reset === true && Array.isArray(reasons)
    ? reasons.find((reason): reason is string => typeof reason === "string" && (
        reason === WORKSPACE_SELECTION_RESET_REASON || reason === DELETED_RUN_CONTENT_RESET_REASON ||
        admission.taskSessionAvailable === false
      ))
    : undefined;
  const recorded = [admission, parseObject(parseObject(result.configFreshness).session)];
  // A credential reset names its own reason. A record without one (an older run) stays unnamed.
  const credentialResetReason = recorded.flatMap(session => session.credentialIdentityResetRunId === run.id
    && typeof session.credentialIdentityResetReason === "string" ? [session.credentialIdentityResetReason] : [])[0];
  const resetRecorded = recorded.some(session => session.credentialIdentityResetRunId === run.id
    ? credentialResetReason === undefined : (session.reset === true && !reportedResetReason));
  if (input.hasCheckpoint || profile.sessionContinuity || result.sessionContinuity ||
      profile.continuityBreak || result.continuityBreak) return null;
  // Only the disclosure changes. Configuration and credential resets normally have no named-start
  // marker. If they overruled a stall keep, name that refusal on the confirmed start, not just in a run log.
  const context = parseObject(run.contextSnapshot);
  const source = context.previousRunId;
  const savedInput = parseObject(context.savedInputFreshContinuation);
  if (!input.persistedInput && (resetRecorded || context.forceFreshSession === true) &&
      typeof source === "string" && isUuidLike(source) && isUuidLike(input.taskKey) &&
      (typeof context.recoveryActionId === "string" || savedInput.sourceRunId === source)) {
    const [decision] = await db.select({ id: issueRecoveryActions.id, fresh: sql<unknown>`${issueRecoveryActions.evidence}->'freshContinuation'` })
      .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, run.companyId),
        eq(issueRecoveryActions.sourceIssueId, input.taskKey), eq(issueRecoveryActions.returnOwnerAgentId, run.agentId),
        sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${source}`,
        sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,failureCode}' = 'run_stalled'`,
        sql`${issueRecoveryActions.evidence}#>'{freshContinuation,stall}' is not null`)).limit(1);
    const fresh = parseObject(decision?.fresh);
    if (decision && (fresh.delivery === "saved_input" ? savedInput.sourceRunId === source : context.recoveryActionId === decision.id)) {
      const refusal = parseObject(fresh.sessionKeepRefusal);
      const reason = typeof refusal.code === "string" ? refusal.code
        : admission.credentialIdentityResetRunId === run.id ? "The AI account changed after the previous run stalled."
        : context.forceFreshSession === true ? "A new session was requested."
        : "The session configuration changed after the previous run stalled.";
      const priorId = parseObject(parseObject(fresh.stall).point).nativeSessionId;
      return { freshWithPriorConversation: true, reason, previousProviderSessionId: null,
        previousNativeSessionId: isNativeSessionId(priorId) ? priorId : null };
    }
  }
  if (resetRecorded) return null;
  // Bootstrap/harness-ready evidence used by the selector is not proof that
  // a provider conversation opened. Only an actual own-run session receipt is.
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    sql`${heartbeatRunEvents.eventType} in ('session.started', 'session.resumed', 'session.reconciled')`,
    input.selectionRecordedAt ? sql`${heartbeatRunEvents.createdAt} <= ${input.selectionRecordedAt}::timestamptz` : undefined,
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
  // CASE guarantees cheap row witnesses precede the event read. Recursion
  // advances only after a miss: a final sort/LIMIT over witnessed candidates
  // would evaluate the expensive event predicate for all 64 before stopping.
  const rowWitness = sql`nullif(c.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}', '') is not null
    or nullif(c.session_id_after, '') is not null`;
  const witnessedProvider = sql`case when ${rowWitness} then null::text
    else (select e.payload#>>'{prpEvent,payload,providerSessionId}' from ${heartbeatRunEvents} e
      where e.company_id = c.company_id and e.run_id = c.id
        and e.event_type in ('session.started', 'session.resumed', 'session.reconciled')
        and nullif(e.payload#>>'{prpEvent,payload,providerSessionId}', '') is not null
      order by e.seq desc limit 1) end`;
  const generation = parseObject(run.contextSnapshot).conversationSessionGeneration;
  const priorRows = await db.execute(sql`with recursive candidates as materialized (${candidates}),
    ordered as materialized (
      select c.*, row_number() over (order by created_at desc, id desc) as position
      from candidates c where coalesce(nullif(c.context_snapshot->>'taskKey', ''),
        nullif(c.context_snapshot->>'taskId', ''), nullif(c.context_snapshot->>'issueId', ''),
        c.issue_id::text, c.native_issue_id::text) = ${input.taskKey}
      ${typeof generation === "number" ? sql`and c.context_snapshot->>'conversationSessionGeneration' = ${String(generation)}` : sql``}),
    walk as (
      select c.*, ${rowWitness} as row_witness, ${witnessedProvider} as provider_id
      from ordered c where position = 1
      union all
      select c.*, ${rowWitness} as row_witness, ${witnessedProvider} as provider_id
      from walk w join ordered c on c.position = w.position + 1
      where not w.row_witness and w.provider_id is null)
    select coalesce(
      -- A cheap-row winner still needs event-first provider provenance for v4
      -- compatibility. An event-only winner reuses its eligibility read.
      case when w.row_witness then
        (select e.payload#>>'{prpEvent,payload,providerSessionId}' from ${heartbeatRunEvents} e
          where e.company_id = w.company_id and e.run_id = w.id
            and e.event_type in ('session.started', 'session.resumed', 'session.reconciled')
            and nullif(e.payload#>>'{prpEvent,payload,providerSessionId}', '') is not null
          order by e.seq desc limit 1)
        else w.provider_id end,
      nullif(w.runner_profile_json#>>'{sessionCheckpoint,providerSessionId}', '')) as "providerId",
      native_session_id as "nativeSessionId" from walk w
      where row_witness or provider_id is not null limit 1`);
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

  return { freshWithPriorConversation: true, reason: reportedResetReason ?? credentialResetReason ?? reason, previousProviderSessionId: prior?.providerId ?? null,
    previousNativeSessionId: pointerNativeId ?? prior?.nativeSessionId ?? null };
}

/** Detached from admission. Keep run -> issue, but NEVER wait for the issue
 * while holding the run: the port and other writers use issue -> run. NOWAIT is
 * independent of deadlock_timeout or a stall between statements. A savepoint
 * contains 55P03 so naming + a durable notice-drop receipt still commit on the
 * run; only the optional marker/noticeId is dropped, with no retry.
 */
export async function persistFreshSessionSelection(db: Db, input: {
  companyId: string; agentId: string; issueId: string; runId: string;
  nativeSessionId: string; continuity: FreshSessionContinuity;
}): Promise<void> {
  let publication: ActivityPublication | null = null;
  let noticeDropped: FreshSessionContinuity["noticeDropped"];
  const runScope = and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeSessionId, input.nativeSessionId));
  await db.transaction(async tx => {
    // NO KEY UPDATE protects the profile while remaining compatible with the
    // base marker activity's FK KEY SHARE; it need not block that insertion.
    const [lockedRun] = await tx.select().from(heartbeatRuns).where(runScope).for("no key update");
    if (!lockedRun || parseObject(lockedRun.runnerProfileJson).sessionContinuity != null) return;
    let issue: typeof issues.$inferSelect | undefined;
    try {
      // PostgreSQL aborts even NOWAIT failures. Roll back only this savepoint,
      // retaining the outer transaction's run lock and ability to save its name.
      issue = await tx.transaction(async noticeTx => {
        const [lockedIssue] = await noticeTx.select().from(issues).where(and(
          eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)))
          .for("no key update", { noWait: true });
        return lockedIssue;
      });
    } catch (err) {
      const error = err as { code?: string; cause?: { code?: string } };
      if ((error.code ?? error.cause?.code) !== "55P03") throw err;
      const [clock] = await tx.execute<{ at: string }>(sql`select clock_timestamp()::text as at`);
      noticeDropped = { at: clock!.at, reason: "issue_lock_unavailable" };
    }
    const continuity = { ...input.continuity, ...(noticeDropped ? { noticeDropped } : {}) };
    const [run] = await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb),
        '{sessionContinuity}', ${JSON.stringify(continuity)}::jsonb)`,
    }).where(and(runScope, sql`${heartbeatRuns.runnerProfileJson}->'sessionContinuity' is null`)).returning();
    if (!run || !issue || run.runtimeMode !== "native" || run.nativeIssueId !== issue.id
      || issue.assigneeAgentId !== run.agentId
      || (issue.conversationAgentId && (issue.conversationAgentId !== run.agentId
        || parseObject(run.contextSnapshot).conversationSessionGeneration !== issue.conversationSessionGeneration))) return;
    const [started] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.agentId, run.agentId),
      eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "session.started"))).limit(1);
    if (started) publication = await writeFreshSessionMarker(tx, { issue, run, mayInsert: true, upgradeBase: true });
  });
  if (publication) publishActivity(publication);
  if (noticeDropped) logger.warn({ runId: input.runId, issueId: input.issueId,
    diagnosticOutcome: "notice_dropped", noticeDropped },
    "Could not lock issue for NAMED fresh-session notice; sessionContinuity committed without notice");
}

import { heartbeatRuns } from "@paperclipai/db";
import { sql } from "drizzle-orm";

// A cancelled successor can be readmitted only against the original workspace wait.
export function workspaceWaitContext(wait: { issueId: string; waiterId: string; reviewStageId?: string | null }) {
  return { workspaceWaitIssueId: wait.issueId, workspaceWaiterId: wait.waiterId, workspaceReviewStageId: wait.reviewStageId };
}

const recoveryContextKeys = [
  "issueId", "taskId", "retryReason", "source", "wakeReason",
  "workspaceWaitIssueId", "workspaceReviewStageId", "workspaceWaiterId",
  "handoffReason", "handoffRequired", "handoffAttempt", "maxHandoffAttempts",
  "sourceRunId", "resumeFromRunId", "missingDisposition",
  "providerQuotaRetryNotBefore", "transientRetryNotBefore",
  "dispositionRepairAttempt", "dispositionRepairFingerprint", "legacyDispositionEpisode",
  "reviewPathRecoveryAttempt", "reviewPathConsumedRef", "interactionId", "approvalId",
  "clearReason", "monitorAttemptCount", "wakeCommentIds", "wakeCommentId", "commentId",
  "externalChatContinuation", "paperclipWake", "paperclipWorkspace",
  "strandedSucceededAttempt", "strandedSucceededMaxAttempts", "strandedSucceededSourceRunId",
] as const;

export const recoveryRunContextColumn = sql<Record<string, unknown> | null>`
  case when ${heartbeatRuns.contextSnapshot} is null then null else (
    select coalesce(jsonb_object_agg(field.key, case field.key
      when 'paperclipWake' then jsonb_build_object(
        'externalInteractionContinuation', field.value->'externalInteractionContinuation')
      when 'paperclipWorkspace' then jsonb_build_object('mode', field.value->'mode')
      else field.value end), '{}'::jsonb)
    from jsonb_each(case when jsonb_typeof(${heartbeatRuns.contextSnapshot}) = 'object'
      then ${heartbeatRuns.contextSnapshot} else '{}'::jsonb end) as field(key, value)
    where field.key in (${sql.join(recoveryContextKeys.map(key => sql`${key}`), sql`, `)})
  ) end
`;

// A run's profile weighs about 90 KB. Recovery asks a task's newest run thousands of times a minute and reads one word of it:
// which provider the run had (continuation-cause.ts).
export const recoveryRunProfileColumn = sql<{ nativeExecutionInput: { provider: { kind: unknown } } }>`jsonb_build_object('nativeExecutionInput',
  jsonb_build_object('provider', jsonb_build_object('kind', ${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider,kind}')))`;

export const recoveryRunVersionColumn = sql<string>`${heartbeatRuns}.xmin::text`;

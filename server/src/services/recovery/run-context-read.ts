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
  /* Fork: jsonb_each expands the whole snapshot, including unkept payloads, and spills to a temp file; list keys and read only kept values instead. */
  case when ${heartbeatRuns.contextSnapshot} is null then null else (
    select coalesce(jsonb_object_agg(filtered.key, case filtered.key
      when 'paperclipWake' then jsonb_build_object(
        'externalInteractionContinuation', filtered.value->'externalInteractionContinuation')
      when 'paperclipWorkspace' then jsonb_build_object('mode', filtered.value->'mode')
      else filtered.value end), '{}'::jsonb)
    from (
      select field.key, snapshot_value.value->field.key as value
      from jsonb_object_keys(case when jsonb_typeof(${heartbeatRuns.contextSnapshot}) = 'object'
        then ${heartbeatRuns.contextSnapshot} else '{}'::jsonb end) as field(key)
      cross join lateral (select ${heartbeatRuns.contextSnapshot} as value) snapshot_value
      where field.key in (${sql.join(recoveryContextKeys.map(key => sql`${key}`), sql`, `)})
    ) filtered
  ) end
`;

export const recoveryRunVersionColumn = sql<string>`${heartbeatRuns}.xmin::text`;

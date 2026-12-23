import { sql, Subquery } from "drizzle-orm";
import { chatConversations, chatEndpoints, heartbeatRuns } from "@paperclipai/db";
import { boundRunIssueIdSql } from "./run-task-binding.js";

/**
 * Match the cheap chat binding before evaluating publication lineage. Without
 * this fence PostgreSQL can read/decompress a run's context many times for the
 * origin predicates even when the run has no matching conversation at all.
 * This is a prefilter only: the caller still owns every publication check.
 */
export function chatRunMilestoneSource(since: Date) {
  const selectedFields = {
    id: heartbeatRuns.id,
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    status: heartbeatRuns.status,
    errorCode: heartbeatRuns.errorCode,
    updatedAt: heartbeatRuns.updatedAt,
    nativeIssueId: heartbeatRuns.nativeIssueId,
    issueId: heartbeatRuns.issueId,
    contextSnapshot: heartbeatRuns.contextSnapshot,
    resultJson: heartbeatRuns.resultJson,
  };
  return new Subquery(sql`
    with chat_milestone_runs as materialized (
      select ${heartbeatRuns.id}, ${heartbeatRuns.companyId},
        ${heartbeatRuns.agentId}, ${heartbeatRuns.status},
        ${heartbeatRuns.errorCode}, ${heartbeatRuns.updatedAt},
        ${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId},
        ${heartbeatRuns.contextSnapshot}, ${heartbeatRuns.resultJson}
      from ${heartbeatRuns}
      where ${heartbeatRuns.updatedAt} >= ${since.toISOString()}
        and exists (
          select 1 from ${chatConversations}
          where ${chatConversations.companyId} = ${heartbeatRuns.companyId}
            and ${chatConversations.issueId}::text = ${boundRunIssueIdSql()}
            and ${chatConversations.state} in ('active', 'waiting')
        )
    )
    select * from chat_milestone_runs
  `, selectedFields, "heartbeat_runs");
}

export type ChatRunMilestoneSourceScope = { companyId: string; issueId?: string };

/** Run states that can have a lifecycle milestone. */
export const CHAT_MILESTONE_RUN_STATUSES = [
  "queued", "running", "succeeded", "interrupted", "failed", "timed_out", "cancelled",
] as const;

/** Columns the milestone source derives once per run. They are read from the
 * source subquery, which keeps the `heartbeat_runs` alias. */
export const chatMilestoneRunColumns = {
  boundIssueId: sql<string | null>`"heartbeat_runs"."bound_issue_id"`,
  contextSource: sql<string | null>`"heartbeat_runs"."context_source"`,
  contextInteractionId: sql<string | null>`"heartbeat_runs"."context_interaction_id"`,
  contextSourceRunId: sql<string | null>`"heartbeat_runs"."context_source_run_id"`,
  contextCommentIds: sql<string[]>`"heartbeat_runs"."context_comment_ids"`,
};

const CANONICAL_UUID = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$";

/** The comments that woke a run, as uuids: `wakeCommentId`, `commentId`, and each
 * id `wakeCommentIds` holds for `?` (an object's keys, an array's string elements,
 * or the string itself). A comment id equals one of these texts only when the text
 * is its canonical form, so only canonical uuids are kept and matching them as
 * uuids gives the same rows as matching the texts, with an index. */
function contextCommentIdsSql() {
  return sql`array(
          select distinct candidate.id::uuid from (
            select matched.context ->> 'wakeCommentId' as id
            union all select matched.context ->> 'commentId'
            union all select ids.key from jsonb_object_keys(case jsonb_typeof(matched.context -> 'wakeCommentIds')
              when 'object' then matched.context -> 'wakeCommentIds' else '{}'::jsonb end) as ids(key)
            union all select ids.value #>> '{}' from jsonb_array_elements(case jsonb_typeof(matched.context -> 'wakeCommentIds')
              when 'array' then matched.context -> 'wakeCommentIds' else '[]'::jsonb end) as ids(value)
              where jsonb_typeof(ids.value) = 'string'
            union all select matched.context -> 'wakeCommentIds' #>> '{}'
              where jsonb_typeof(matched.context -> 'wakeCommentIds') = 'string'
          ) candidate
          where candidate.id ~ ${sql.raw(`'${CANONICAL_UUID}'`)}
        )`;
}

/**
 * The lifecycle milestone sweep's candidate set: the same fence as
 * chatRunMilestoneSource, narrowed to what the sweep's own joins require. A
 * run qualifies when it has a milestone state and its task has an open
 * conversation on an automatic endpoint assigned to the run's agent.
 *
 * The caller's company and task scope is applied inside the fence, so a
 * scoped sweep reads only that scope's runs. The context values the caller
 * filters on are extracted here from one decompressed copy per matching run
 * (`|| '{}'` copies an object unchanged; key lookups on any other JSON value
 * stay NULL), instead of each predicate decompressing `context_snapshot`
 * again for every joined conversation. Neither JSON document leaves the fence;
 * the caller reads `result_json` only for the joined rows that still need it.
 */
export function chatRunMilestoneSweepSource(since: Date, scope?: ChatRunMilestoneSourceScope) {
  const selectedFields = {
    id: heartbeatRuns.id,
    companyId: heartbeatRuns.companyId,
    agentId: heartbeatRuns.agentId,
    status: heartbeatRuns.status,
    errorCode: heartbeatRuns.errorCode,
    updatedAt: heartbeatRuns.updatedAt,
    nativeIssueId: heartbeatRuns.nativeIssueId,
    issueId: heartbeatRuns.issueId,
    boundIssueId: sql<string | null>`bound_issue_id`.as("bound_issue_id"),
    contextSource: sql<string | null>`context_source`.as("context_source"),
    contextInteractionId: sql<string | null>`context_interaction_id`.as("context_interaction_id"),
    contextSourceRunId: sql<string | null>`context_source_run_id`.as("context_source_run_id"),
    contextCommentIds: sql<string[]>`context_comment_ids`.as("context_comment_ids"),
  };
  // OFFSET 0 keeps each level from being flattened into the next, so the
  // binding and the context copy are computed once per run, not per reference.
  return new Subquery(sql`
    with chat_milestone_runs as materialized (
      select matched.id, matched.company_id, matched.agent_id, matched.status,
        matched.error_code, matched.updated_at, matched.native_issue_id, matched.issue_id,
        matched.bound_issue_id,
        matched.context ->> 'source' as context_source,
        matched.context ->> 'interactionId' as context_interaction_id,
        matched.context ->> 'sourceRunId' as context_source_run_id,
        ${contextCommentIdsSql()} as context_comment_ids
      from (
        select bound.*, bound.context_snapshot || '{}'::jsonb as context
        from (
          select ${heartbeatRuns.id}, ${heartbeatRuns.companyId},
            ${heartbeatRuns.agentId}, ${heartbeatRuns.status},
            ${heartbeatRuns.errorCode}, ${heartbeatRuns.updatedAt},
            ${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId},
            ${heartbeatRuns.contextSnapshot}, ${boundRunIssueIdSql()} as bound_issue_id
          from ${heartbeatRuns}
          where ${heartbeatRuns.updatedAt} >= ${since.toISOString()}
            and ${heartbeatRuns.status} in (${sql.join(CHAT_MILESTONE_RUN_STATUSES.map((status) => sql`${status}`), sql`, `)})
            ${scope ? sql`and ${heartbeatRuns.companyId} = ${scope.companyId}` : sql``}
          offset 0
        ) bound
        where exists (
          select 1 from ${chatConversations}
          inner join ${chatEndpoints}
            on ${chatEndpoints.companyId} = ${chatConversations.companyId}
            and ${chatEndpoints.id} = ${chatConversations.endpointId}
          where ${chatConversations.companyId} = bound.company_id
            and ${chatConversations.issueId}::text = bound.bound_issue_id
            and ${chatConversations.state} in ('active', 'waiting')
            and ${chatEndpoints.publicationMode} = 'automatic'
            and ${chatEndpoints.assignedAgentId} = bound.agent_id
        )
          ${scope?.issueId ? sql`and bound.bound_issue_id = ${scope.issueId}::uuid::text` : sql``}
        offset 0
      ) matched
    )
    select * from chat_milestone_runs
  `, selectedFields, "heartbeat_runs");
}

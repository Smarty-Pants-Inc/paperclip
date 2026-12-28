import { inArray, sql, Subquery, type SQLWrapper } from "drizzle-orm";
import { chatConversations, chatEndpoints, chatPublications, heartbeatRuns } from "@paperclipai/db";
import type { ChatRunMilestoneScope } from "./chat-run-milestone-notifications.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { allowsAutomaticRunPublicationForEndpoint } from "./chat-run-publication-policy.js";

export const chatRunMilestoneBoundIssueId = sql<string>`"heartbeat_runs"."bound_issue_id"::uuid`;
export const chatRunMilestoneConversationId = sql<string>`"heartbeat_runs"."conversation_id"`;
export const chatRunMilestoneEndpointId = sql<string>`"heartbeat_runs"."endpoint_id"`;
export const chatRunMilestoneAllowsAutomaticRunPublication = sql<boolean>`"heartbeat_runs"."allows_automatic_run_publication"`;

const hrBoundIssueIdExpr = sql`coalesce(hr.native_issue_id::text, hr.issue_id::text, case when jsonb_typeof(hr.context_snapshot->'issueId') = 'string' then nullif(btrim(hr.context_snapshot->>'issueId'), '') end, case when jsonb_typeof(hr.context_snapshot->'taskId') = 'string' then nullif(btrim(hr.context_snapshot->>'taskId'), '') end)`;

const milestoneRunSelectedFields = {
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

function automaticConversationCtes(scope?: ChatRunMilestoneScope) {
  const scopeCompanyFilter = scope
    ? sql`and c.company_id = ${scope.companyId}::uuid`
    : sql``;
  const scopeIssueFilter = scope?.issueId
    ? sql`and c.issue_id = ${scope.issueId}::uuid`
    : sql``;
  return sql`active_endpoint_issues as materialized (
      select distinct
        c.company_id,
        c.issue_id,
        c.endpoint_id
      from ${chatConversations} c
      where c.state in ('active', 'waiting')
        ${scopeCompanyFilter}
        ${scopeIssueFilter}
    ),
    active_conversations as materialized (
      select
        c.company_id,
        c.issue_id,
        c.id as conversation_id,
        c.endpoint_id,
        e.assigned_agent_id,
        ${allowsAutomaticRunPublicationForEndpoint("e")} as allows_automatic_run_publication
      from active_endpoint_issues aei
      inner join ${chatEndpoints} e
        on e.company_id = aei.company_id
        and e.id = aei.endpoint_id
        and e.publication_mode = 'automatic'
      inner join ${chatConversations} c
        on c.company_id = aei.company_id
        and c.issue_id = aei.issue_id
        and c.endpoint_id = aei.endpoint_id
        and c.state in ('active', 'waiting')
    )`;
}

export function chatRunAutomaticMilestoneSource(since: Date, scope?: ChatRunMilestoneScope) {
  const sinceIso = since.toISOString();
  return new Subquery(sql`
    with ${automaticConversationCtes(scope)},
    chat_milestone_runs as materialized (
      select hr.id, hr.company_id, hr.agent_id, hr.status,
        hr.error_code, hr.updated_at, hr.native_issue_id,
        hr.issue_id, hr.context_snapshot, hr.result_json,
        ac.issue_id as bound_issue_id,
        ac.conversation_id,
        ac.endpoint_id,
        ac.allows_automatic_run_publication
      from active_conversations ac
      inner join ${heartbeatRuns} hr
        on hr.company_id = ac.company_id
        and hr.agent_id = ac.assigned_agent_id
        and ${hrBoundIssueIdExpr} = ac.issue_id::text
        and ${hrBoundIssueIdExpr} is not null
        and hr.updated_at >= ${sinceIso}::timestamptz
    )
    select * from chat_milestone_runs
  `, milestoneRunSelectedFields, "heartbeat_runs");
}

export function chatRunMilestoneSource(since: Date, scope?: ChatRunMilestoneScope) {
  const sinceIso = since.toISOString();
  const scopeCompanyFilter = scope
    ? sql`and ${chatConversations.companyId} = ${scope.companyId}::uuid`
    : sql``;
  const scopeIssueFilter = scope?.issueId
    ? sql`and ${chatConversations.issueId} = ${scope.issueId}::uuid`
    : sql``;
  return new Subquery(sql`
    with active_issues as materialized (
      select distinct ${chatConversations.companyId} as company_id,
        ${chatConversations.issueId} as issue_id
      from ${chatConversations}
      where ${chatConversations.state} in ('active', 'waiting')
        ${scopeCompanyFilter}
        ${scopeIssueFilter}
    ),
    chat_milestone_runs as materialized (
      select hr.id, hr.company_id, hr.agent_id, hr.status,
        hr.error_code, hr.updated_at, hr.native_issue_id,
        hr.issue_id, hr.context_snapshot, hr.result_json,
        ai.issue_id as bound_issue_id
      from active_issues ai
      inner join ${heartbeatRuns} hr
        on hr.company_id = ai.company_id
        and ${hrBoundIssueIdExpr} = ai.issue_id::text
        and ${hrBoundIssueIdExpr} is not null
        and hr.updated_at >= ${sinceIso}::timestamptz
    )
    select * from chat_milestone_runs
  `, milestoneRunSelectedFields, "heartbeat_runs");
}

export type ChatRunMilestoneSourceScope = { companyId: string; issueId?: string };

export const OWNERSHIP_ATTENTION_CODES = [
  "native_execution_ownership_unverified",
  "native_adopted_runner_authentication_timeout",
] as const;

/** The early run filter and the final per-conversation check must agree. */
export function chatRunMilestoneKey(endpointId: SQLWrapper) {
  const milestoneFromStatus = sql<string>`case
    when ${heartbeatRuns.status} = 'queued' then 'queued'
    when ${heartbeatRuns.status} = 'running'
      and ${inArray(heartbeatRuns.errorCode, [...OWNERSHIP_ATTENTION_CODES])}
      then 'waiting_for_input'
    when ${heartbeatRuns.status} = 'running' then 'working'
    when ${heartbeatRuns.status} = 'succeeded' then 'completed'
    else 'failed'
  end`;
  return sql<string>`'run:' || ${heartbeatRuns.id}::text || ':' || ${milestoneFromStatus} || ':' || ${endpointId}::text`;
}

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
 * conversation on an automatic endpoint assigned to the run's agent that
 * still needs this milestone. Skip fully published runs before copying context.
 *
 * The caller's company and task scope is applied inside the fence, so a
 * scoped sweep reads only that scope's runs. The context values the caller
 * filters on are extracted here from one decompressed copy per matching run
 * (`|| '{}'` copies an object unchanged; key lookups on any other JSON value
 * stay NULL), instead of each predicate decompressing `context_snapshot`
 * again for every joined conversation. Neither JSON document leaves the fence;
 * the caller reads `result_json` only for the joined rows that still need it.
 */
export function chatRunMilestoneSweepSource(since: Date, scope?: ChatRunMilestoneSourceScope, includeConversations = false) {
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
  // The open automatic conversations drive the read and runs join them on
  // upstream's (company, bound task, updated_at) expression index, as
  // chatRunMilestoneSource does; one conversation row per (company, task, agent)
  // keeps one row per run, as the former EXISTS fence did.
  // PostgreSQL takes company and agent for independent, so it expects very few
  // runs per agent and would walk all runs of the agent once for each chat.
  // Compared as text, the agent cannot choose the index; the task does.
  const sameAgent = sql`${heartbeatRuns.agentId}::text = open_chat.agent_id::text`; // Fork: compared as text on purpose
  // Fork: a run brings its chats along. Joining them to the runs a second time
  // compared every chat with every run whose news is not published. The three
  // lists come from the same rows in the same order.
  const chatLists = includeConversations ? sql`,
              array_agg(conversation_id) as chat_ids, array_agg(endpoint_id) as chat_endpoint_ids,
              array_agg(allows_automatic_run_publication) as chat_allows` : sql``;
  const chatListsOf = (alias: string) => includeConversations
    ? sql.raw(`, ${alias}.chat_ids, ${alias}.chat_endpoint_ids, ${alias}.chat_allows`) : sql``;
  return new Subquery(sql`
    with ${automaticConversationCtes(scope)},
    chat_milestone_runs as materialized (
      select matched.id, matched.company_id, matched.agent_id, matched.status,
        matched.error_code, matched.updated_at, matched.native_issue_id, matched.issue_id,
        matched.bound_issue_id,
        matched.context ->> 'source' as context_source,
        matched.context ->> 'interactionId' as context_interaction_id,
        matched.context ->> 'sourceRunId' as context_source_run_id,
        ${contextCommentIdsSql()} as context_comment_ids${chatListsOf("matched")}
      from (
        select bound.*, bound.context_snapshot || '{}'::jsonb as context
        from (
          select ${heartbeatRuns.id}, ${heartbeatRuns.companyId},
            ${heartbeatRuns.agentId}, ${heartbeatRuns.status},
            ${heartbeatRuns.errorCode}, ${heartbeatRuns.updatedAt},
            ${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId},
            ${heartbeatRuns.contextSnapshot}, open_chat.issue_id::text as bound_issue_id${chatListsOf("open_chat")}
          from (
            select company_id, issue_id, assigned_agent_id as agent_id,
              array_agg(distinct endpoint_id) as endpoint_ids${chatLists}
            from active_conversations
            where assigned_agent_id is not null
            group by company_id, issue_id, assigned_agent_id
          ) open_chat
          inner join ${heartbeatRuns}
            on ${heartbeatRuns.companyId} = open_chat.company_id
            and ${boundRunIssueIdSql()} = open_chat.issue_id::text
            and ${boundRunIssueIdSql()} is not null
            and ${sameAgent}
          where ${heartbeatRuns.updatedAt} >= ${since.toISOString()}::timestamptz
            and ${heartbeatRuns.status} in (${sql.join(CHAT_MILESTONE_RUN_STATUSES.map((status) => sql`${status}`), sql`, `)})
            and exists (
              select 1 from unnest(open_chat.endpoint_ids) as destination(id)
              where not exists (
                select 1 from ${chatPublications}
                where ${chatPublications.companyId} = ${heartbeatRuns.companyId}
                  and ${chatPublications.endpointId} = destination.id
                  and ${chatPublications.idempotencyKey} = ${chatRunMilestoneKey(sql`destination.id`)}
              )
            )
          offset 0
        ) bound
        offset 0
      ) matched
    )
    ${includeConversations ? sql`
      select m.*, ac.conversation_id, ac.endpoint_id, ac.allows_automatic_run_publication
      from chat_milestone_runs m
      cross join lateral unnest(m.chat_ids, m.chat_endpoint_ids, m.chat_allows)
        as ac(conversation_id, endpoint_id, allows_automatic_run_publication)
    ` : sql`select * from chat_milestone_runs`}
  `, selectedFields, "heartbeat_runs");
}

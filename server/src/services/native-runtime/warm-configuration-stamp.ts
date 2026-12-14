import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { ORPHANED_SANDBOX_RECOVERY_KEY, SANDBOX_STOP_AND_RETAIN_KEY } from "../sandbox-stop-and-retain.js";
import { NATIVE_WORKSPACE_EXPORT_RESUME_KEY } from "./native-workspace-export-resume.js";

/**
 * Per-message freshness of a conversation's open warm session (#22134).
 *
 * A live reply skips preparation, so it must prove that nothing preparation
 * reads has changed since the run that prepared the open session was admitted.
 * Change-time notifications cannot prove that: they are hints, the held-turn
 * target lookup only finds running consumers, and observers end with their
 * execution (held-native-turn.ts). This stamp is a durable read instead: one
 * constant-size statement over committed rows, so it also holds across server
 * processes, lost notifications and writers that never notify.
 *
 * Contract: read it at EVERY run's admission, before any configuration read,
 * and keep the prepared run's value on the warm entry. A later message may take
 * the live path only when its own admission stamp equals the entry's. A change
 * committed during preparation therefore sends the next message to the full
 * path, which re-checks everything and stamps again. Content parts can repeat an
 * earlier value (A, then B during preparation, then A again), so the caller keeps
 * a stamp on the entry only when a read at the configuration fence (after
 * preparation) equals the admission read AND agrees with the values preparation
 * actually resolved (`preparedIssue`); otherwise the entry gets no stamp and the
 * next message takes the full path. The same read also applies
 * cheap gates (chat still open with this agent, agent invokable, the reused
 * lease still active): a failed gate makes the stamp null, which never matches.
 *
 * Each part names what it covers. Timestamps and per-run columns are left out on
 * purpose: they move on every message (a comment bumps issues.updated_at, a run
 * bumps agents.status), and a part that always moves would disable live replies.
 */
const STAMP_SCHEMA = "native-configuration-stamp.v1";

export type NativeConfigurationStampScope = {
  companyId: string;
  agentId: string;
  issueId: string;
  /** The environment lease a live reply would reuse; when given, it must still be this agent's running warm lease. */
  leaseId?: string;
  /** The run that last used the warm entry; when given, the saved task session must name it as its last run. */
  priorRunId?: string;
  /** At the configuration fence: the issue values preparation resolved (as read, camelCase). Each given
   * key must still equal the saved column, so A, then B prepared, then A again cannot keep a stamp. */
  preparedIssue?: Partial<Record<PreparedIssueKey, unknown>>;
};

// The issue columns the stamp covers, with their SQL type for an exact comparison.
const PREPARED_ISSUE_COLUMNS = {
  assigneeAdapterOverrides: ["assignee_adapter_overrides", "jsonb"],
  executionWorkspaceSettings: ["execution_workspace_settings", "jsonb"],
  executionPolicy: ["execution_policy", "jsonb"],
  workspaceSelection: ["workspace_selection", "jsonb"],
  executionWorkspacePreference: ["execution_workspace_preference", "text"],
  executionWorkspaceId: ["execution_workspace_id", "text"],
  projectId: ["project_id", "text"],
  projectWorkspaceId: ["project_workspace_id", "text"],
  assigneeAgentId: ["assignee_agent_id", "text"],
  conversationAgentId: ["conversation_agent_id", "text"],
  conversationUserId: ["conversation_user_id", "text"],
  conversationSessionGeneration: ["conversation_session_generation", "integer"],
  responsibleUserId: ["responsible_user_id", "text"],
  workMode: ["work_mode", "text"],
  originKind: ["origin_kind", "text"],
  originId: ["origin_id", "text"],
  originRunId: ["origin_run_id", "text"],
} as const;
export type PreparedIssueKey = keyof typeof PREPARED_ISSUE_COLUMNS;

function preparedIssueMatches(prepared: NativeConfigurationStampScope["preparedIssue"]) {
  const checks = Object.entries(prepared ?? {}).flatMap(([key, value]) => {
    if (value === undefined || !Object.hasOwn(PREPARED_ISSUE_COLUMNS, key)) return [];
    const [column, kind] = PREPARED_ISSUE_COLUMNS[key as PreparedIssueKey];
    const saved = sql.raw(`i.${column}`);
    if (value === null) return [sql`${saved} is null`];
    if (kind === "jsonb") return [sql`${saved} = ${JSON.stringify(value)}::jsonb`];
    if (kind === "integer") return [sql`${saved} = ${Number(value)}::integer`];
    return [sql`${saved}::text = ${String(value)}`];
  });
  return checks.length ? sql`exists(select 1 from issue i where ${sql.join(checks, sql` and `)})` : sql`true`;
}

export const NATIVE_CONFIGURATION_STAMP_PARTS = [
  "agentRuntime", "issue", "project", "routine", "environments", "instanceSettings", "secrets",
  "aiConnections", "observability", "instructions", "contentDeletions", "taskSession", "attachments", "externalSecrets",
] as const;
export type NativeConfigurationStampPart = typeof NATIVE_CONFIGURATION_STAMP_PARTS[number];

/** Gates that, when false, refuse a live reply outright (the stamp is null). */
export const NATIVE_CONFIGURATION_STAMP_GATES = ["conversationOpen", "agentInvokable", "leaseLive", "sessionOwned", "preparedIssue"] as const;
export type NativeConfigurationStampGate = typeof NATIVE_CONFIGURATION_STAMP_GATES[number];

export type NativeConfigurationStamp = {
  /** Null when a gate failed: take the full path. */
  stamp: string | null;
  parts: Record<NativeConfigurationStampPart, string>;
  failedGates: NativeConfigurationStampGate[];
};

// Same set as INVOKABLE_AGENT_STATUSES (packages/shared/src/agent-eligibility.ts:70).
// Invokability's org-chain walk, pauses and the daily limit are checked where the
// run is created and claimed (agent-conversations.ts:734-748, heartbeat/queue.ts:2911),
// which a live reply still passes through; this is only the cheap re-read.
const INVOKABLE_STATUSES = ["active", "idle", "running", "error"];

function partsQuery(scope: NativeConfigurationStampScope) {
  const { companyId, agentId, issueId } = scope;
  return sql`
    with issue as (
      select * from issues where id = ${issueId} and company_id = ${companyId}
    ), issue_projects as (
      select project_id as id from issue where project_id is not null
      union select pw.project_id from project_workspaces pw join issue i on pw.id = i.project_workspace_id
        where pw.company_id = ${companyId}
    )
    select
      -- Trigger-maintained agent runtime revision (migrations 0347, 0348, 0354-0356, 0378):
      -- the agent's adapter and runtime config (model, adapter env, instruction paths,
      -- selected skills, AI connection binding, default environment), instruction and
      -- agent-file saves, skill content, versions, policies and sources, connectors and
      -- their secrets and vaults, default-environment config and its plugin.
      -- max(), not "order by id desc": an ordered id::text output column sorts as text.
      coalesce((select max(id) from resource_lifecycle_events
        where company_id = ${companyId} and resource_type = 'agent_runtime' and resource_id = ${agentId})::text, 'none') as "agentRuntime",
      -- This conversation's own settings: the chat's model and effort override,
      -- workspace and environment choice, policy, session generation (a reset),
      -- assignee and the responsible person whose secrets resolve.
      coalesce((select md5(jsonb_build_array(assignee_adapter_overrides, execution_workspace_settings, execution_policy,
        workspace_selection, execution_workspace_preference, execution_workspace_id, project_id, project_workspace_id,
        assignee_agent_id, conversation_agent_id, conversation_user_id, conversation_session_generation,
        responsible_user_id, work_mode, origin_kind, origin_id, origin_run_id)::text) from issue), 'none') as "issue",
      -- Project env, project environment, workspace policy and workspace sources.
      (select md5(coalesce(string_agg(jsonb_build_array(p.id, p.env, p.environment_id, p.execution_workspace_policy,
          p.git_authorization_grant_id, p.status, p.archived_at,
          (select jsonb_agg(to_jsonb(pw) - array['created_at', 'updated_at'] order by pw.id)
            from project_workspaces pw where pw.project_id = p.id and pw.company_id = ${companyId}))::text, ',' order by p.id), ''))
        from projects p where p.company_id = ${companyId} and p.id in (select id from issue_projects)) as "project",
      -- Routine env of a routine-started conversation.
      (select md5(coalesce(string_agg(r.env::text, ',' order by r.id), '')) from routines r join issue i
        on i.origin_kind = 'routine_execution' and r.id::text = i.origin_id where r.company_id = ${companyId}) as "routine",
      -- Every environment's config, driver and env vars. Environments are instance-wide
      -- and few; selection can move between them on any agent, project, issue or
      -- instance setting, so all of them are covered rather than re-deriving selection.
      (select md5(coalesce(string_agg(jsonb_build_array(e.id, e.driver, e.status, e.config, e.env_vars)::text, ',' order by e.id), ''))
        from environments e) as "environments",
      -- Execution mode, managed sandboxes, isolated workspaces, default environment.
      (select md5(coalesce(string_agg(jsonb_build_array(s.id, s.default_environment_id, s.general, s.experimental)::text, ',' order by s.id), ''))
        from instance_settings s) as "instanceSettings",
      -- Company secrets (rotation moves latest_version), their versions and bindings,
      -- and vault configuration. last_resolved_at and health columns are excluded.
      md5(jsonb_build_array(
        (select md5(coalesce(string_agg(jsonb_build_array(s.id, s.key, s.scope, s.status, s.provider, s.managed_mode,
            s.external_ref, s.provider_config_id, s.provider_metadata, s.latest_version, s.ai_session_epoch, s.deleted_at,
            s.owner_user_id, s.owner_agent_id, s.owner_project_id, s.owner_plugin_id)::text, ',' order by s.id), ''))
          from company_secrets s where s.company_id = ${companyId}),
        (select md5(coalesce(string_agg(jsonb_build_array(v.id, v.version, v.status, v.provider_version_ref, v.revoked_at)::text,
            ',' order by v.id), ''))
          from company_secret_versions v join company_secrets s on s.id = v.secret_id where s.company_id = ${companyId}),
        (select md5(coalesce(string_agg((to_jsonb(b) - array['created_at', 'updated_at'])::text, ',' order by b.id), ''))
          from company_secret_bindings b where b.company_id = ${companyId}),
        (select md5(coalesce(string_agg(jsonb_build_array(c.id, c.provider, c.status, c.config, c.is_default, c.disabled_at)::text,
            ',' order by c.id), ''))
          from company_secret_provider_configs c where c.company_id = ${companyId})
      )::text) as "secrets",
      -- Managed AI: who pays and which account or pool serves the model.
      md5(jsonb_build_array(
        (select md5(coalesce(string_agg((to_jsonb(d) - array['updated_at'])::text, ',' order by d.id), ''))
          from ai_connection_defaults d where d.company_id = ${companyId}),
        (select md5(coalesce(string_agg((to_jsonb(d) - array['updated_at'])::text, ',' order by d.id), ''))
          from ai_provider_defaults d where d.company_id = ${companyId}),
        (select md5(coalesce(string_agg(jsonb_build_array(p.id, p.plugin_key, p.config, p.revision)::text, ',' order by p.id), ''))
          from ai_connection_pools p where p.company_id = ${companyId}),
        (select md5(coalesce(string_agg(to_jsonb(c)::text, ',' order by c.id), ''))
          from ai_subscription_connections c where c.company_id = ${companyId})
      )::text) as "aiConnections",
      (select md5(coalesce(string_agg((to_jsonb(o) - array['last_test', 'created_at', 'updated_at'])::text, ','), ''))
        from company_observability o where o.company_id = ${companyId}) as "observability",
      -- Managed instruction heads (also covered by the runtime revision's activity hook).
      (select md5(coalesce(string_agg(h.entry_file || ':' || h.revision_id, ',' order by h.entry_file), ''))
        from agent_instruction_heads h where h.company_id = ${companyId} and h.agent_id = ${agentId}) as "instructions",
      -- A deleted run's content must never reach the next turn (session-preparation.ts:286-290):
      -- the request, and again its completion, which marks the runs and forgets their sessions.
      (select md5(coalesce(string_agg(d.id::text || ':' || d.status || ':' || coalesce(d.completed_at::text, ''), ',' order by d.id), ''))
        from issue_connection_content_deletions d where d.company_id = ${companyId} and d.issue_id = ${issueId}) as "contentDeletions",
      -- The saved task session's identity. Every reset deletes the row (run-state.ts:1780,
      -- agent-configuration.ts:194, run-session-reset.ts:23); a replacement session published
      -- on the same row changes its sessionId (native-task-session-publication.ts:145-149).
      -- The per-run columns (last run, goal source, display id) are excluded.
      coalesce((select string_agg(t.id::text || ':' || t.adapter_type || ':' || coalesce(t.session_params_json->>'sessionId', ''),
          ',' order by t.id) from agent_task_sessions t
        where t.company_id = ${companyId} and t.agent_id = ${agentId} and t.task_key = ${issueId}), 'none') as "taskSession",
      -- A new attachment must be staged into the workspace by the full path.
      (select count(*)::text || ':' || coalesce(max(a.created_at)::text, '') from issue_attachments a
        where a.company_id = ${companyId} and a.issue_id = ${issueId}) as "attachments",
      -- An externally managed secret value can change upstream with no write here.
      exists(select 1 from company_secrets s where s.company_id = ${companyId} and s.deleted_at is null
        and s.managed_mode <> 'paperclip_managed') as "externalSecrets",
      -- Gates. The chat is still open with this agent (not closed or handed over).
      exists(select 1 from issue i where i.assignee_agent_id = ${agentId} and i.conversation_agent_id = ${agentId}
        and i.conversation_state in ('active', 'waiting') and i.status not in ('done', 'cancelled')) as "conversationOpen",
      exists(select 1 from agents a where a.id = ${agentId} and a.company_id = ${companyId}
        and a.status in (${sql.join(INVOKABLE_STATUSES.map(status => sql`${status}`), sql`, `)})) as "agentInvokable",
      ${scope.leaseId === undefined ? sql`true` : sql`exists(select 1 from environment_leases l
        where l.id = ${scope.leaseId} and l.company_id = ${companyId} and l.metadata->>'agentId' = ${agentId}
          -- Exactly the tuple a run leaves on a sandbox it keeps running for reuse
          -- (environment-runtime.ts:4886-4901, environments.ts:1816-1823). Never an
          -- active lease (another run holds it), a failed cleanup, or a stopped, parked,
          -- export-resuming or orphaned sandbox, or one whose cleanup is in flight.
          and l.status = 'retained' and l.cleanup_status = 'success' and l.lease_policy = 'reuse_by_environment'
          and l.released_at is null
          and not jsonb_exists_any(coalesce(l.metadata, '{}'::jsonb), array[${SANDBOX_STOP_AND_RETAIN_KEY},
            ${NATIVE_WORKSPACE_EXPORT_RESUME_KEY}, ${ORPHANED_SANDBOX_RECOVERY_KEY}]::text[])
          and coalesce(l.metadata->>'pendingCleanupInFlight', 'false') <> 'true'
          -- The stored deadline, unless the provider attests a renewal for the row's own run
          -- (providerRenewsLeaseForRun, environment-run-orchestrator.ts:251-255): Boat's TTL
          -- refreshes are not written back to expires_at.
          and (l.expires_at is null or l.expires_at > now()
            or (l.metadata->'runLeaseRenewal'->>'runId' = l.heartbeat_run_id::text
              and jsonb_typeof(l.metadata->'runLeaseRenewal'->'until') = 'number'
              and (l.metadata->'runLeaseRenewal'->>'until')::numeric > extract(epoch from clock_timestamp()) * 1000)))`} as "leaseLive",
      -- No other run has published this conversation's session since the warm entry's run.
      ${scope.priorRunId === undefined ? sql`true` : sql`exists(select 1 from agent_task_sessions t
        where t.company_id = ${companyId} and t.agent_id = ${agentId} and t.task_key = ${issueId}
          and t.last_run_id = ${scope.priorRunId})`} as "sessionOwned",
      ${preparedIssueMatches(scope.preparedIssue)} as "preparedIssue"
  `;
}

/** Durable per-message freshness parts and gates, for comparison and for naming what changed. */
export async function readNativeConfigurationStampParts(db: Db, scope: NativeConfigurationStampScope): Promise<NativeConfigurationStamp> {
  const rows = await db.execute(partsQuery(scope)) as unknown as Array<Record<string, unknown>>;
  const row = rows[0] ?? {};
  const parts = Object.fromEntries(NATIVE_CONFIGURATION_STAMP_PARTS.map(part => [part, String(row[part] ?? "none")])) as
    Record<NativeConfigurationStampPart, string>;
  // Until a provider version check is this cheap, a company whose secret values
  // live outside Paperclip never matches: every message takes the full path,
  // which resolves its secrets fresh, as it does today.
  if (row.externalSecrets === true) parts.externalSecrets = `unverifiable:${randomUUID()}`;
  const failedGates = NATIVE_CONFIGURATION_STAMP_GATES.filter(gate => row[gate] !== true);
  const stamp = failedGates.length ? null : `${STAMP_SCHEMA}:${NATIVE_CONFIGURATION_STAMP_PARTS.map(part => parts[part]).join("|")}`;
  return { stamp, parts, failedGates };
}

/** The value a warm entry keeps and a live reply compares. Null: a gate failed, never live. */
export async function readNativeConfigurationStamp(db: Db, scope: NativeConfigurationStampScope): Promise<string | null> {
  return (await readNativeConfigurationStampParts(db, scope)).stamp;
}

/** Names of the parts that differ, for the full-path reason a live reply logs. */
export function changedNativeConfigurationStampParts(before: string, after: string): NativeConfigurationStampPart[] {
  const prefix = `${STAMP_SCHEMA}:`;
  if (!before.startsWith(prefix) || !after.startsWith(prefix)) return [...NATIVE_CONFIGURATION_STAMP_PARTS];
  const a = before.slice(prefix.length).split("|"), b = after.slice(prefix.length).split("|");
  return NATIVE_CONFIGURATION_STAMP_PARTS.filter((_, index) => a[index] !== b[index]);
}

import { agents } from "@paperclipai/db";
import { sql, type SQL, type SQLWrapper } from "drizzle-orm";

/** What marks a raw trace that the agent's own setting asked for, not a person. */
export function agentTraceRequest(agentId: string) {
  return {
    providerTraceRequestedBy: `agent:${agentId}:debug-setting`,
    providerTraceRequestSource: "agent_debug_setting",
  };
}

/**
 * The raw trace that a person asked for on this run, as fields for the saved message that the run gives back. The next
 * run gets it in that person's name. A saved message has no run yet, so the run that takes it records the request.
 */
export function personTraceRequest(context: unknown): Record<string, unknown> {
  const { debug, providerTraceRequestedBy: by, providerTraceRequestSource: source } = (context ?? {}) as Record<string, unknown>;
  if ((debug as Record<string, unknown> | null | undefined)?.providerTrace !== "raw" || source === "agent_debug_setting" ||
      typeof by !== "string" || !by.trim()) return {};
  return { debug: { providerTrace: "raw" }, providerTraceRequestedBy: by, providerTraceRequestSource: "deferred_user" };
}

/**
 * A run's context, with the raw trace that its agent's setting asks for or without the one it no longer asks for.
 * A trace that a person asked for stays as it is. This is an expression for the statement that writes the run, so
 * the setting is the one saved at that moment and not an earlier copy. Where `unless` holds, nothing changes.
 */
export function contextWithAgentTraceSetting(context: SQLWrapper, agentId: string,
  agentRow: { id: SQLWrapper | string; companyId: SQLWrapper | string }, unless: SQL = sql`false`) {
  return sql`(select case
    when ${unless} then ctx
    when ctx #>> '{debug,providerTrace}' = 'raw'
      and ctx->>'providerTraceRequestSource' is distinct from 'agent_debug_setting' then ctx
    when exists (
      select 1 from ${agents}
      where ${agents.id} = ${agentRow.id} and ${agents.companyId} = ${agentRow.companyId}
        and ${agents.runtimeConfig} #>> '{debug,providerTrace}' = 'raw'
    ) then coalesce(ctx, '{}'::jsonb) || ${JSON.stringify(agentTraceRequest(agentId))}::jsonb || jsonb_build_object('debug',
      (case when jsonb_typeof(ctx->'debug') = 'object' then ctx->'debug' else '{}'::jsonb end)
        || '{"providerTrace":"raw"}'::jsonb)
    when ctx->>'providerTraceRequestSource' = 'agent_debug_setting'
      then (ctx #- '{debug,providerTrace}') - 'providerTraceRequestSource' - 'providerTraceRequestedBy'
    else ctx end
    from (values (${context})) as claim(ctx))`;
}

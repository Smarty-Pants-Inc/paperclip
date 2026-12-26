import { activityLog, agents, type Db } from "@paperclipai/db";
import { and, eq, sql, type SQL, type SQLWrapper } from "drizzle-orm";

/** What marks a raw trace that the agent's own setting asked for, not a person. */
export function agentTraceRequest(agentId: string) {
  return {
    providerTraceRequestedBy: `agent:${agentId}:debug-setting`,
    providerTraceRequestSource: "agent_debug_setting",
  };
}

// That name alone tells the setting's request from a person's. The source does not: servers up to fe17c7e7 could save a
// person's name beside the setting's source, and such a request can still wait when this server starts.
const SETTING_NAME = "^agent:[0-9a-f-]{36}:debug-setting$";

/** The person who asked for this context's raw trace, or null when the agent's setting did, or nobody. */
export function traceRequester(context: Record<string, unknown>): string | null {
  const by = context.providerTraceRequestedBy;
  return (context.debug as { providerTrace?: unknown } | null | undefined)?.providerTrace === "raw" &&
    typeof by === "string" && by.trim() && !new RegExp(SETTING_NAME).test(by) ? by : null;
}

/** Whether the activity already names this run's trace request. */
export async function traceReported(db: Pick<Db, "select">, run: { id: string; companyId: string }) {
  return (await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, run.companyId),
    eq(activityLog.runId, run.id), eq(activityLog.action, "provider_trace.capture_requested"))).limit(1)).length > 0;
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
    when ctx #>> '{debug,providerTrace}' = 'raw' and ctx->>'providerTraceRequestedBy' !~ ${SETTING_NAME} then ctx
    when exists (
      select 1 from ${agents}
      where ${agents.id} = ${agentRow.id} and ${agents.companyId} = ${agentRow.companyId}
        and ${agents.runtimeConfig} #>> '{debug,providerTrace}' = 'raw'
    ) then coalesce(ctx, '{}'::jsonb) || ${JSON.stringify(agentTraceRequest(agentId))}::jsonb || jsonb_build_object('debug',
      (case when jsonb_typeof(ctx->'debug') = 'object' then ctx->'debug' else '{}'::jsonb end)
        || '{"providerTrace":"raw"}'::jsonb)
    when ctx->>'providerTraceRequestedBy' ~ ${SETTING_NAME}
      then (ctx #- '{debug,providerTrace}') - 'providerTraceRequestSource' - 'providerTraceRequestedBy'
    else ctx end
    from (values (${context})) as claim(ctx))`;
}

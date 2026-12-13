import { sql } from "drizzle-orm";
import { heartbeatRuns } from "@paperclipai/db";
import type { RunModel, RunReasoningEffort } from "@paperclipai/shared";

const savedModel = sql`${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider,model}'`;
const savedModelName = sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,provider,model}'`;

const reportedModel = sql`${heartbeatRuns.runnerProfileJson} #> '{providerResponseModel,name}'`;
const reportedModelName = sql`${heartbeatRuns.runnerProfileJson} #>> '{providerResponseModel,name}'`;

/**
 * The ingestion owner saves only response-origin Pi reports on this run.
 * Prefer the latest report, otherwise retain the immutable launch selection.
 * Both are scalar JSON reads: polling never scans the event history or reads
 * the agent's editable configuration. Old runs without a report stay launch-only.
 */
export const runModelColumn = sql<RunModel | null>`case
  when jsonb_typeof(${reportedModel}) = 'string' and ${reportedModelName} ~ '[^[:space:]]'
    then jsonb_build_object('name', ${reportedModelName}, 'source', 'provider')
  when jsonb_typeof(${savedModel}) = 'string' and ${savedModelName} ~ '[^[:space:]]'
    then jsonb_build_object('name', ${savedModelName}, 'source', 'launch')
  else null end`.as("runModel");

/** The effort labels a provider measurement may report. */
export const REASONING_EFFORT_LABELS = ["none", "off", "minimal", "low", "medium", "high", "xhigh", "max"] as const;
const effortLabels = sql.raw(REASONING_EFFORT_LABELS.map(label => `'${label}'`).join(", "));

/** The level the run was launched with, after task overrides, under the provider's own key. */
const appliedEffort = sql`case
  when jsonb_typeof(x.lp -> 'piRpcThinkingLevel') = 'string' then x.lp ->> 'piRpcThinkingLevel'
  when jsonb_typeof(x.lp -> 'reasoningEffort') = 'string' then x.lp ->> 'reasoningEffort'
  when jsonb_typeof(x.lp -> 'piThinkingLevel') = 'string' then x.lp ->> 'piThinkingLevel'
  when jsonb_typeof(x.lp -> 'claudeEffort') = 'string' then x.lp ->> 'claudeEffort'
  when jsonb_typeof(x.lp -> 'grokEffort') = 'string' then x.lp ->> 'grokEffort'
  else null end`;
const servedEffort = sql`case
  when jsonb_typeof(x.r -> 'served') = 'string' and x.r ->> 'served' in (${effortLabels}) then x.r -> 'served'
  when jsonb_typeof(x.r -> 'served') = 'number' and x.r ->> 'served' ~ '^[1-9][0-9]{0,15}$' then x.r -> 'served'
  else null end`;
const configuredEffort = sql`case
  when jsonb_typeof(x.r -> 'configured') = 'string' and x.r ->> 'configured' in (${effortLabels})
    then x.r ->> 'configured'
  else null end`;

/**
 * Served effort is only the provider's own measurement, saved per run by the
 * ingestion owner from a runner usage report. Until a runner sends one, and
 * on any run without one, it reads `served: null, source: "unknown"`: the
 * launch level is shown apart as `applied`, never as served, and nothing is
 * carried over from another run. Runs with neither a saved launch provider
 * nor a report read null. The run profile can be large, so it is read twice
 * per row (OFFSET 0 keeps those two reads from being inlined again).
 */
export const runReasoningEffortColumn = sql<RunReasoningEffort | null>`(select case
  when jsonb_typeof(e.lp) is distinct from 'object' and e.served is null then null
  else jsonb_build_object('applied', e.applied, 'served', e.served,
    'configured', case when e.served is null then null else e.configured end,
    'source', case when e.served is null then 'unknown' else 'provider' end) end
  from (select x.lp, ${appliedEffort} as applied, ${servedEffort} as served, ${configuredEffort} as configured
    from (select ${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider}' as lp,
      ${heartbeatRuns.runnerProfileJson} -> 'providerReasoningEffort' as r offset 0) x offset 0) e)`.as("runReasoningEffort");

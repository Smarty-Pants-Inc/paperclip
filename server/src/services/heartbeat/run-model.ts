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

const launchProvider = sql`(${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,provider}')`;
/** The level the run was launched with, after task overrides, under the provider's own key. */
const appliedEffort = sql`case
  when jsonb_typeof(${launchProvider} -> 'piRpcThinkingLevel') = 'string' then ${launchProvider} ->> 'piRpcThinkingLevel'
  when jsonb_typeof(${launchProvider} -> 'reasoningEffort') = 'string' then ${launchProvider} ->> 'reasoningEffort'
  when jsonb_typeof(${launchProvider} -> 'piThinkingLevel') = 'string' then ${launchProvider} ->> 'piThinkingLevel'
  when jsonb_typeof(${launchProvider} -> 'claudeEffort') = 'string' then ${launchProvider} ->> 'claudeEffort'
  when jsonb_typeof(${launchProvider} -> 'grokEffort') = 'string' then ${launchProvider} ->> 'grokEffort'
  else null end`;
const report = sql`(${heartbeatRuns.runnerProfileJson} -> 'providerReasoningEffort')`;
const servedEffort = sql`case
  when jsonb_typeof(${report} -> 'served') = 'string' and ${report} ->> 'served' in (${effortLabels}) then ${report} -> 'served'
  when jsonb_typeof(${report} -> 'served') = 'number' and ${report} ->> 'served' ~ '^[1-9][0-9]{0,15}$' then ${report} -> 'served'
  else null end`;
const configuredEffort = sql`case
  when jsonb_typeof(${report} -> 'configured') = 'string' and ${report} ->> 'configured' in (${effortLabels})
    then ${report} ->> 'configured'
  else null end`;

/**
 * Served effort is only the provider's own measurement, saved per run by the
 * ingestion owner from a runner usage report. A run without one reads
 * `served: null, source: "unknown"`: the launch level is shown apart as
 * `applied`, never as served, and nothing is carried over from another run.
 * Runs with neither a saved launch provider nor a report read null.
 */
export const runReasoningEffortColumn = sql<RunReasoningEffort | null>`case
  when jsonb_typeof(${launchProvider}) is distinct from 'object' and (${servedEffort}) is null then null
  else jsonb_build_object('applied', ${appliedEffort}, 'served', ${servedEffort},
    'configured', case when (${servedEffort}) is null then null else ${configuredEffort} end,
    'source', case when (${servedEffort}) is null then 'unknown' else 'provider' end) end`.as("runReasoningEffort");

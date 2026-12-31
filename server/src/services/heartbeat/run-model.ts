import { sql, type SQL } from "drizzle-orm";
import { agents, heartbeatRuns, issues } from "@paperclipai/db";
import type { ModelMaker } from "./run-slot-settings.js";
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

/** For slot admission, with the run's agent and (if any) task joined. Use the same evidence as the live run card.
 * Until launch, only the task's actual assignee gets its overrides (heartbeat.ts). A Pi provider prefix does not
 * change a model's maker. Only fall back to a harness with a known default when no model was selected. */
export function runModelMakerSql() {
  const r = heartbeatRuns, a = agents, i = issues;
  const task = sql`case when ${i.assigneeAgentId} = ${r.agentId} then ${i.assigneeAdapterOverrides}->'adapterConfig' end`;
  const provider = sql`coalesce((${task})->>'provider', ${a.adapterConfig}->>'provider', 'codex')`;
  const acpx = sql`coalesce((${task})->>'acpxAgent', ${a.adapterConfig}->>'acpxAgent', 'claude')`;
  // The card's two paths, read just once each for the whole running set under the admission lock.
  const recorded = sql`(select case
    when jsonb_typeof(reported) = 'string' and reported #>> '{}' ~ '[^[:space:]]' then reported #>> '{}'
    when jsonb_typeof(saved) = 'string' and saved #>> '{}' ~ '[^[:space:]]' then saved #>> '{}' end
    from (select ${reportedModel} as reported, ${savedModel} as saved offset 0) profile)`;
  const model = sql`coalesce(
    case when ${r.status} <> 'queued' or ${r.startedAt} is not null then coalesce(
      ${recorded}, nullif(nullif(trim(${r.usageJson}->>'model'), ''), 'unknown'),
      nullif(trim(${r.contextSnapshot}#>>'{aiRouterSelection,runtimeConfig,model}'), '')) end,
    nullif(trim((${task})->>'model'), ''), nullif(trim(${a.adapterConfig}->>'model'), ''),
    case ${a.adapterType} when 'claude_local' then 'claude' when 'codex_local' then 'gpt'
      when 'paperclip_runner' then case ${provider}
        when 'codex' then 'gpt' when 'claude_managed' then 'claude' when 'aws_agentcore' then 'claude'
        when 'acpx' then case ${acpx} when 'claude' then 'claude' when 'codex' then 'gpt' end end end)`;
  return modelMakerSql(model);
}

export function modelMakerSql(model: SQL) {
  // Evaluate the model once, not once per pattern: the saved launch profile can be large.
  return sql<ModelMaker | null>`(select case
    when name ~ '(^|/|[.])(?:anthropic[.])?(claude|opus|sonnet|haiku|fable|mythos)([^[:alnum:]]|$)' then 'claude'
    when name ~ '(^|/)(gpt|chatgpt|codex|o[1-9])([^[:alnum:]]|$)' then 'gpt'
    end from (select lower(trim(${model})) as name offset 0) selected_model)`;
}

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

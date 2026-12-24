import { heartbeatRuns } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { runStopPresentationJson } from "../run-cancellation.js";

const recoveryResultKeys = [
  "errorFamily", "workspaceValidation", "configurationIncomplete",
  "cancelledByActorType", "retryNotBefore", "transientRetryNotBefore",
  "providerQuotaRetryNotBefore", "finalizationReasonCode", "providerFailure", "providerAccountRefusal",
  "workspaceProviderFailure", "connectionFailure",
  "claudeCodeEngine", "requiredClaudeCodeVersion", "detectedClaudeCodeVersion",
  "personStop", // Seam 0260: the turn-only Stop's mark (0233), read by isOperatorCancelledRun.
] as const;

const pauseStopEvidence = sql`case when jsonb_typeof(${heartbeatRuns.resultJson}->'pauseStop') = 'object'
  then jsonb_build_object('pauseStopEvidence', jsonb_build_object(
    'cancellation', jsonb_build_object(
      'reason', ${heartbeatRuns.resultJson}->'cancellation'->'reason',
      'expected', ${heartbeatRuns.resultJson}->'cancellation'->'expected',
      'initiator', jsonb_build_object('type', ${heartbeatRuns.resultJson}->'cancellation'->'initiator'->'type')),
    'pauseStop', jsonb_build_object('holds', ${heartbeatRuns.resultJson}->'pauseStop'->'holds')))
  else '{}'::jsonb end`;

export const recoveryRunResultColumn = sql<Record<string, unknown> | null>`
  case
    when ${heartbeatRuns.resultJson} is null then null
    when ${heartbeatRuns.errorCode} in ('adapter_failed', 'provider_quota', 'configuration_incomplete')
      then ${heartbeatRuns.resultJson}
    else (
      /* Fork: jsonb_each expands the whole result, including unkept payloads, and spills to a temp file; list keys and read only kept values instead. */
      select coalesce(jsonb_object_agg(filtered.key, filtered.value), '{}'::jsonb)
      from (
        select field.key, result_value.value->field.key as value
        from jsonb_object_keys(case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
          then ${heartbeatRuns.resultJson} else '{}'::jsonb end) as field(key)
        cross join lateral (select ${heartbeatRuns.resultJson} as value) result_value
        where field.key in (${sql.join(recoveryResultKeys.map(key => sql`${key}`), sql`, `)})
      ) filtered
    ) || ${pauseStopEvidence} || case when ${heartbeatRuns.status} in ('failed', 'cancelled')
      and ${heartbeatRuns.resultJson} ? 'cancellation' then ${runStopPresentationJson(heartbeatRuns.resultJson)}
      else '{}'::jsonb end
  end
`;

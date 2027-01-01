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
  "pauseTurnStop", "treeHoldTurnStop", "pauseStop", // Fork: a Pause writes the same mark beside one of these. It is no Stop.
] as const;

const pauseStopEvidence = sql`case when jsonb_typeof(${heartbeatRuns.resultJson}->'pauseStop') = 'object'
  then jsonb_build_object('pauseStopEvidence', jsonb_build_object(
    'cancellation', jsonb_build_object(
      'reason', ${heartbeatRuns.resultJson}->'cancellation'->'reason',
      'expected', ${heartbeatRuns.resultJson}->'cancellation'->'expected',
      'initiator', jsonb_build_object('type', ${heartbeatRuns.resultJson}->'cancellation'->'initiator'->'type')),
    'pauseStop', jsonb_build_object('holds', ${heartbeatRuns.resultJson}->'pauseStop'->'holds',
      'companyPauseReason', ${heartbeatRuns.resultJson}->'pauseStop'->'companyPauseReason')))
  else '{}'::jsonb end`;

export const recoveryRunResultColumn = sql<Record<string, unknown> | null>`
  case
    when ${heartbeatRuns.resultJson} is null then null
    when ${heartbeatRuns.errorCode} in ('adapter_failed', 'provider_quota', 'configuration_incomplete')
      then ${heartbeatRuns.resultJson}
    else (
      select coalesce(jsonb_object_agg(field.key, field.value), '{}'::jsonb)
      from jsonb_each(case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
        then ${heartbeatRuns.resultJson} else '{}'::jsonb end) as field(key, value)
      where field.key in (${sql.join(recoveryResultKeys.map(key => sql`${key}`), sql`, `)})
    ) || ${pauseStopEvidence} || case when ${heartbeatRuns.status} in ('failed', 'cancelled')
      and ${heartbeatRuns.resultJson} ? 'cancellation' then ${runStopPresentationJson(heartbeatRuns.resultJson)}
      else '{}'::jsonb end
  end
`;

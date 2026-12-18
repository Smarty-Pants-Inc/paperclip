import { sql } from "drizzle-orm";
import { heartbeatRunEvents, nativeRunFinalizations, nativeRunResults, toolInvocations, type Db } from "@paperclipai/db";
import { NATIVE_PROVIDER_DURABLE_EVENT_TYPES } from "./native-retired-backup-source.js";

/**
 * Proves from durable rows, across every runner instance, that a run has no provider event, source-sequenced runner
 * event, tool invocation, or accepted result. Any such row, or a read failure, denies the proof. Shared by the control
 * plane (a live run) and by recovery of a run that already ended.
 */
export async function provesNoRunProviderWorkInRows(db: Pick<Db, "execute">, input: { companyId: string; runId: string }): Promise<boolean> {
  const { companyId, runId } = input;
  const providerEvents = sql.join([...NATIVE_PROVIDER_DURABLE_EVENT_TYPES].map(value => sql`${value}`), sql`, `);
  const result = await db.execute(sql`select
    exists (select 1 from ${heartbeatRunEvents} event where event.company_id = ${companyId} and event.run_id = ${runId}
      and (event.source_event_id is not null or event.source_instance_id is not null
        or event.event_type in (${providerEvents})
        or event.event_type ~ '^(turn|item|tool|semantic_tool|run[.]result)[.]')) as "providerEvent",
    exists (select 1 from ${toolInvocations} invocation where invocation.company_id = ${companyId}
      and invocation.run_id = ${runId}) as "toolInvocation",
    exists (select 1 from ${nativeRunResults} result where result.company_id = ${companyId}
      and result.run_id = ${runId}) as "acceptedResult",
    exists (select 1 from ${nativeRunFinalizations} coordinator where coordinator.run_id = ${runId}
      and coordinator.result_id is not null) as "finalizedResult"`);
  const rows = (Array.isArray(result) ? result : (result as { rows?: unknown[] }).rows ?? []) as Array<Record<string, unknown>>;
  const row = rows[0];
  if (!row) return false;
  return row.providerEvent === false && row.toolInvocation === false
    && row.acceptedResult === false && row.finalizedResult === false;
}

import { sql } from "drizzle-orm";

/** Fork: this run has given its first turn to the conversation that it was allowed to open. From then on the conversation is its own: a
 * server that takes the run over must still find that very conversation, but the task's pointer to the run before it was only the leave to
 * open it, and says nothing any more. */
export function firstTurnGiven(run: { companyId: string; runId: string }) {
  return sql<boolean>`exists (select 1 from heartbeat_runs own where own.company_id = ${run.companyId} and own.id = ${run.runId}
    and own.result_json->'firstTurnDispatchCommitted' = 'true'::jsonb)`;
}

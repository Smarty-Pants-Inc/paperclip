// Fork: whether a run ever sent a turn. The server marks that before it sends one. A later failure of the same run can write over that
// mark, but the event stays. A cut turn can end before anything of its work is recorded, so nothing else tells it from a start that never got so far.
import { sql } from "drizzle-orm";

/** For a query that reads `heartbeat_runs` under its own name. */
export const turnWasSent = () => sql<boolean>`(coalesce(heartbeat_runs.result_json->'firstTurnDispatchCommitted' = 'true'::jsonb, false)
  or exists (select 1 from heartbeat_run_events sent where sent.company_id = heartbeat_runs.company_id and sent.run_id = heartbeat_runs.id
    and sent.event_type in ('turn.submitted', 'turn.started', 'turn.accepted')))`;

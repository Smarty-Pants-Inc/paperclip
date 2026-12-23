import { sql } from "drizzle-orm";
import { nativeRunFinalizations } from "@paperclipai/db";

/** Fork: what a run's settlement leaves in the coordinator row's failure detail: the record that this run's session was closed
 * (recordWarmSessionOwnerClosed), if there is one. A run on another server that finds none waits for a session nobody holds. */
export const keptWarmCloseRecord = sql<Record<string, unknown> | null>`case when ${nativeRunFinalizations.failureDetail} -> 'warmSessionClosed' is not null
  then jsonb_build_object('warmSessionClosed', ${nativeRunFinalizations.failureDetail} -> 'warmSessionClosed') end`;

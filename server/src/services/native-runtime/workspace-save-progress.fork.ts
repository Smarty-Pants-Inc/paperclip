import { sql } from "drizzle-orm";
import { currentControllerBootId } from "../controller-process-identity.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { WORKSPACE_SAVE_EVENT_TYPE } from "./workspace-save-event.fork.js";

export type WorkspaceSaveProgress = { controllerBootId: string | null; controllerLive: boolean } | null;

/**
 * Fork: the save at the end of a run's turn that has begun and not ended, by the run's own events, and whether the server that
 * began it still holds its lease. Read only for a coordinator that has the run's result and has not settled it, and only among
 * the run's last events. After a failed save the coordinator is written again, so an older start whose end could not be recorded
 * says nothing any more. The outer table is named by hand: in a select of one table Drizzle leaves it out, and the events' own
 * columns would be meant.
 */
export const workspaceSaveProgressSql = sql<WorkspaceSaveProgress>`case when native_run_finalizations.result_id is not null
    and native_run_finalizations.phase in ('workspace_finalizing', 'retryable_failure') then
  (select case when save.payload->>'state' = 'started'
      and (native_run_finalizations.phase = 'workspace_finalizing' or save.created_at >= native_run_finalizations.updated_at)
    then json_build_object('controllerBootId', save.payload->>'controllerBootId', 'controllerLive', exists (
      select 1 from controller_instances saver where saver.boot_id = save.payload->>'controllerBootId'
        and saver.stopped_at is null and saver.fenced_at is null and saver.fenced_by_epoch is null
        and saver.lease_expires_at > now())) end
    from (select e.seq, e.event_type, e.payload, e.created_at from heartbeat_run_events e
      where e.run_id = native_run_finalizations.run_id and e.company_id = native_run_finalizations.company_id
      order by e.seq desc limit 50) save
    where save.event_type = ${WORKSPACE_SAVE_EVENT_TYPE} order by save.seq desc limit 1) end`;

/** A start alone is no proof: its server can have died before the end. With one server, any other boot is an earlier one. */
export function workspaceSaveRuns(progress: WorkspaceSaveProgress | undefined): boolean {
  return Boolean(progress && (progress.controllerBootId === currentControllerBootId()
    || (crossProcessWorkEnabled() && progress.controllerLive)));
}

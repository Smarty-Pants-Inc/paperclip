import { heartbeatRuns } from "@paperclipai/db";
import { sql, type SQL, type SQLWrapper } from "drizzle-orm";
import type { HeartbeatQueueDependencies } from "./queue.js";
import type { createHeartbeatLifecycle } from "./run-lifecycle.js";
import { reservedPlaceFreeSql, reservedRunSql, serverRunLimit } from "./run-slot-admission.js";

export const QUEUED_RUN_STALLED_CODE = "queued_run_stalled";
export const QUEUED_RUN_STALLED_MESSAGE =
  "Paperclip replaced this run with a new one: it had waited over an hour to start while its agent started other work.";

export type StalledRunLifecycle = Pick<HeartbeatQueueDependencies, "setWakeupStatus" | "appendRunEvent" | "releaseIssueExecutionAndPromote">
  & Pick<ReturnType<typeof createHeartbeatLifecycle>, "setRunStatusFromLive">;

// Under a server limit another run's start is not an offer to a run the limit holds, so only a run the limit
// does not hold (a reserved run: reservedRunSql) can be passed over. The same clause guards detection and cancellation.
// Fork: nor does the limit hold a run whose agent has a free reserved place (reservedPlaceFreeSql).
export function stalledRunServerLimitClause(runId: SQLWrapper) {
  return serverRunLimit() === null ? sql.empty()
    : sql` and ${runId} in (select ${heartbeatRuns.id} from ${heartbeatRuns} where ${reservedRunSql()} or ${reservedPlaceFreeSql()})`;
}

export function stalledRunUnchangedCondition(fence: { version: string; attachedWakes: number }) {
  return sql`"heartbeat_runs".xmin::text = ${fence.version}
    and (select count(*)::int from agent_wakeup_requests attached where attached.company_id = "heartbeat_runs".company_id
      and (attached.run_id = "heartbeat_runs".id or attached.id = "heartbeat_runs".wakeup_request_id)) = ${fence.attachedWakes}${stalledRunServerLimitClause(sql`"heartbeat_runs".id`)}`;
}

type QueuedCancellation = NonNullable<NonNullable<Parameters<StalledRunLifecycle["setRunStatusFromLive"]>[6]>["onQueuedCancellation"]>;

/** Ends a run that still waits for its place, if nothing about it has changed since the caller looked. What waits behind it goes on. */
export function createQueuedRunCancel(lifecycle: StalledRunLifecycle) {
  return async function cancelQueuedRun(runId: string, errorCode: string, error: string, unchanged: SQL,
    onQueuedCancellation?: QueuedCancellation): Promise<boolean> {
    const finishedAt = new Date();
    const write = await lifecycle.setRunStatusFromLive(runId, "cancelled", ["queued"], { finishedAt, errorCode, error }, undefined, unchanged,
      { onQueuedCancellation });
    if (!write.updated || !write.run) return false;
    const cancelled = write.run;
    await lifecycle.setWakeupStatus(cancelled.wakeupRequestId, "cancelled", { finishedAt, error });
    await lifecycle.appendRunEvent(cancelled, { eventType: "lifecycle", stream: "system", level: "warn",
      message: error, payload: { reason: errorCode } });
    await lifecycle.releaseIssueExecutionAndPromote(cancelled, { suppressImmediateRecovery: true });
    return true;
  };
}

export function createStalledQueuedRunCancel(lifecycle: StalledRunLifecycle) {
  const cancelQueuedRun = createQueuedRunCancel(lifecycle);
  return (scope: { companyId: string; runId: string; version: string; attachedWakes: number }) =>
    cancelQueuedRun(scope.runId, QUEUED_RUN_STALLED_CODE, QUEUED_RUN_STALLED_MESSAGE, stalledRunUnchangedCondition(scope));
}

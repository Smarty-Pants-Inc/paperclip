import { and, eq, isNull, sql } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { currentControllerBootId, currentProcessSpaceHash, sameProcessSpace } from "../controller-process-identity.js";
import { LEGACY_LIVE_OWNER_SETTLE_GRACE_MS } from "../legacy-controller-lease.js";
import { RUN_ACTIVITY_TOUCH_INTERVAL_MS } from "../run-activity-clock.js";

function activeRunOwner() {
  return sql`case when ${heartbeatRuns.runtimeMode} = 'native' then coalesce(
    (select ${nativeRunFinalizations.controllerBootId} from ${nativeRunFinalizations}
      where ${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
        and ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId}),
    ${heartbeatRuns.controllerProcess}->>'bootId')
    else ${heartbeatRuns.controllerBootId}::text end`;
}

/**
 * When the run's owner, a live controller other than `bootId`, stops counting
 * as live (the liveness `proveControllerInstance` reads); null when `bootId`
 * owns the run or its owner is stopped, fenced, expired or unknown. Every
 * controller watches a run no live controller owns.
 */
export function activeRunOwnerLiveUntil(bootId: string) {
  const liveUntil = sql`greatest(${controllerInstances.leaseExpiresAt}, case when ${controllerInstances.dispatchingAt} is not null
    then ${controllerInstances.dispatchLeaseExpiresAt} end)`;
  return sql`(select ${liveUntil} from ${controllerInstances}
    where ${controllerInstances.bootId} = ${activeRunOwner()} and ${controllerInstances.bootId} <> ${bootId}
      and ${controllerInstances.stoppedAt} is null and ${controllerInstances.fencedAt} is null and ${liveUntil} > now())`
    .mapWith(heartbeatRuns.createdAt);
}

/**
 * Read on a locked legacy run row: `bootId` owns the run, or the run's
 * controller lease has lapsed and its owner is no live controller, both by the
 * database clock now. Only then may another controller's watchdog settle it.
 */
export function legacyRunFoldableBy(bootId: string) {
  const liveUntil = sql`greatest(${controllerInstances.leaseExpiresAt}, case when ${controllerInstances.dispatchingAt} is not null
    then ${controllerInstances.dispatchLeaseExpiresAt} end)`;
  return sql`(coalesce(${heartbeatRuns.controllerBootId}::text = ${bootId}, false) or (
    coalesce(${heartbeatRuns.controllerLeaseExpiresAt} <= clock_timestamp(), true)
    and not exists (select 1 from ${controllerInstances} where ${controllerInstances.bootId} = ${heartbeatRuns.controllerBootId}::text
      and ${controllerInstances.stoppedAt} is null and ${controllerInstances.fencedAt} is null and ${liveUntil} > clock_timestamp())))`;
}

/** Whether `bootId` may signal the run's recorded process: it owns the run, or the process is in its PID space. */
export function runProcessSignalAllowed(bootId: string) {
  const space = currentProcessSpaceHash();
  return sql<boolean>`(coalesce(${activeRunOwner()} = ${bootId}, false) or ${sameProcessSpace(space)
    ? sql`coalesce(${heartbeatRuns.processHostHash} = ${space}, false)` : sql`false`})`;
}

/**
 * When another live boot's native execution lease on the run ends, or null
 * when no live peer holds it. Recovery skips the run until then and reads it
 * again at that time: the expiry itself sends no notification.
 */
export function nativeRunHeldByLivePeerUntil() {
  return sql`case when ${nativeRunFinalizations.controllerBootId} <> ${currentControllerBootId()}
    and ${nativeRunFinalizations.leaseOwner} is not null
    and ${nativeRunFinalizations.leaseExpiresAt} > now() then ${nativeRunFinalizations.leaseExpiresAt} end`.mapWith(heartbeatRuns.createdAt);
}

/**
 * When another live boot's hold on a running run ends, or null when no live
 * peer holds it: its legacy controller lease, its native execution lease, or,
 * while a live peer prepares a native run, the earlier of that peer's
 * controller lease and the end of its claim grace.
 */
export function activeRunHeldByLivePeerUntil() {
  const preparingOwner = sql`${heartbeatRuns.controllerProcess}->>'bootId'`;
  // updated_at trails the run's output by up to RUN_ACTIVITY_TOUCH_INTERVAL_MS (run-activity-clock.ts).
  const claimBy = sql`coalesce(${heartbeatRuns.nativePhaseUpdatedAt},
    ${heartbeatRuns.updatedAt} + (${RUN_ACTIVITY_TOUCH_INTERVAL_MS} * interval '1 millisecond'))
    + (${LEGACY_LIVE_OWNER_SETTLE_GRACE_MS} * interval '1 millisecond')`;
  // The run's native finalization row is read here, correlated to the run: the active lane selects heartbeat_runs only.
  return sql`case when ${heartbeatRuns.runtimeMode} = 'native' then (
      select coalesce(${nativeRunHeldByLivePeerUntil()}, (
        select least(${controllerInstances.leaseExpiresAt}, ${claimBy}) from ${controllerInstances}
        where ${and(eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.controllerBootId),
          isNull(nativeRunFinalizations.leaseOwner), sql`${controllerInstances.bootId} = ${preparingOwner}`,
          sql`${controllerInstances.bootId} <> ${currentControllerBootId()}`,
          isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt),
          sql`${controllerInstances.leaseExpiresAt} > now()`, sql`${claimBy} > now()`)}))
      from ${nativeRunFinalizations}
      where ${nativeRunFinalizations.runId} = ${heartbeatRuns.id} and ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId})
    when ${heartbeatRuns.controllerBootId} <> ${currentControllerBootId()}
      and ${heartbeatRuns.controllerLeaseExpiresAt} > now() then ${heartbeatRuns.controllerLeaseExpiresAt} end`.mapWith(heartbeatRuns.createdAt);
}

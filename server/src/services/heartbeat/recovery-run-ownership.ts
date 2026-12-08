import { and, eq, isNull, sql } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { currentControllerBootId } from "../controller-process-identity.js";
import { LEGACY_LIVE_OWNER_SETTLE_GRACE_MS } from "../legacy-controller-lease.js";

export function activeRunOwnedBy(bootId: string) {
  return sql`case when ${heartbeatRuns.runtimeMode} = 'native' then coalesce(
    (select ${nativeRunFinalizations.controllerBootId} from ${nativeRunFinalizations}
      where ${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
        and ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId}),
    ${heartbeatRuns.controllerProcess}->>'bootId')
    else ${heartbeatRuns.controllerBootId}::text end = ${bootId}`;
}

export function nativeRunNotHeldByLivePeer() {
  return sql`not coalesce((${nativeRunFinalizations.controllerBootId} <> ${currentControllerBootId()}
    and ${nativeRunFinalizations.leaseOwner} is not null
    and ${nativeRunFinalizations.leaseExpiresAt} > now()), false)`;
}

export function activeRunNotHeldByLivePeer() {
  const preparingOwner = sql`${heartbeatRuns.controllerProcess}->>'bootId'`;
  return sql`case when ${heartbeatRuns.runtimeMode} = 'native' then (
    ${nativeRunNotHeldByLivePeer()} and not exists (
      select 1 from ${controllerInstances}
      where ${and(eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.controllerBootId),
        isNull(nativeRunFinalizations.leaseOwner), sql`${controllerInstances.bootId} = ${preparingOwner}`,
        sql`${controllerInstances.bootId} <> ${currentControllerBootId()}`,
        isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt),
        sql`${controllerInstances.leaseExpiresAt} > now()`,
        sql`coalesce(${heartbeatRuns.nativePhaseUpdatedAt}, ${heartbeatRuns.updatedAt}) > now() - (${LEGACY_LIVE_OWNER_SETTLE_GRACE_MS} * interval '1 millisecond')`)}
    )
  ) else not coalesce((${heartbeatRuns.controllerBootId} <> ${currentControllerBootId()}
    and ${heartbeatRuns.controllerLeaseExpiresAt} > now()), false) end`;
}

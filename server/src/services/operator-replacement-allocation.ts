import { sql } from "drizzle-orm";
import { environmentLeases } from "@paperclipai/db";

/** A leaf with no service imports: lease handoff and retirement load it while
 * the replacement modules themselves may still be initializing. */
export const operatorReplacementHeld = sql`(custody.operator_replacement->>'phase' = 'claimed'
  or custody.operator_replacement->>'recoveryRunId' is not null)`;

/** On environment_leases, including stale predecessors naming the same box. */
export function operatorAllocationAvailable() {
  return sql`(${environmentLeases.operatorReplacement}->>'phase' is distinct from 'claimed'
    and ${environmentLeases.operatorReplacement}->>'recoveryRunId' is null
    and not exists (select 1 from environment_leases custody where ${operatorReplacementHeld} and (
    custody.id = ${environmentLeases.id} or custody.operator_replacement->>'targetLeaseId' = ${environmentLeases.id}::text
    or (custody.provider = ${environmentLeases.provider} and ${environmentLeases.providerLeaseId} in
      (custody.provider_lease_id, custody.operator_replacement->>'targetProviderLeaseId')))))`;
}

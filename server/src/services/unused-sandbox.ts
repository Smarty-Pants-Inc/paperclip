import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";

/**
 * Whether a program of a repository or of an agent may still run in this sandbox. It could read the login that a clone
 * of this run uses there. That is so once another run held the sandbox, or this run published its workspace in it:
 * provision commands and agents start only after that.
 */
export async function sandboxWasUsed(db: Db, lease: Pick<EnvironmentLease, "companyId" | "provider" | "providerLeaseId">, runId: string): Promise<boolean> {
  const [used] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .leftJoin(heartbeatRuns, eq(heartbeatRuns.id, environmentLeases.heartbeatRunId))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
      sql`${environmentLeases.provider} is not distinct from ${lease.provider ?? null}`,
      sql`(${environmentLeases.heartbeatRunId} is distinct from ${runId} or coalesce(${environmentLeases.metadata} ? 'remoteWorkspaceId', false)
        or ${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,providerLeaseId}' = ${environmentLeases.providerLeaseId})`)).limit(1);
  return used !== undefined;
}

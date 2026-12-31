import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray, ne, or, sql } from "drizzle-orm";
import { companies, environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { currentControllerProcess } from "./controller-process-identity.js";
import { lockLeaseAllocation } from "./environment-lease-handoff.js";
import type { environmentRuntimeService } from "./environment-runtime.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { readSandboxOpenInDoubt, SANDBOX_OPEN_IN_DOUBT_KEY, sandboxStopOwedAfterDoubt } from "./sandbox-open-in-doubt.fork.js";
import {
  prepareHistoricalSandboxStopVerification, prepareStoppedSandboxForRecovery, prepareUnconfirmedSourceSandboxStop,
  restoreSandboxStopAfterFailedRestart, SANDBOX_ALLOCATION_HOLDER_STATUSES, settleStopOnlyCleanup,
} from "./sandbox-stop-and-retain.js";

type Lease = typeof environmentLeases.$inferSelect;

export function sandboxesOwedAStop(db: Db) {
  return db.select().from(environmentLeases).where(sandboxStopOwedAfterDoubt()).orderBy(asc(environmentLeases.updatedAt)).limit(10);
}

/** A run working in another sandbox isn't a start any more. An imminent retry counts, but cannot keep
 * a failed wake alive indefinitely, and never makes a stopped company wait. */
async function starting(tx: Pick<Db, "select">, lease: Lease, since: string) {
  if (!lease.issueId && !lease.executionWorkspaceId) return false;
  const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, lease.companyId),
    or(sql`${heartbeatRuns.status} = 'running'`, sql`(${heartbeatRuns.status} = 'queued' and ${heartbeatRuns.startedAt} is not null)`,
      Date.now() < Date.parse(since) + 30 * 60_000 ? and(eq(heartbeatRuns.status, "scheduled_retry"),
        sql`${heartbeatRuns.scheduledRetryAt} <= now() + interval '90 seconds'`,
        sql`exists (select 1 from ${companies} where ${companies.id} = ${lease.companyId} and ${companies.status} = 'active')`) : undefined),
    sql`not exists (select 1 from environment_leases held where held.heartbeat_run_id = ${heartbeatRuns.id} and held.status = 'active')`,
    or(lease.issueId ? or(eq(heartbeatRuns.issueId, lease.issueId), eq(heartbeatRuns.nativeIssueId, lease.issueId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${lease.issueId}`) : undefined,
      lease.executionWorkspaceId ? sql`${heartbeatRuns.contextSnapshot}->>'executionWorkspaceId' = ${lease.executionWorkspaceId}` : undefined))).limit(1);
  return Boolean(run);
}

/** Fork: stop a sandbox that a failed start or a look at the files may have woken. Another lease that
 * took the allocation owns its stop. In every other case keep the note until a confirmed stop. */
export async function stopSandboxOpenedInDoubt(db: Db, runtime: Pick<ReturnType<typeof environmentRuntimeService>,
  "retryPendingSandboxTeardown" | "supportsSandboxStop">, lease: Lease) {
  const attemptId = randomUUID(), controller = { ...await currentControllerProcess(), attemptId };
  const claimed = await db.transaction(async tx => {
    await lockLeaseAllocation(tx, lease);
    const [fresh] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, lease.id),
      eq(environmentLeases.companyId, lease.companyId), sandboxStopOwedAfterDoubt())).for("update");
    const note = readSandboxOpenInDoubt(fresh?.metadata);
    if (!fresh || !note) return null;
    const [other] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(ne(environmentLeases.id, fresh.id),
      eq(environmentLeases.provider, fresh.provider!), eq(environmentLeases.providerLeaseId, fresh.providerLeaseId!),
      or(inArray(environmentLeases.status, [...SANDBOX_ALLOCATION_HOLDER_STATUSES]), sql`${environmentLeases.acquiredAt} > ${note.since}::timestamptz`))).limit(1);
    if (other) {
      await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - ${SANDBOX_OPEN_IN_DOUBT_KEY}::text` }).where(eq(environmentLeases.id, fresh.id));
      return null;
    }
    const pause = async (ms: number) => {
      await tx.update(environmentLeases).set({ updatedAt: new Date(), metadata: sql`jsonb_set(${environmentLeases.metadata},
        array[${SANDBOX_OPEN_IN_DOUBT_KEY}, 'notBefore']::text[], to_jsonb(${Date.now() + ms}::bigint))` }).where(eq(environmentLeases.id, fresh.id));
      return null;
    };
    if (await starting(tx, fresh, note.since)) return pause(30_000);
    // A provider without a stop must not turn a reusable lease into a permanent pending cleanup.
    if (!runtime.supportsSandboxStop(fresh)) return pause(30 * 60_000);
    const prepare = fresh.status === "retained" ? prepareUnconfirmedSourceSandboxStop
      : hasRemoteTerminationReceipt(fresh) ? prepareStoppedSandboxForRecovery : prepareHistoricalSandboxStopVerification;
    const taken = await prepare(tx as unknown as Db, fresh, {
      pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000, pendingCleanupController: controller });
    return taken ?? pause(60_000);
  });
  if (!claimed) return;
  const settled = await runtime.retryPendingSandboxTeardown({ environment: null, lease: claimed as unknown as EnvironmentLease })
    .then(receipt => settleStopOnlyCleanup(db, claimed, { attemptId, receipt }),
      async () => await restoreSandboxStopAfterFailedRestart(db, claimed, { attemptId }) ?? await settleStopOnlyCleanup(db, claimed, { attemptId }));
  const still = readSandboxOpenInDoubt(settled?.metadata);
  logger.info({ leaseId: lease.id, runId: lease.heartbeatRunId, stopped: !still && settled?.status === "released", stops: still?.stops }, "asked again to stop a sandbox that was opened and that nobody took");
}

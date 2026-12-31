import { and, asc, eq, isNotNull, sql } from "drizzle-orm";
import { environmentLeases as leases, sandboxPrograms as jobs, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { cancelledProgram, PROGRAM_STOP_NOW } from "./sandbox-program-stop.fork.js";
import { programLimits } from "./sandbox-program.fork.js";
import { trackIdleWork } from "./task-admission.js";
import { logger } from "../middleware/logger.js";

// Only the first attempt. Normal cleanup keeps ownership of retries, failed
// receipt checks and their backoff. Race it through the same lease CAS, not
// through its scan lease, page, concurrency slots or pending uploads.
async function sendFirstStops(db: Db, runtime: EnvironmentRuntimeService) {
  const pending = await db.select({ companyId: leases.companyId, leaseId: leases.id, run: leases.heartbeatRunId,
    initialRequestId: sql<string>`${leases.metadata}->>'pendingCleanupAttemptId'` })
    .from(leases).where(and(eq(leases.status, "pending_cleanup"), sql`
      ${leases.metadata}#>>'{sandboxStopAndRetain,sandboxProgramCancelled}' = 'true'
      and ${leases.metadata}->>'pendingCleanupInFlight' = 'false'
      and ${leases.metadata}->>'pendingCleanupRetryAttempts' = '0'
      and ${leases.metadata}->>'pendingCleanupRetryAfterMs' = '0'
      and ${leases.metadata}->>'pendingCleanupAttemptId' = ${leases.metadata}#>>'{sandboxStopAndRetain,requestId}'`)).limit(15);
  await Promise.all(pending.map(async ({ companyId, leaseId, run, initialRequestId }) => {
    if (!run) return;
    const claim = await runtime.claimPredecessorStopOnly({ companyId, leaseId, heartbeatRunId: run, initialRequestId });
    if (!claim) return;
    // A slow provider stop also mustn't hold the next company's interrupt.
    void trackIdleWork(runtime.confirmClaimedStopOnly(claim, { deadlineAt: Date.now() + 20_000 }))
      .catch(() => logger.warn({ companyId, leaseId }, "Program computer stop unconfirmed; normal cleanup owns retry"));
  }));
}

/** No timer for an empty installation. Wake on commit and recover at boot.
 * In either mode, while a hold exists, sample the first entry of the
 * partial due index. A new cancellation jumps ahead of every probe. */
export function registerSandboxProgramStops(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  runtime: EnvironmentRuntimeService) {
  if (!programLimits()) return;
  let next: number | null = null, retryAt: number | undefined, signalled = true;
  const firstOpen = async () => (await db.select({ at: jobs.checkAt }).from(jobs)
    .where(isNotNull(jobs.checkAt)).orderBy(asc(jobs.checkAt)).limit(1))[0]?.at?.getTime();
  return coordinator.register(DELIVERY_QUEUES.sandboxProgramStops, {
    retryMs: 1000, runDuringDrain: true,
    onSettled: () => { signalled = true; },
    async run() {
      const notified = signalled;
      signalled = false;
      let first = await firstOpen();
      // An overdue ordinary probe is NOT a reason to scan cancellations
      // or pending leases on each pulse. Only an actual first-key entry,
      // commit, startup or a known outstanding interruption calls for work.
      if (notified || first === PROGRAM_STOP_NOW.getTime() || (retryAt !== undefined && retryAt <= Date.now())) {
        retryAt = 0; // keep the reconciliation owed if any step throws
        const { checkSandboxPrograms, programAccess } = await import("./sandbox-program-checks.fork.js");
        await checkSandboxPrograms(db, programAccess(db, runtime), new Date(), true);
        await sendFirstStops(db, runtime);
        retryAt = (await db.select({ at: jobs.checkAt }).from(jobs).where(and(cancelledProgram, isNotNull(jobs.checkAt)))
          .orderBy(asc(jobs.checkAt)).limit(1))[0]?.at?.getTime();
        first = await firstOpen();
      }
      // A lost hint still leaves at least half the five seconds for guest
      // execution. A finished installation drops the deadline altogether.
      next = first === undefined ? null : Date.now() + (first === PROGRAM_STOP_NOW.getTime() ? 500 : 2000);
    },
    hasPending: async () => false,
    nextRunAt: () => next,
  });
}

import { and, eq, sql } from "drizzle-orm";
import { controllerInstances, environmentLeases, type Db } from "@paperclipai/db";
import { WARM_CLOSE_HOLD_MS } from "./warm-close-owed.js";
import { logger } from "../middleware/logger.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { readEnvironmentLeaseController } from "./environment-lease-controller.js";
import { isProcessRunAdmissionClosed } from "./heartbeat/run-admission.js";
import { positiveWindowSql, warmSandboxExpiryCandidateCondition, warmWindowEndsAtSql } from "./warm-sandbox-expiry.js";

type Lease = typeof environmentLeases.$inferSelect;

/**
 * Lease metadata: when the expiry next looks at a sandbox whose warm session this
 * server still holds (epoch ms). That session saves only when it closes, and its own
 * idle close can run after the window ends (a person's Stop followed by a workspace
 * copy-back retry). Like every other stop road, the expiry closes the session first.
 * A busy or failed close is rechecked until WARM_CLOSE_HOLD_MS after the window end;
 * a close still running then gets one more WARM_CLOSE_HOLD_MS. Then the sandbox is
 * stopped and kept as before. With more than one controller the sweep can run on a
 * process that does not hold the session: when the lease's controller stamp names a
 * live peer and the lease has no backup stamp from after its run started, the expiry
 * waits the same bounded hold for that peer's own close to save it.
 */
export const WARM_EXPIRY_RECHECK_AT_KEY = "warmExpiryRecheckAt";
export const WARM_EXPIRY_RECHECK_MS = 30_000;

/** Epoch ms when the expiry next looks at the lease: its window end, or later while it waits for a held warm session's close. */
export function warmExpiryDueAtSql() {
  return sql`greatest(${warmWindowEndsAtSql()},
    coalesce(${positiveWindowSql(sql`${environmentLeases.metadata}->${WARM_EXPIRY_RECHECK_AT_KEY}`)}, 0))`;
}

/**
 * The lease to stop now, or null when this pass leaves it: it changed hands, a successor holds it, this server is
 * shutting down, or its warm session is still open here or on a live peer and the bounded hold has not ended.
 * The candidate test is part of the stop's own compare-and-swap too, so a successor that
 * started (or reacquired the sandbox) after the read or during the close keeps it.
 */
export async function warmLeaseReadyToStop(db: Db, listed: Lease, windowEndsAt: number, now: Date): Promise<Lease | null> {
  // The page is read once; a close below can take long enough for a later candidate to
  // change hands. Act only on the exact retained generation that was listed.
  let lease = await currentGeneration(db, listed);
  if (!lease) return null;
  const holdEnds = windowEndsAt + WARM_CLOSE_HOLD_MS;
  if (lease.environmentId && lease.providerLeaseId) {
    const executor = await import("./native-runtime/native-session-executor.js");
    // A warm session this server still holds for this lease's run saves only when it
    // closes. Close it first, as the release, destroy and delete roads do, and only that
    // run's session: never a successor's on the same sandbox.
    const scope = { environmentId: lease.environmentId, providerLeaseId: lease.providerLeaseId,
      ...(lease.heartbeatRunId ? { ownerRunId: lease.heartbeatRunId } : {}) };
    if (executor.warmNativeSessionHeldOnSandbox(scope)) {
      // Right before the close: still an expiry candidate (no successor run on the task,
      // no other lease on the sandbox). A successor may be resuming this sandbox.
      if (!await stillExpiryCandidate(db, lease)) return null;
      // Once this server is shutting down, the restart sweep owns its held sessions'
      // closes (with their own budget). Checked after the last await before the close:
      // do not start a close here, which would lengthen the shutdown's delivery-work
      // stop, and do not stop the sandbox under the session.
      if (isProcessRunAdmissionClosed()) return null;
      const closing = await executor.closeWarmNativeSessionsForEnvironment({ ...scope,
        reason: "warm window ended", forceStopUnsettled: false, retryIdleCloseOnFailure: true, db })
        .catch(() => ({ closed: 0, busy: 0, failed: 1, failures: [] }));
      // The close stamps its backup on the lease; read the row again so the stop below
      // lands in this pass, and only if the lease is still this run's retained lease.
      const after = await currentGeneration(db, lease, { allowMetadataChange: true });
      if (!after) return null;
      lease = after;
      if (executor.warmNativeSessionHeldOnSandbox(scope)) {
        // Never cut a close that is still running: it gets one more hold past the first.
        const waitEnds = holdEnds + (closing.busy > 0 ? WARM_CLOSE_HOLD_MS : 0);
        if (now.getTime() < waitEnds) {
          await writeWarmExpiryRecheck(db, lease, Math.min(now.getTime() + WARM_EXPIRY_RECHECK_MS, waitEnds));
          logger.info({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId,
            busy: closing.busy, failed: closing.failed, holdLeftMs: waitEnds - now.getTime() },
          "warm window ended with its warm session still held; the expiry waits for the session to close");
          return null;
        }
        logger.warn({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId,
          busy: closing.busy, failed: closing.failed },
        "warm window hold ended before the warm session closed; stopping and keeping the sandbox, the session stays on its disk");
      }
    } else if (await peerOwesWarmClose(db, lease)) {
      if (now.getTime() < holdEnds) {
        await writeWarmExpiryRecheck(db, lease, Math.min(now.getTime() + WARM_EXPIRY_RECHECK_MS, holdEnds));
        logger.info({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId,
          holdLeftMs: holdEnds - now.getTime() },
        "warm window ended while a peer controller still owes the warm session's backup; the expiry waits for it");
        return null;
      }
      logger.warn({ leaseId: lease.id, runId: lease.heartbeatRunId, providerLeaseId: lease.providerLeaseId },
        "warm window hold ended before a peer controller saved the warm session; stopping and keeping the sandbox, the session stays on its disk");
    }
  }
  return lease;
}

/**
 * The lease row as it is now, if it is still the retained lease of the same run (and,
 * unless allowMetadataChange, with the same metadata) that the expiry listed.
 */
async function currentGeneration(db: Db, listed: typeof environmentLeases.$inferSelect,
  options: { allowMetadataChange?: boolean } = {}): Promise<typeof environmentLeases.$inferSelect | null> {
  const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, listed.id)).limit(1);
  if (!row || row.status !== "retained" || row.heartbeatRunId !== listed.heartbeatRunId
    || row.providerLeaseId !== listed.providerLeaseId) return null;
  if (!options.allowMetadataChange && JSON.stringify(row.metadata) !== JSON.stringify(listed.metadata)) return null;
  return row;
}

/** The lease still passes the expiry's candidate test: no live run of its own, no successor
 * run on its task, no other lease on the sandbox. */
async function stillExpiryCandidate(db: Db, lease: typeof environmentLeases.$inferSelect): Promise<boolean> {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, lease.id), warmSandboxExpiryCandidateCondition())).limit(1);
  return Boolean(row);
}

/**
 * When the expiry next looks at this exact lease generation: the same retained row, run
 * and metadata it read, so a run that reacquired the sandbox since keeps its lease as is.
 */
async function writeWarmExpiryRecheck(db: Db, lease: typeof environmentLeases.$inferSelect, recheckAt: number) {
  await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb)
    || ${JSON.stringify({ [WARM_EXPIRY_RECHECK_AT_KEY]: recheckAt })}::jsonb` })
    .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.status, "retained"),
      lease.heartbeatRunId ? eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId) : sql`${environmentLeases.heartbeatRunId} is null`,
      sql`${environmentLeases.metadata} is not distinct from ${lease.metadata === null ? null : JSON.stringify(lease.metadata)}::jsonb`));
}

/**
 * The lease's run executed on a live peer controller, which holds its warm session in
 * its own memory, and the lease has no backup stamp from after that run started.
 */
async function peerOwesWarmClose(db: Db, lease: typeof environmentLeases.$inferSelect): Promise<boolean> {
  const owner = readEnvironmentLeaseController(lease.metadata);
  if (!owner || owner.bootId === currentControllerBootId()) return false;
  const [peer] = await db.select({ bootId: controllerInstances.bootId }).from(controllerInstances)
    .where(and(eq(controllerInstances.bootId, owner.bootId), sql`${controllerInstances.leaseExpiresAt} > now()`)).limit(1);
  if (!peer) return false;
  const { warmSessionBackupOwed } = await import("./environment-runtime.js");
  return warmSessionBackupOwed(db, lease);
}

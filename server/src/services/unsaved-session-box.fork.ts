import { and, desc, eq, gt, lte, sql } from "drizzle-orm";
import { controllerInstances, environmentLeases, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { currentControllerBootId } from "./controller-process-identity.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { LEASE_RELEASE_DEFERRAL_KEY, nativeRunNeverLaunchedRunner } from "./environment-lease-release-deferral.js";
import { warmOwnerHandoverHint } from "./native-runtime/native-controller-recovery.js";
import { warmSessionOwnerClosed } from "./native-runtime/native-restart-recovery.js";
import { WARM_CLOSE_OWED_KEY } from "./warm-close-owed.js";
import { WARM_SANDBOX_IDLE_TIMEOUT_KEY } from "./warm-sandbox-expiry.js";

/**
 * Whose session a sandbox holds, when the lease row that decides about it belongs to another run.
 *
 * A run that waits for a warm session borrows its sandbox before it starts a Runner. When a Stop, a pause or a
 * reassignment ends that run first, its row is the sandbox's newest, but the session on the disk is the previous
 * run's. So every question about unsaved work is asked for the last run that started a Runner there.
 */

type Box = Pick<typeof environmentLeases.$inferSelect, "companyId" | "heartbeatRunId" | "leasePolicy" | "provider" | "providerLeaseId">;

/** Whether the run did work of its own: it started a Runner, or left a result although no launch event of it was kept. */
async function workedInSession(db: Db, runId: string, companyId: string): Promise<boolean> {
  if (!await nativeRunNeverLaunchedRunner(db, runId, companyId)) return true;
  const [result] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.runId, runId))).limit(1);
  return Boolean(result);
}

async function lastSessionOnBox(db: Db, lease: Box) {
  if (lease.leasePolicy !== "reuse_by_environment" || !lease.heartbeatRunId || !lease.providerLeaseId
    || !lease.provider || lease.provider === "local") return null;
  const rows = await db.select({
    leaseId: environmentLeases.id, runId: environmentLeases.heartbeatRunId,
    windowMs: sql<unknown>`${environmentLeases.metadata}->${WARM_SANDBOX_IDLE_TIMEOUT_KEY}`,
    savedAt: sql<string | null>`${environmentLeases.metadata}#>>'{nativeHarnessBackup,completedAt}'`,
    save: sql<string | null>`${environmentLeases.metadata}#>>'{nativeHarnessBackup,manifestSha256}'`,
    createdAt: environmentLeases.createdAt,
    termination: sql<string | null>`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}'`,
    startedAt: heartbeatRuns.startedAt, runtimeMode: heartbeatRuns.runtimeMode,
  }).from(environmentLeases).leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId),
    eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId)))
    .orderBy(desc(environmentLeases.createdAt), desc(environmentLeases.id));
  for (const [index, row] of rows.entries()) {
    if (!row.runId || !row.startedAt || row.runtimeMode !== "native" || !await workedInSession(db, row.runId, lease.companyId)) continue;
    // Its own row and the later ones: an earlier row's save belongs to an earlier run, even one made while this run waited.
    // A new row starts as a copy of the previous one, save included. A copied save was made before the row, or, when the
    // two controllers' clocks differ, is still the save an earlier row names.
    const since = rows.slice(0, index + 1), earlierSaves = new Set(rows.slice(index + 1).map(entry => entry.save));
    const takenAt = row.createdAt.getTime();
    return { runId: row.runId, warm: typeof row.windowMs === "number" && row.windowMs > 0,
      gone: since.some(entry => entry.termination === "destroyed"),
      // The rows that name a save with this session's last turn in it.
      savedOn: since.filter(entry => entry.savedAt !== null && Date.parse(entry.savedAt) >= takenAt
        && (entry.save === null || !earlierSaves.has(entry.save))).map(entry => entry.leaseId) };
  }
  return null;
}

/** The run whose warm session only this sandbox holds, or null when nothing there is unsaved: the question before a destroy. */
export async function unsavedSessionRunOnBox(db: Db, lease: Box): Promise<string | null> {
  const session = await lastSessionOnBox(db, lease);
  return session && session.warm && !session.gone && session.savedOn.length === 0 ? session.runId : null;
}

/**
 * The run whose last turn is not in the save that this very lease names: the question before a new sandbox starts from
 * that save. Another row of the sandbox can name a newer one, because a save reaches the newest row only when that row's
 * run has ended.
 */
export async function sessionRunMissingFromLeaseSave(db: Db, lease: Box & { id: string }): Promise<string | null> {
  const session = await lastSessionOnBox(db, lease);
  return session && session.warm && !session.gone && !session.savedOn.includes(lease.id) ? session.runId : null;
}

/** The live peer controller that still holds that unsaved session warm: only its close can save it. */
export async function peerHoldingUnsavedSession(db: Db, lease: Box): Promise<{ runId: string; controllerBootId: string } | null> {
  const runId = await unsavedSessionRunOnBox(db, lease);
  if (!runId || runId === lease.heartbeatRunId) return null;
  const [owner] = await db.select({ controllerBootId: nativeRunFinalizations.controllerBootId, failureDetail: nativeRunFinalizations.failureDetail })
    .from(nativeRunFinalizations).innerJoin(controllerInstances, and(eq(controllerInstances.bootId, nativeRunFinalizations.controllerBootId),
      gt(controllerInstances.leaseExpiresAt, sql`now()`)))
    .where(and(eq(nativeRunFinalizations.companyId, lease.companyId), eq(nativeRunFinalizations.runId, runId))).limit(1);
  if (!owner?.controllerBootId || owner.controllerBootId === currentControllerBootId() || warmSessionOwnerClosed(owner)) return null;
  return { runId, controllerBootId: owner.controllerBootId };
}

/** Ask that peer to close its idle session now, as a waiting run does. */
export function requestPeerClose(tx: Db, companyId: string, peer: { runId: string; controllerBootId: string }) {
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover, warmOwnerHandoverHint({ companyId, ...peer }));
}

/** Whether the wait of a held sandbox is over: that controller recorded that it closed the session, or it is gone and never will. */
export async function borrowedOwnerDone(db: Db, lease: Box, controllerBootId: string): Promise<boolean> {
  // An unknown controller proves nothing; one whose lease ran out is gone.
  const [gone] = await db.select({ bootId: controllerInstances.bootId }).from(controllerInstances)
    .where(and(eq(controllerInstances.bootId, controllerBootId), lte(controllerInstances.leaseExpiresAt, sql`now()`))).limit(1);
  if (gone) return true;
  const session = await lastSessionOnBox(db, lease);
  if (!session) return false;
  const [owner] = await db.select({ controllerBootId: nativeRunFinalizations.controllerBootId, failureDetail: nativeRunFinalizations.failureDetail })
    .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, lease.companyId),
      eq(nativeRunFinalizations.runId, session.runId))).limit(1);
  return owner?.controllerBootId === controllerBootId && warmSessionOwnerClosed(owner);
}

/** This controller closed a session: a stopped borrower's release that waits for that close is due now. */
export async function releaseBoxHeldForOwner(db: Db, box: { companyId: string; providerLeaseId?: string | null }): Promise<void> {
  if (!box.providerLeaseId) return;
  const held = and(eq(environmentLeases.companyId, box.companyId), eq(environmentLeases.providerLeaseId, box.providerLeaseId),
    eq(environmentLeases.status, "active"),
    sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'leaseId' = ${environmentLeases.id}::text`,
    sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'borrowedCloseBootId' = ${currentControllerBootId()}`);
  const [lease] = await db.select({ id: environmentLeases.id, runId: environmentLeases.heartbeatRunId }).from(environmentLeases).where(held).limit(1);
  if (!lease) return;
  await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    metadata: sql`case when jsonb_typeof(${environmentLeases.metadata}->${LEASE_RELEASE_DEFERRAL_KEY}) = 'object'
      then jsonb_set(${environmentLeases.metadata}, ${`{${LEASE_RELEASE_DEFERRAL_KEY},retryAt}`}::text[], to_jsonb(${new Date().toISOString()}::text))
      else ${environmentLeases.metadata} end`,
  }).where(and(eq(environmentLeases.id, lease.id), held)), { companyId: box.companyId, runId: lease.runId ?? undefined, leaseId: lease.id });
}

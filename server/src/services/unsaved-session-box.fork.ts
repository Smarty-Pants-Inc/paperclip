import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "./heartbeat/run-terminal-statuses.js";
import { proveControllerInstance } from "./controller-instance-lease.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { LEASE_RELEASE_DEFERRAL_KEY, LEASE_RELEASE_DUE_NOW } from "./environment-lease-release-deferral.js";
import { PROVIDER_TURN_EVENT_TYPES } from "./native-runtime/failed-before-provider-turn.js";
import { warmOwnerHandoverHint } from "./native-runtime/native-controller-recovery.js";
import { carriesInheritedRunnerIdentity } from "./native-runtime/native-inherited-runner-retry.js";
import { warmSessionOwnerClosed } from "./native-runtime/native-restart-recovery.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { BORROWED_CLOSE_RECHECK_MS, readWarmCloseOwed, WARM_CLOSE_OWED_KEY } from "./warm-close-owed.js";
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
  const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    nativeSessionId: heartbeatRuns.nativeSessionId, createdAt: heartbeatRuns.createdAt, processPid: heartbeatRuns.processPid,
    processGroupId: heartbeatRuns.processGroupId, processStartedAt: heartbeatRuns.processStartedAt })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  // A follow-up carries the process number of the run before it, until its wait is recorded. Exactly that number is not its own.
  if (!run || (run.processPid || run.processGroupId) && !await carriesInheritedRunnerIdentity(db, run)) return true;
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), executionStartedEventPredicate())).limit(1);
  if (started) return true;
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
    // A checkpoint made after acquisition may still precede a later turn.
    // Match the retirement sweep's definition of provider work. Look up one
    // indexed event only for a possible save, not for every waiting lease.
    let takenAt = row.createdAt.getTime();
    if (since.some(entry => entry.savedAt !== null && Date.parse(entry.savedAt) >= takenAt)) {
      const [lastTurn] = await db.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents)
        .where(and(eq(heartbeatRunEvents.companyId, lease.companyId), eq(heartbeatRunEvents.runId, row.runId),
          inArray(heartbeatRunEvents.eventType, PROVIDER_TURN_EVENT_TYPES)))
        .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
      if (lastTurn) takenAt = Math.max(takenAt, lastTurn.at.getTime());
    }
    const hasWindow = (entry: typeof row) => typeof entry.windowMs === "number" && entry.windowMs > 0;
    return { runId: row.runId, warm: hasWindow(row),
      gone: since.some(entry => entry.termination === "destroyed"),
      // The rows that name a save with this session's last turn in it.
      savedOn: since.filter(entry => entry.savedAt !== null && Date.parse(entry.savedAt) >= takenAt
        && (entry.save === null || !earlierSaves.has(entry.save))).map(entry => entry.leaseId) };
  }
  return null;
}

/**
 * The run whose warm session no row of this sandbox names a save of: the question before its owner is asked to close it.
 */
export async function unsavedSessionRunOnBox(db: Db, lease: Box): Promise<string | null> {
  const session = await lastSessionOnBox(db, lease);
  return session && session.warm && !session.gone && session.savedOn.length === 0 ? session.runId : null;
}

/** The run whose session the sandbox holds, saved or not: a warm session there belongs to it, not to a run that only waited. */
export async function sessionRunOnBox(db: Db, lease: Box): Promise<string | null> {
  return (await lastSessionOnBox(db, lease))?.runId ?? null;
}

/** A read-only expiry does not fence the owner. It can renew even while our Stop waits to be written. */
async function controllerStoppedOrFenced(db: Db, bootId: string): Promise<boolean> {
  const state = await proveControllerInstance(db, bootId, new Date(0), { readOnly: true });
  return state === "stopped" || state === "fenced";
}

/** Where a run's session is or was warm, and whether that controller recorded that it closed it. */
async function sessionOwner(db: Db, companyId: string, runId: string): Promise<{ controllerBootId: string | null; closed: boolean } | null> {
  const [owner] = await db.select({ controllerBootId: nativeRunFinalizations.controllerBootId, failureDetail: nativeRunFinalizations.failureDetail })
    .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId))).limit(1);
  return owner ? { controllerBootId: owner.controllerBootId, closed: warmSessionOwnerClosed(owner) } : null;
}

/** The peer controller that still holds another run's unsaved session warm here: only its close can save it. */
export async function peerHoldingUnsavedSession(db: Db, lease: Box): Promise<{ runId: string; controllerBootId: string } | null> {
  const runId = await unsavedSessionRunOnBox(db, lease);
  if (!runId || runId === lease.heartbeatRunId) return null;
  const owner = await sessionOwner(db, lease.companyId, runId);
  if (!owner?.controllerBootId || owner.closed || owner.controllerBootId === currentControllerBootId()
    || await controllerStoppedOrFenced(db, owner.controllerBootId)) return null;
  return { runId, controllerBootId: owner.controllerBootId };
}

/** Ask that peer to close its idle session now, as a waiting run does. */
export function requestPeerClose(tx: Db, companyId: string, peer: { runId: string; controllerBootId: string }) {
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover, warmOwnerHandoverHint({ companyId, ...peer }));
}

/** Only the coordinator records a proven close. An absence reply ends this one
 * hold too, but it says nothing about a successful close, let alone a save. */
export async function borrowedOwnerDone(db: Db, lease: Box & Parameters<typeof readWarmCloseOwed>[0], controllerBootId: string): Promise<boolean> {
  if (await controllerStoppedOrFenced(db, controllerBootId)) return true;
  const runId = await sessionRunOnBox(db, lease);
  if (!runId) return false;
  const owner = await sessionOwner(db, lease.companyId, runId);
  if (owner?.controllerBootId !== controllerBootId) return false;
  const owed = readWarmCloseOwed(lease);
  if (owner.closed || (owed?.borrowedCloseRunId === runId && owed.ownerAbsentAt)) return true;
  // A delivery hint can be lost, or reach a still busy owner. The existing bounded
  // release retry asks again; no new timer, and no second request in the mark pass.
  if (owed && Date.now() - Date.parse(owed.since) >= BORROWED_CLOSE_RECHECK_MS) {
    await db.transaction(tx => requestPeerClose(tx as unknown as Db, lease.companyId, { runId, controllerBootId }));
  }
  return false;
}

function waitingOnThisBoot(companyId: string) {
  return and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.status, "active"),
    sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'leaseId' = ${environmentLeases.id}::text`,
    sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'borrowedCloseBootId' = ${currentControllerBootId()}`);
}

/** A proven close or an explicit answer makes just the matching release due. */
export async function releaseBoxHeldForOwner(db: Db, box: { companyId: string; providerLeaseId?: string | null; runId: string }): Promise<void> {
  if (!box.providerLeaseId) return;
  const held = and(waitingOnThisBoot(box.companyId), eq(environmentLeases.providerLeaseId, box.providerLeaseId),
    sql`coalesce(${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'borrowedCloseRunId', ${box.runId}::text) = ${box.runId}`);
  const [lease] = await db.select({ id: environmentLeases.id, runId: environmentLeases.heartbeatRunId }).from(environmentLeases).where(held).limit(1);
  if (lease) await wakeHeldRelease(db, { ...lease, companyId: box.companyId }, held);
}

type HeldBox = Pick<typeof environmentLeases.$inferSelect, "id" | "companyId" | "environmentId" | "issueId" | "providerLeaseId">;

/** The owner's own process may already have relinquished the Runner without
 * recording a successful close. Never infer this from the waiting server's
 * registry, a busy owner, or a different run/boot on the same allocation. */
export async function answerAbsentWarmOwner(db: Db, owner: { companyId: string; runId: string },
  absent: (box: HeldBox) => boolean): Promise<void> {
  const held = and(waitingOnThisBoot(owner.companyId),
    sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'borrowedCloseRunId' = ${owner.runId}`,
    sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY}->>'ownerAbsentAt' is null`);
  const rows = await db.select().from(environmentLeases).where(held);
  for (const lease of rows) {
    if (!lease.environmentId || !lease.providerLeaseId || await sessionRunOnBox(db, lease) !== owner.runId) continue;
    const stillOwed = and(held, eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
      sql`${environmentLeases.heartbeatRunId} is not distinct from ${lease.heartbeatRunId}`,
      sql`${environmentLeases.provider} is not distinct from ${lease.provider}`,
      eq(environmentLeases.environmentId, lease.environmentId),
      // Only the mark: the waiting release writes its next retry time on this row right after it asked.
      sql`${environmentLeases.metadata}->${WARM_CLOSE_OWED_KEY} = ${JSON.stringify(lease.metadata?.[WARM_CLOSE_OWED_KEY])}::jsonb`,
      sql`exists (select 1 from ${nativeRunFinalizations}
        inner join ${heartbeatRuns} on ${heartbeatRuns.id} = ${nativeRunFinalizations.runId}
        where ${nativeRunFinalizations.companyId} = ${owner.companyId} and ${heartbeatRuns.companyId} = ${owner.companyId}
          and ${nativeRunFinalizations.runId} = ${owner.runId} and ${nativeRunFinalizations.controllerBootId} = ${currentControllerBootId()}
          and ${inArray(heartbeatRuns.status, [...HEARTBEAT_RUN_TERMINAL_STATUSES])})`);
    if (absent(lease)) await wakeHeldRelease(db, { id: lease.id, runId: lease.heartbeatRunId, companyId: owner.companyId }, stillOwed, true);
  }
}

async function wakeHeldRelease(db: Db, lease: { id: string; companyId: string; runId: string | null },
  held: ReturnType<typeof and>, absent = false) {
  const metadata = absent
    ? sql`jsonb_set(${environmentLeases.metadata}, ${`{${WARM_CLOSE_OWED_KEY},ownerAbsentAt}`}::text[], to_jsonb(${new Date().toISOString()}::text))`
    : environmentLeases.metadata;
  await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    metadata: sql`case when jsonb_typeof(${environmentLeases.metadata}->${LEASE_RELEASE_DEFERRAL_KEY}) = 'object'
      then jsonb_set(${metadata}, ${`{${LEASE_RELEASE_DEFERRAL_KEY},retryAt}`}::text[], to_jsonb(${LEASE_RELEASE_DUE_NOW}::text)) else ${metadata} end`,
  }).where(and(eq(environmentLeases.id, lease.id), held)), { companyId: lease.companyId, runId: lease.runId ?? undefined, leaseId: lease.id });
}

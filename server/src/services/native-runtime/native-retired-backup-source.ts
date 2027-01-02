import { createHash } from "node:crypto";
import { and, eq, exists, gt, inArray, isNull, ne, notExists, notInArray, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { givenUpReason, PENDING_CLEANUP_RETRY } from "../cleanup-first-reason.fork.js";
import { retiredReusableLeasePredecessors, supersedeReusableSandboxLease, SUPERSEDED_REUSABLE_SANDBOX_KEY } from "../environment-lease-handoff.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { hasBoundRemoteStopReceipt, hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, reusableSandboxRetired } from "../reusable-sandbox-kept-marker.js";
import { hasConfirmedSandboxStopAndRetain, hasStopOnlyCleanup, readStopOnlyCleanup } from "../sandbox-stop-and-retain.js";
import { LEGACY_WORKSPACE_RECOVERY_KEY, LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../workspace-restore-recovery-state.js";
import { readLastSavedTurnPin, runsPassedOver } from "./last-saved-turn-pin.fork.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { hasNativeWorkspaceExportResume } from "./native-workspace-export-resume.js";
import { nativeWorkspaceExportPendingForLease, nativeWorkspaceExportPendingForResource } from "./native-workspace-finalization-state.js";
import { readReplaceBeforeReuseMarker } from "./predecessor-retirement.js";

/** Durable run events that prove a provider session did work in a run. */
export const NATIVE_PROVIDER_DURABLE_EVENT_TYPES = new Set([
  "harness.ready",
  "session.started",
  "session.resumed",
  "session.updated",
  "turn.started",
  "provider.event",
  "provider.rpc_result",
]);

export function nativeHarnessBackupManifestSha256(manifestBytes: Buffer | string): string {
  return `sha256:${createHash("sha256").update(manifestBytes).digest("hex")}`;
}

/**
 * A created sandbox normally refuses a per-turn backup that has no recorded
 * reusable lease, because the backup's source sandbox may still hold newer
 * provider state. That ambiguity is absent when Paperclip itself destroyed the
 * source sandbox: the provider confirmed the termination, the source lease's
 * stamp names exactly this backup, and no provider work for the session was
 * recorded after the backup completed. This is the same proof a confirmed
 * replacement relies on, reached through a lease that was retired first.
 *
 * A settled workspace-restore hold is the other retired source. The hold
 * changed the lease to `retain_on_failure`, which reuse never selects, and
 * stopped the sandbox under a stop-only receipt that permits no provider work.
 * Releases before the hold settlement restored warm reuse left such rows
 * stranded, so this also unsticks state saved by those releases.
 *
 * An idle warm source is the third. Its own run is terminal, no run holds the
 * lease, and no workspace export is pending on the sandbox, so nothing can do
 * provider work there. Reuse skips such a lease while the previous run's
 * workspace export is still in flight, or when the lease moved to non-export
 * `pending_cleanup` (stop-only, orphan recovery, or failed obsolete teardown),
 * and the next run then gets a new lease. With no provider work after the
 * backup, the idle sandbox holds exactly the checkpointed state, so restoring
 * the backup continues the same session. The source is claimed as superseded
 * first, so it is never resumed with that older state after the restored lease
 * moves on.
 */
export async function retiredSourceAuthorizesNativeBackupRestore(db: Db, input: {
  companyId: string;
  currentRunId: string;
  normalizedSessionId: string;
  manifest: { sourceProviderLeaseId: string; runnerInstanceId: string; normalizedSessionId: string };
  manifestSha256: string;
  /** The launch now preparing the restore, not a previous launch of this run. */
  currentLaunchRequestSeq?: number;
  /** The allocation the backup restores into. Its own missing state never proves a retired source. */
  targetProviderLeaseId?: string | null;
  /** "begun": yes, but this run may have begun in the target before. What it left there can be newer than this backup, and is never written over. */
}): Promise<boolean | "begun"> {
  if (!input.manifest.sourceProviderLeaseId || input.manifest.normalizedSessionId !== input.normalizedSessionId
    || input.manifest.sourceProviderLeaseId === input.targetProviderLeaseId) return false;
  for (let attempt = 0; attempt < 2; attempt++) {
    const leases = await db.select().from(environmentLeases).where(and(
      eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.providerLeaseId, input.manifest.sourceProviderLeaseId),
    ));
    const source = leases.filter(lease => lease.companyId === input.companyId
      && lease.providerLeaseId === input.manifest.sourceProviderLeaseId);
    const tips = source.filter(lease => !Object.hasOwn(lease.metadata ?? {}, "reusableLeaseSuccessor"));
    if (tips.length !== 1) return false;
    const lease = tips[0]!;
    const predecessors = retiredReusableLeasePredecessors(lease, source.filter(row => row.id !== lease.id));
    if (!predecessors) return false;
    const termination = lease.metadata?.remoteExecutionTermination as { state?: unknown; confirmedAt?: unknown } | undefined;
    // Done, Cancelled, or a destroy after the turn, retires the reusable lease even when the provider stops rather than destroys the sandbox.
    // Fork: so does having given it up for another sandbox, whatever the start that did so had met there.
    // A later try of the cleanup writes its own name over the reason. The first one is kept beside it and decides. An earlier version of the
    // server kept none: then the confirmed stop is enough, if nothing that kept the save back while that try was under way still does.
    const stoppedByCleanup = lease.failureReason === PENDING_CLEANUP_RETRY;
    const reason = givenUpReason(lease);
    const obsoleteStopped = lease.status === "expired"
      && (reusableSandboxRetired(lease) || (stoppedByCleanup && reason === null)
        || ["lease_fingerprint_mismatch", "lease_expired", "issue_terminal_done", "issue_terminal_cancelled", "paperclip_runner_destroy_after_turn"].includes(reason ?? ""))
      && termination?.state === "stopped" && typeof termination.confirmedAt === "string" && Number.isFinite(Date.parse(termination.confirmedAt))
      && hasRemoteTerminationReceipt(lease) && !(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId), ne(heartbeatRuns.id, input.currentRunId),
        notInArray(heartbeatRuns.status, ["succeeded", "failed", "cancelled", "timed_out", "interrupted"]),
      )).limit(1)).length && !(stoppedByCleanup && await sourceStillNeeded(db, lease, input.currentRunId));
    const destroyed = ["expired", "failed"].includes(lease.status) && hasRemoteTerminationReceipt(lease)
      && termination?.state === "destroyed";
    let stamp = readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId!);
    // Fork: another task of the agent, in the same folder, can have been the last to use this sandbox. The newest row has that
    // session's stamp then. This session's is on the newest row of its own in the same verified chain, and the proof below is the same.
    const chain = [lease, ...predecessors].map(row => readNativeHarnessBackupStamp(row.metadata?.nativeHarnessBackup, lease.providerLeaseId!));
    if (stamp && stamp.normalizedSessionId !== input.normalizedSessionId) stamp = chain.find(saved => saved?.normalizedSessionId === input.normalizedSessionId) ?? null;
    // That session may have been opened elsewhere from here. Its claim says nothing about this one, and already keeps this sandbox out of reuse.
    const claimed = (lease.metadata?.[SUPERSEDED_REUSABLE_SANDBOX_KEY] as { manifestSha256?: unknown } | undefined)?.manifestSha256;
    const claimedByAnother = chain.some(saved => saved && saved.manifestSha256 === claimed && saved.normalizedSessionId !== input.normalizedSessionId);
    // Fork: a warm close can publish its final save after its box has been
    // handed over. The stopped follower inherited the earlier stamp, not the
    // final one. It inherited none when no save had finished before the box
    // changed hands. Only its own undelivered attach permits reading the
    // direct predecessor's current publication on that exact handoff.
    const previous = predecessors[0];
    if (stamp?.manifestSha256 !== input.manifestSha256 && previous?.heartbeatRunId && lease.heartbeatRunId &&
        lease.issueId && previous.issueId === lease.issueId &&
        (!stamp || stamp.normalizedSessionId === input.normalizedSessionId && stamp.runnerInstanceId === input.manifest.runnerInstanceId)
        // Also when the follower's box was given up since: its end is confirmed as well, and the proof below is the same.
        && (destroyed || obsoleteStopped || await settledRestoreHoldRetiresSource(db, lease))) {
      const final = readNativeHarnessBackupStamp(previous.metadata?.nativeHarnessBackup, lease.providerLeaseId!);
      if (!final || final.manifestSha256 !== input.manifestSha256 || (stamp && (final.sessionScopeSha256 !== stamp.sessionScopeSha256 ||
          Date.parse(final.completedAt) <= Date.parse(stamp.completedAt)))) return false;
      const { preTurnFailure } = await import("./pre-turn-session.js");
      const proof = await preTurnFailure(db, { companyId: input.companyId, issueId: lease.issueId, runId: lease.heartbeatRunId });
      if (!proof || !("retiredLeases" in proof) || proof.inherited !== previous.heartbeatRunId ||
          !proof.retiredLeases.some(row => row.id === lease.id) || proof.sessionId !== input.normalizedSessionId) return false;
      const [saved] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(
        eq(nativeHarnessBackups.companyId, input.companyId), eq(nativeHarnessBackups.issueId, lease.issueId),
        eq(nativeHarnessBackups.runId, previous.heartbeatRunId), eq(nativeHarnessBackups.status, "current"),
        eq(nativeHarnessBackups.scopeDigest, final.sessionScopeSha256), eq(nativeHarnessBackups.manifestSha256, input.manifestSha256)));
      if (!saved) return false;
      stamp = final;
    }
    if (!stamp || stamp.manifestSha256 !== input.manifestSha256
      || stamp.normalizedSessionId !== input.normalizedSessionId
      || stamp.runnerInstanceId !== input.manifest.runnerInstanceId) return false;
    // A released lease can still be selected for resume; only a retired one is final.
    const idleSource = !destroyed && !obsoleteStopped && !await settledRestoreHoldRetiresSource(db, lease);
    if (idleSource && !await idleWarmSourceRetiresBackup(db, lease, { ...input, claimedByAnother })) return false;
    // Fork: a start can have claimed this save for its own sandbox before the cleanup had stopped the old one. The stop doesn't end that claim.
    if (obsoleteStopped && !claimedByAnother && await priorRestoreClaimStillHolds(db, lease, input)) return false;
    // Fork: this run has decided to go on without these turns, and says so (last-saved-turn.fork.ts). Work of any other turn still counts.
    const pin = await readLastSavedTurnPin(db, { companyId: input.companyId, runId: input.currentRunId });
    const givenUp = pin ? runsPassedOver(pin) : [];
    // Provider work recorded after the checkpoint means the destroyed sandbox
    // held newer state than this backup. Restoring would silently rewind it.
    const later = db.select({ runId: heartbeatRunEvents.runId }).from(heartbeatRunEvents)
      .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId))
      .where(and(
        eq(heartbeatRunEvents.companyId, input.companyId),
        eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
        notInArray(heartbeatRuns.id, [input.currentRunId, ...givenUp]),
        inArray(heartbeatRunEvents.eventType, [...NATIVE_PROVIDER_DURABLE_EVENT_TYPES]),
        gt(heartbeatRunEvents.createdAt, new Date(stamp.completedAt)),
      )).limit(1);
    if ((await later).length) return false;
    // Fork: for a sandbox that is destroyed, or given up and only stopped, nothing else asks whether this run has already begun in the new one.
    if (destroyed || obsoleteStopped && reusableSandboxRetired(lease)) {
      const [target] = await db.execute<{ free: boolean }>(sql`select ${unstartedReplacementTarget(db, lease.companyId, input,
        readReplaceBeforeReuseMarker(lease.metadata)?.predecessorRunId ?? null, true)} as free`);
      if (target?.free !== true) return "begun";
    }
    if (!idleSource || claimedByAnother) return true;
    // A late event or a new target holder need not change the source lease. Check both in the replacement claim itself.
    const replacement = lease.status === "pending_cleanup" && readReplaceBeforeReuseMarker(lease.metadata);
    const guard = replacement ? and(notExists(later),
      unstartedReplacementTarget(db, lease.companyId, input, replacement.predecessorRunId, reusableSandboxRetired(lease))) : undefined;
    if (await supersedeIdleWarmSource(db, lease, input, guard)) return true;
    // Retry once only if a background cleanup settlement (e.g. pending_cleanup ->
    // released/expired or metadata update) raced the CAS on the first read.
    if (lease.status !== "pending_cleanup") return false;
  }
  return false;
}

export { SUPERSEDED_REUSABLE_SANDBOX_KEY } from "../environment-lease-handoff.js";

/**
 * Claims an idle warm source before its backup is restored elsewhere. The
 * source still holds the checkpointed session, and the restored lease will
 * move past it, so the source must never be resumed again. A run that resumed
 * or changed the lease in the meantime wins, and the restore does not happen.
 */
async function supersedeIdleWarmSource(db: Db, lease: typeof environmentLeases.$inferSelect, input: {
  companyId: string; currentRunId: string; manifestSha256: string; targetProviderLeaseId?: string | null;
}, guard?: ReturnType<typeof and>) {
  if (lease.companyId !== input.companyId) return false;
  return supersedeReusableSandboxLease(db, lease, { reason: "harness_backup_restored_elsewhere",
    supersededByRunId: input.currentRunId, supersededByProviderLeaseId: input.targetProviderLeaseId ?? null,
    manifestSha256: input.manifestSha256, guard });
}

const TERMINAL_SOURCE_RUN_STATUSES = new Set(["succeeded", "failed", "cancelled", "timed_out", "interrupted"]);

async function priorRestoreClaimStillHolds(
  db: Db,
  lease: typeof environmentLeases.$inferSelect,
  input: { currentRunId: string; targetProviderLeaseId?: string | null },
): Promise<boolean> {
  const superseded = lease.metadata?.[SUPERSEDED_REUSABLE_SANDBOX_KEY] as
    | { reason?: unknown; supersededByRunId?: unknown; supersededByProviderLeaseId?: unknown }
    | undefined;
  if (superseded?.reason !== "harness_backup_restored_elsewhere") return false;
  if (
    typeof superseded.supersededByRunId !== "string" ||
    !superseded.supersededByRunId ||
    typeof superseded.supersededByProviderLeaseId !== "string" ||
    !superseded.supersededByProviderLeaseId
  ) {
    return true;
  }
  if (superseded.supersededByRunId === input.currentRunId) {
    if (superseded.supersededByProviderLeaseId !== input.targetProviderLeaseId) return true;
  } else {
    const [claimRun] = await db
      .select({ status: heartbeatRuns.status })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, superseded.supersededByRunId)))
      .limit(1);
    if (!claimRun || !TERMINAL_SOURCE_RUN_STATUSES.has(claimRun.status)) return true;
  }
  const targetLeases = await db
    .select({ metadata: environmentLeases.metadata })
    .from(environmentLeases)
    .where(and(
      eq(environmentLeases.companyId, lease.companyId),
      eq(environmentLeases.providerLeaseId, superseded.supersededByProviderLeaseId),
    ));
  return targetLeases.some(row =>
    readNativeHarnessBackupStamp(row.metadata?.nativeHarnessBackup, superseded.supersededByProviderLeaseId as string) !== null);
}

/**
 * What keeps a save in its sandbox, whether or not the provider has confirmed that the sandbox is stopped: another run that tries the
 * only copy of a turn once more, a restore hold, a pending shutdown settlement, and files that were not fetched yet. Reuse skips these too.
 * Nothing is destroyed on this answer, so only this company's files count: a provider's ids can repeat.
 */
async function sourceStillNeeded(db: Db, lease: typeof environmentLeases.$inferSelect, currentRunId: string): Promise<boolean> {
  const triedBy = (lease.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as { triedBy?: unknown } | undefined)?.triedBy;
  if (typeof triedBy === "string" && triedBy !== currentRunId) {
    const [trying] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, triedBy))).limit(1);
    if (trying && !TERMINAL_SOURCE_RUN_STATUSES.has(trying.status)) return true;
  }
  return lease.leasePolicy !== "reuse_by_environment"
    || Object.hasOwn(lease.metadata ?? {}, LEGACY_WORKSPACE_RECOVERY_KEY)
    || (lease.metadata?.legacyShutdownWorkspaceSettlement as { state?: unknown } | undefined)?.state === "pending"
    || await nativeWorkspaceExportPendingForResource(db, lease, currentRunId, lease.companyId);
}

/**
 * A warm reusable lease whose run has ended and that no run holds. Its sandbox
 * may still be running or queued for stop/destroy cleanup, but only a run does
 * provider work there, and the caller's later-work check proves none did after
 * the backup. A pending workspace export on the allocation keeps it ambiguous.
 */
async function idleWarmSourceRetiresBackup(
  db: Db,
  lease: typeof environmentLeases.$inferSelect,
  input: { currentRunId: string; targetProviderLeaseId?: string | null; currentLaunchRequestSeq?: number; claimedByAnother: boolean },
) {
  // A suspended pre-recovery stop is not an idle stop: the wake may have reached the sandbox.
  if ((lease.metadata?.sandboxStopAndRetain as { priorStop?: unknown } | undefined)?.priorStop
    || !input.claimedByAnother && await priorRestoreClaimStillHolds(db, lease, input)) return false;
  const idleRetainedOrReleased = ["released", "retained"].includes(lease.status)
    && lease.metadata?.pendingCleanupInFlight !== true;
  const nonExportPendingCleanup = lease.status === "pending_cleanup"
    && !hasNativeWorkspaceExportResume(lease)
    && (!hasStopOnlyCleanup(lease) || readStopOnlyCleanup(lease) !== null);
  // Fork: it was given up for another sandbox and waits to be removed. No start gets it any more, however long that takes, but
  // one: the run that tries the only copy of a turn once more. Until that run has ended the conversation is opened nowhere else.
  const replacedPending = lease.status === "pending_cleanup"
    && !hasNativeWorkspaceExportResume(lease)
    && lease.metadata?.pendingCleanupInFlight !== true
    && reusableSandboxRetired(lease);
  // The marker of a start that asked for another sandbox. Its stop still has to be proved below, unless the sandbox was given up: no start
  // gets it then, also while its removal is on its way (`pendingCleanupInFlight`).
  const replacement = nonExportPendingCleanup && !reusableSandboxRetired(lease) && !hasStopOnlyCleanup(lease) && !Object.hasOwn(lease.metadata ?? {}, "workspaceRecoveryCleanup")
    ? readReplaceBeforeReuseMarker(lease.metadata) : null;
  if ((!idleRetainedOrReleased && !nonExportPendingCleanup && !replacedPending)
    || !lease.heartbeatRunId || lease.heartbeatRunId === input.currentRunId) return false;
  const [run] = await db.select({ sourceRunStatus: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId))).limit(1);
  if (!run || !TERMINAL_SOURCE_RUN_STATUSES.has(run.sourceRunStatus)) return false;
  if (replacement) {
    // Replacement queues destruction of a previously stopped box. Its cleanup is not finished,
    // but a stop bound to this lease after its run ended still proves execution stopped.
    const receipt = lease.metadata?.remoteExecutionTermination as { state?: unknown; confirmedAt?: unknown } | undefined;
    const stopped = typeof receipt?.confirmedAt === "string" ? Date.parse(receipt.confirmedAt) : NaN;
    if (replacement.runId !== lease.heartbeatRunId || receipt?.state !== "stopped" || !hasBoundRemoteStopReceipt(lease)
      || !run.finishedAt || !lease.releasedAt || !(stopped > run.finishedAt.getTime() && stopped >= lease.acquiredAt.getTime()
        && stopped <= lease.releasedAt.getTime() && stopped <= Date.now())) return false;
  }
  return !await sourceStillNeeded(db, lease, input.currentRunId);
}

// The later-work scan excludes this run. A missing file must not rewind a Runner launched
// by an earlier controller. Only this admission's own pre-launch request is harmless.
function unstartedReplacementTarget(db: Db, companyId: string, input: {
  currentRunId: string; targetProviderLeaseId?: string | null; currentLaunchRequestSeq?: number;
}, predecessorRunId: string | null, givenUp: boolean) {
  const { currentRunId, targetProviderLeaseId, currentLaunchRequestSeq } = input;
  if (!targetProviderLeaseId) return sql`false`;
  const otherHolder = db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, companyId), eq(environmentLeases.providerLeaseId, targetProviderLeaseId),
    sql`${environmentLeases.heartbeatRunId} is distinct from ${currentRunId}`));
  const priorStart = db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, currentRunId), executionStartedEventPredicate(),
    currentLaunchRequestSeq === undefined ? undefined : or(ne(heartbeatRunEvents.eventType, PROCESS_START_REQUESTED),
      ne(heartbeatRunEvents.seq, currentLaunchRequestSeq))));
  // Runtime selection can copy the stopped predecessor's identity back onto a retry.
  const unstarted = db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    // A start before this one can have had the new box already, and have fallen there before its turn. The source is given up all the same.
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, currentRunId), givenUp ? undefined : notExists(otherHolder), notExists(priorStart),
    or(and(isNull(heartbeatRuns.processPid), isNull(heartbeatRuns.processGroupId), isNull(heartbeatRuns.processStartedAt)),
      predecessorRunId ? sql`${heartbeatRuns.runnerProfileJson}->>'inheritedProcessIdentityRunId' = ${predecessorRunId}` : undefined)));
  return exists(unstarted);
}

/**
 * A stopped, released lease is retired only when it is a workspace-restore hold
 * that nothing can select for resume: `retain_on_failure` with the hold's own
 * marker, a confirmed stop-and-retain receipt whose state is `stopped`, and no
 * unsaved writer or pending native workspace export bound to the allocation.
 * A stopped `reuse_by_environment` lease stays ambiguous and fails closed.
 */
async function settledRestoreHoldRetiresSource(db: Db, lease: typeof environmentLeases.$inferSelect): Promise<boolean> {
  const marker = lease.metadata?.workspaceRestoreRecovery as { schema?: unknown; runId?: unknown } | undefined;
  if (lease.leasePolicy !== "retain_on_failure" || lease.status !== "released" || !lease.heartbeatRunId
    || marker?.schema !== LEGACY_WORKSPACE_RECOVERY_SCHEMA || marker.runId !== lease.heartbeatRunId) return false;
  // Provider expiry cannot revive the allocation; it only makes the source
  // more final. Every other stop-and-retain receipt check stays strict.
  if (!hasConfirmedSandboxStopAndRetain({ ...lease, expiresAt: null })) return false;
  // Includes the dirty remote writer source (`preparedRemoteWorkspaceSource`).
  return !await nativeWorkspaceExportPendingForLease(db, lease);
}

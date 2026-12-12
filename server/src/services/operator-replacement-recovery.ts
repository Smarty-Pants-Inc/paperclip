import { and, eq, inArray, or, sql } from "drizzle-orm";
import {
  environmentLeases, environments, executionWorkspaceSnapshots, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { notifyDeferredWakesForIssue } from "./deferred-execution-notifications.js";
import { notifyEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { NativeWorkspaceFinalizationBusyError } from "./native-runtime/native-workspace-finalization-ownership.js";
import { loadNativeRunnerCheckpoint } from "./native-runtime/native-runner-checkpoint.js";
import { replacementCheckpointDigest, replacementRecoveryEventsDigest, type ReplacementNoTurn } from "./native-runtime/operator-replacement-proof.js";
import { readFirstTurnQueuedInputReceipt } from "./native-runtime/first-turn-queued-input.js";
import { reconcileUnpublishedReplacement } from "./operator-replacement-abort.js";
import { lockReplacementTask } from "./operator-replacement-acquisition.js";
import { validateReplacementJournal } from "./operator-replacement-journal.js";
import {
  lockReplacementLease, readOperatorReplacement, replacementLeaseFields, unresolvedReplacement, writeOperatorReplacement,
  type OperatorReplacement,
} from "./operator-replacement.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { hasStopOnlyCleanup, prepareHistoricalSandboxStopVerification, prepareSandboxStopAndRetain } from "./sandbox-stop-and-retain.js";
import { releaseUnchangedRemoteWorkspaceWriter } from "./remote-workspace-unchanged-release.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";
import { hasVerifiedWorkspaceRepair, readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { createSystemRecovery, readSystemRecovery } from "./system-recovery-state.js";
import { isRetainedFileHold, NATIVE_NO_REPLAY_HOLD_CAUSE } from "./workspace-recovery-fallback-discovery.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { notifyRoutineExecutionStatus } from "./routine-execution-status-notifications.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";

/**
 * Recover an operator-requested worker replacement. A claim whose
 * workspace was published, or whose
 * target provider may have started, is never returned to ordinary acquisition:
 * it closes `blocked` with `recoveryRunId`, and the existing workspace recovery
 * owner stops the provisional target and proves its files. Settlement then
 * installs the no-turn disposition in one commit, parks unsent input and wakes
 * deferred work, so the task's next ordinary Send resumes the source session.
 */

type RunScope = { companyId: string; runId: string };

export { readReplacementJournal, validateReplacementJournal, type ReplacementJournalVerdict } from "./operator-replacement-journal.js";

const ENDED = ["failed", "cancelled", "interrupted", "timed_out"] as const;
const OPERATOR_REPLACEMENT_STOP_KEY = "operatorReplacementStop";
export const OPERATOR_REPLACEMENT_STOP_UNCONFIRMED_PREFIX = "Worker stop unconfirmed";

/** The receipt that names `runId` as its claimed or failed run, if any. */
async function runReplacement(db: Pick<Db, "select">, scope: RunScope) {
  const rows = await db.select({ receipt: environmentLeases.operatorReplacement }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, scope.companyId),
    sql`${environmentLeases.operatorReplacement}->>'runId' = ${scope.runId}`)).limit(2);
  if (rows.length > 1) throw new Error("operator_replacement_run_ambiguous");
  const move = readOperatorReplacement(rows[0]?.receipt);
  return move && move.companyId === scope.companyId && move.runId === scope.runId ? move : null;
}

type RunRow = typeof heartbeatRuns.$inferSelect;

/** The run ended and no controller or native finalizer still owns it. */
function ownerReleased(run: RunRow | undefined, coordinator: { leaseOwner: string | null; leaseExpiresAt: Date | null } | undefined,
  now = Date.now()) {
  return Boolean(run?.finishedAt && (ENDED as readonly string[]).includes(run.status)
    && (!run.controllerLeaseExpiresAt || run.controllerLeaseExpiresAt.getTime() <= now)
    && (!coordinator?.leaseOwner || !coordinator.leaseExpiresAt || coordinator.leaseExpiresAt.getTime() <= now));
}

/** Published, possibly started, or its workspace already dirty under this
 * run: never provably untouched, so never returned to ordinary acquisition. */
async function startedOrPublished(db: Pick<Db, "select">, move: OperatorReplacement) {
  if (move.workspacePublished) return true;
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, move.companyId), eq(heartbeatRunEvents.runId, move.runId!),
    executionStartedEventPredicate())).limit(1);
  if (started) return true;
  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, move.companyId), eq(executionWorkspaces.id, move.workspaceId)));
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  return Boolean(authority?.dirty && authority.writerRunId === move.runId);
}

/** A claimed move whose run ended after publication, or after its
 * provider may have started, is never returned to ordinary acquisition. It
 * closes blocked with its run as `recoveryRunId`, keeping its pins, its keep
 * and its input IDs, until settlement. */
async function blockStartedReplacement(db: Db, expected: OperatorReplacement) {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    await lockReplacementTask(tx, expected);
    await tx.select({ id: environments.id }).from(environments).where(eq(environments.id, expected.environmentId)).for("update");
    const [coordinator] = await tx.select({ leaseOwner: nativeRunFinalizations.leaseOwner, leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt })
      .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, expected.companyId),
        eq(nativeRunFinalizations.runId, expected.runId!))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, expected.companyId),
      eq(heartbeatRuns.id, expected.runId!))).for("update");
    if (!ownerReleased(run, coordinator)) return false;
    const lease = await lockReplacementLease(tx, expected.companyId, expected.sourceLeaseId);
    const move = readOperatorReplacement(lease.operatorReplacement);
    if (move?.phase !== "claimed" || move.requestId !== expected.requestId || move.runId !== expected.runId) return false;
    if (!await startedOrPublished(tx, move)) return false;
    await writeOperatorReplacement(tx, lease, { ...move, phase: "blocked", recoveryRunId: move.runId,
      reason: move.workspacePublished ? "failed_after_publication" : "failed_after_startup" });
    return true;
  });
}

type TargetState = "stopped" | "destroyed" | "unconfirmed";

function targetState(target: typeof environmentLeases.$inferSelect | undefined): TargetState {
  if (!target || !hasRemoteTerminationReceipt(target)) return "unconfirmed";
  const termination = target.metadata?.remoteExecutionTermination as { state?: unknown } | undefined;
  return termination?.state === "destroyed" ? "destroyed" : "stopped";
}

/** The board sees exactly which worker could not be confirmed
 * stopped and who restores it; the hold never times out into a forced loss. */
export function operatorReplacementStopUnconfirmedAction(evidence: {
  provider: string | null; providerLeaseId: string | null; leaseId: string; runId: string; failedCheck: string;
}) {
  return `${OPERATOR_REPLACEMENT_STOP_UNCONFIRMED_PREFIX}: the replacement worker ${evidence.providerLeaseId ?? "(unknown allocation)"}`
    + ` (${evidence.provider ?? "unknown provider"}, lease ${evidence.leaseId}) of run ${evidence.runId} has no confirmed stop`
    + ` (${evidence.failedCheck}). The environment operator must restore access to that exact worker so cleanup can stop it.`
    + " Paperclip keeps the task's saved files and the agent's session, and continues when the provider confirms the stop.";
}

/** The provisional target's stop is requested as an ordinary stop-only
 * intent on its exact lease; environment cleanup drives it under its attempt
 * fence and re-inspects after a lost answer. Never a destroy. */
async function requestProvisionalStop(db: Db, move: OperatorReplacement) {
  if (!move.targetLeaseId) return;
  await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, move.companyId),
      eq(environmentLeases.id, move.targetLeaseId!))).for("update");
    if (!lease || lease.heartbeatRunId !== move.runId || hasRemoteTerminationReceipt(lease) || hasStopOnlyCleanup(lease)
      || lease.metadata?.pendingCleanupInFlight === true) return;
    if (lease.status === "active") await prepareSandboxStopAndRetain(tx, lease);
    else if (lease.status === "released") await prepareHistoricalSandboxStopVerification(tx, lease);
    else return;
    await notifyEnvironmentCleanup(tx, { companyId: move.companyId, runId: move.runId!, leaseId: lease.id });
  });
}

/** Every hold of the run that the task board may show: open actions and the
 * resolved restore hold that still blocks dispatch. */
async function runHolds(db: Pick<Db, "select">, move: OperatorReplacement) {
  const rows = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, move.companyId),
    eq(issueRecoveryActions.sourceIssueId, move.issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${move.runId!}`));
  return rows.filter(row => ["active", "escalated"].includes(row.status) || isRetainedFileHold(row)
    || (row.status === "resolved" && row.outcome === "blocked"));
}

/** Writes one specific instruction onto every shown hold of the run. A replay
 * of the same instruction changes nothing (canonical comparison, not JSONB
 * key order). Returns how many holds name the run. */
async function writeHoldInstruction(db: Db, move: OperatorReplacement, key: string, recorded: Record<string, unknown>,
  nextAction: string) {
  // The instruction travels with its evidence so an exhausted recovery's
  // display (exhaustedSystemRecoveryAction) shows it too.
  const evidence = { ...recorded, instruction: nextAction };
  const holds = await runHolds(db, move);
  for (const hold of holds) {
    // The board's blocker prefers the recovery's own message, so it carries
    // the same instruction; a stale Retry or fresh-workspace offer never shows.
    const recovery = hold.evidence.workspaceRecovery;
    const hasRecovery = Boolean(recovery && typeof recovery === "object" && !Array.isArray(recovery));
    if (hold.nextAction === nextAction && nativeSha256(hold.evidence[key] ?? null) === nativeSha256(evidence)
      && (!hasRecovery || (recovery as Record<string, unknown>).message === nextAction)) continue;
    const withKey = sql`jsonb_set(${issueRecoveryActions.evidence}, ${`{${key}}`}, ${JSON.stringify(evidence)}::jsonb)`;
    await db.update(issueRecoveryActions).set({ nextAction, updatedAt: new Date(),
      evidence: hasRecovery ? sql`jsonb_set(${withKey}, '{workspaceRecovery,message}', to_jsonb(${nextAction}::text))` : withKey,
    }).where(and(eq(issueRecoveryActions.companyId, move.companyId), eq(issueRecoveryActions.id, hold.id)));
  }
  return holds.length;
}

/** Removes an instruction whose condition no longer holds (the stop is now
 * confirmed), so the board never repeats it. Text that still shows it is
 * replaced by the current state; other text is left alone. */
async function clearHoldInstruction(db: Db, move: OperatorReplacement, key: string, current: string) {
  for (const hold of await runHolds(db, move)) {
    const stale = hold.evidence[key] as { instruction?: unknown } | undefined;
    if (!stale) continue;
    const recovery = hold.evidence.workspaceRecovery as Record<string, unknown> | undefined;
    const showsStale = (text: unknown) => typeof stale.instruction === "string" && text === stale.instruction;
    let evidence = sql`${issueRecoveryActions.evidence} - ${key}::text`;
    if (recovery && typeof recovery === "object" && showsStale(recovery.message)) {
      evidence = sql`jsonb_set(${evidence}, '{workspaceRecovery,message}', to_jsonb(${current}::text))`;
    }
    await db.update(issueRecoveryActions).set({ evidence, updatedAt: new Date(),
      ...(showsStale(hold.nextAction) ? { nextAction: current } : {}) })
      .where(and(eq(issueRecoveryActions.companyId, move.companyId), eq(issueRecoveryActions.id, hold.id)));
  }
}

async function recordStopUnconfirmed(db: Db, move: OperatorReplacement, target: typeof environmentLeases.$inferSelect | undefined) {
  const runId = move.runId!;
  const failedCheck = target?.metadata?.pendingCleanupInFlight ? "stop_in_progress"
    : typeof target?.metadata?.pendingCleanupLastError === "string" ? "provider_stop_refused"
    : target ? "no_provider_stop_receipt" : "target_lease_missing";
  const evidence = { schema: "paperclip.operator-replacement-stop.v1", state: "unconfirmed", provider: target?.provider ?? null,
    providerLeaseId: target?.providerLeaseId ?? move.targetProviderLeaseId ?? null, leaseId: target?.id ?? move.targetLeaseId ?? null,
    runId, failedCheck, operator: "environment_operator", requestId: move.requestId };
  const nextAction = operatorReplacementStopUnconfirmedAction({ provider: evidence.provider, providerLeaseId: evidence.providerLeaseId,
    leaseId: evidence.leaseId ?? "(none)", runId, failedCheck });
  if (await writeHoldInstruction(db, move, OPERATOR_REPLACEMENT_STOP_KEY, evidence, nextAction)) return;
  // No recovery action names the run (its files were already released
  // unchanged): the hold itself is shown on the board, owned by the operator.
  const [open] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, move.companyId), eq(issueRecoveryActions.sourceIssueId, move.issueId),
    inArray(issueRecoveryActions.status, ["active", "escalated"]))).limit(1);
  if (open) {
    logger.warn({ runId, recoveryActionId: open.id }, "Replacement stop unconfirmed; another open recovery action owns the task");
    return;
  }
  await issueRecoveryActionService(db).upsertSourceScoped({ companyId: move.companyId, sourceIssueId: move.issueId,
    kind: "active_run_watchdog", ownerType: "board", returnOwnerAgentId: move.agentId,
    cause: NATIVE_NO_REPLAY_HOLD_CAUSE, fingerprint: `operator-replacement-stop:${runId}`,
    evidence: { runId, [OPERATOR_REPLACEMENT_STOP_KEY]: { ...evidence, instruction: nextAction } }, nextAction,
    maxAttempts: 1, wakePolicy: null, supersedeOnIdentityChange: false });
}

/** The stopped provisional worker's files are not proven yet. While its
 * ordinary recovery still runs this says nothing; once that recovery is
 * exhausted, its specific failure is shown with the repair that unblocks it,
 * on every hold the board may show. Nothing is forced: the hold re-evaluates
 * once a retried recovery saves the files. */
async function recordFilesUnproven(db: Db, move: OperatorReplacement) {
  const runId = move.runId!;
  const exhausted = (await runHolds(db, move)).map(hold => readSystemRecovery(hold.evidence))
    .find(system => system?.state === "exhausted");
  if (!exhausted) return;
  const failure = exhausted.failure?.code ?? "unknown";
  const evidence = { schema: "paperclip.operator-replacement-files.v1", state: "unproven", runId,
    leaseId: move.targetLeaseId ?? null, providerLeaseId: move.targetProviderLeaseId ?? null, failure,
    operator: "environment_operator", requestId: move.requestId };
  await writeHoldInstruction(db, move, "operatorReplacementFiles", evidence,
    `Replacement worker files unproven: the stopped worker ${move.targetProviderLeaseId ?? "(unknown allocation)"}`
      + ` of run ${runId} could not be saved or proven unchanged (${failure}). The environment operator must repair access`
      + " to that exact worker, then retry this recovery so its files can be saved. Paperclip keeps the task's saved work"
      + " and the agent's session, and continues once the files are saved.");
}

/** A provisional replacement owner whose controller cannot be verified keeps
 * its claim; its provider side is still stopped through the target's ordinary
 * stop-only intent, so the provider's own receipt can settle that allocation
 * (and only then may the operator record the original host's containment).
 * Call inside the caller's transaction, after its run and coordinator locks. */
export async function requestReplacementTargetStop(tx: Db, scope: RunScope) {
  const [row] = await tx.select({ move: environmentLeases.operatorReplacement }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, scope.companyId), sql`${environmentLeases.operatorReplacement}->>'runId' = ${scope.runId}`,
    sql`${environmentLeases.operatorReplacement}->>'phase' = 'claimed'`)).limit(1);
  const move = readOperatorReplacement(row?.move);
  if (!move?.targetLeaseId || move.runId !== scope.runId) return false;
  const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, scope.companyId),
    eq(environmentLeases.id, move.targetLeaseId))).for("update");
  if (!lease || lease.heartbeatRunId !== scope.runId || lease.providerLeaseId !== move.targetProviderLeaseId
    || hasRemoteTerminationReceipt(lease) || hasStopOnlyCleanup(lease) || lease.metadata?.pendingCleanupInFlight === true) return false;
  if (lease.status === "active") await prepareSandboxStopAndRetain(tx, lease);
  else if (lease.status === "released") await prepareHistoricalSandboxStopVerification(tx, lease);
  else return false;
  await notifyEnvironmentCleanup(tx, { companyId: scope.companyId, runId: scope.runId, leaseId: lease.id });
  return true;
}

/** The provisional run's durable record holds recovery traffic only, on top of
 * the source's exact record. No checkpoint at all is accepted only while the
 * write-before-send fence was never opened (no command could have been sent). */
async function replacementJournalDigest(db: Pick<Db, "select">, move: OperatorReplacement): Promise<string | null> {
  const r1 = await loadNativeRunnerCheckpoint(db, { companyId: move.companyId, issueId: move.issueId, runId: move.runId! });
  if (!r1) {
    // No record at all proves nothing was sent only if nothing ever ran: the
    // controller writes this record before its first command. Any execution
    // evidence with no record means a reset or loss, which never seals.
    const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, move.companyId), eq(heartbeatRunEvents.runId, move.runId!),
      executionStartedEventPredicate())).limit(1);
    if (started) {
      logger.warn({ runId: move.runId }, "Replacement run has execution evidence but no controller record; the hold stays");
      return null;
    }
    return nativeSha256({ schema: "paperclip.operator-replacement-journal.v1", runId: move.runId, parts: 0 });
  }
  const r0 = await loadNativeRunnerCheckpoint(db, { companyId: move.companyId, issueId: move.issueId, runId: move.sourceRunId });
  if (!r0) return null;
  const verdict = validateReplacementJournal(move, r1, r0);
  if (!verdict.ok) {
    logger.warn({ runId: move.runId, reason: verdict.reason }, "Replacement journal holds more than recovery; the hold stays");
    return null;
  }
  return nativeSha256([...r1.records].sort(([a], [b]) => a.localeCompare(b)));
}

async function ensureFailedWorkspacePreserved(db: Db, run: RunRow) {
  if (run.runtimeMode !== "native" || run.status !== "failed") return;
  try {
    const { preserveNativeFailedWorkspace } = await import("./native-runtime/native-failed-workspace-recovery.js");
    await preserveNativeFailedWorkspace(db, run);
  } catch (error) {
    if (!(error instanceof NativeWorkspaceFinalizationBusyError)) throw error;
  }
}

/**
 * Settle one unresolved hold once its owner released, the
 * provisional target is stopped (its files proven by an unchanged release or a
 * verified save) or proven gone (its writer released unchanged here under the
 * recovery-only proof), and the journal holds recovery traffic only.
 */
async function settleReplacementHold(db: Db, expected: OperatorReplacement): Promise<void> {
  const runId = expected.runId!;
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, expected.companyId),
    eq(heartbeatRuns.id, runId)));
  const [coordinator] = await db.select({ leaseOwner: nativeRunFinalizations.leaseOwner, leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt })
    .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, expected.companyId),
      eq(nativeRunFinalizations.runId, runId)));
  if (!run || !ownerReleased(run, coordinator)) return;
  const [target] = expected.targetLeaseId ? await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, expected.companyId), eq(environmentLeases.id, expected.targetLeaseId))) : [];
  const state = targetState(target);
  if (state === "unconfirmed") {
    await ensureFailedWorkspacePreserved(db, run);
    await requestProvisionalStop(db, expected);
    await recordStopUnconfirmed(db, expected, target);
    return;
  }
  // A stopped target keeps its files: only an unchanged release or a verified
  // save proves them. The ordinary workspace recovery owner produces either.
  // The stop is confirmed now: an earlier unconfirmed-stop instruction goes.
  await clearHoldInstruction(db, expected, OPERATOR_REPLACEMENT_STOP_KEY, "The replacement worker stopped. Paperclip is saving"
    + " its files and keeps the task's saved work and the agent's session; nothing restarts the task by itself.");
  if (state === "stopped" && !await hasVerifiedWorkspaceRepair(db, run)) {
    await ensureFailedWorkspacePreserved(db, run);
    await recordFilesUnproven(db, expected);
    return;
  }
  const journalDigest = await replacementJournalDigest(db, expected);
  if (!journalDigest) return;

  const settled = await db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    await lockReplacementTask(tx, expected);
    await tx.select({ id: environments.id }).from(environments).where(eq(environments.id, expected.environmentId)).for("update");
    const [owner] = await tx.select({ leaseOwner: nativeRunFinalizations.leaseOwner, leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt })
      .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, expected.companyId),
        eq(nativeRunFinalizations.runId, runId))).for("update");
    // Both runs in ID order, before the workspace and leases.
    const runs = await tx.select({ run: heartbeatRuns, digest: replacementCheckpointDigest(sql`${heartbeatRuns.runnerProfileJson}`) })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, expected.companyId),
        inArray(heartbeatRuns.id, [runId, expected.sourceRunId]))).orderBy(heartbeatRuns.id).for("update", { of: heartbeatRuns });
    const locked = runs.find(row => row.run.id === runId)?.run;
    const predecessor = runs.find(row => row.run.id === expected.sourceRunId);
    if (!ownerReleased(locked, owner) || locked!.runnerProfileJson?.operatorReplacementNoTurn != null) return false;
    const [workspace] = await tx.select().from(executionWorkspaces).where(and(
      eq(executionWorkspaces.companyId, expected.companyId), eq(executionWorkspaces.id, expected.workspaceId))).for("update");
    const leases = await tx.select(replacementLeaseFields).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, expected.companyId),
      inArray(environmentLeases.id, [expected.sourceLeaseId, ...(expected.targetLeaseId ? [expected.targetLeaseId] : [])])))
      .orderBy(environmentLeases.id).for("update");
    const source = leases.find(lease => lease.id === expected.sourceLeaseId);
    const lockedTarget = leases.find(lease => lease.id === expected.targetLeaseId);
    const move = readOperatorReplacement(source?.operatorReplacement);
    if (!source || !workspace || !move || nativeSha256(move) !== nativeSha256(expected)
      || move.phase !== "blocked" || move.recoveryRunId !== runId || targetState(lockedTarget) !== state) return false;
    // Recheck under the locks. Any contradiction keeps the hold.
    // The dispatch fence never opened and no first turn sealed its input.
    if (locked!.resultJson?.firstTurnDispatchCommitted || readFirstTurnQueuedInputReceipt(locked!)) return false;
    // The receipt is the pinned target's own: exact lease, run and allocation.
    if (!lockedTarget || lockedTarget.id !== move.targetLeaseId || lockedTarget.heartbeatRunId !== runId
      || !move.targetProviderLeaseId || lockedTarget.providerLeaseId !== move.targetProviderLeaseId
      || lockedTarget.provider !== source.provider) return false;
    // The source's saved checkpoint and the pinned snapshot are unchanged.
    const [snapshot] = await tx.select({ status: executionWorkspaceSnapshots.status }).from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, expected.companyId), eq(executionWorkspaceSnapshots.id, move.snapshotId),
      eq(executionWorkspaceSnapshots.executionWorkspaceId, move.workspaceId)));
    if (predecessor?.run.status !== "succeeded" || predecessor.digest !== move.sourceCheckpointDigest
      || snapshot?.status !== "committed") return false;

    // Files: still held by this writer only when the target is gone; release
    // it unchanged under the recovery-only proof. Otherwise the stopped
    // target's files were already proven above.
    const authority = readRemoteWorkspaceAuthority(workspace.metadata);
    if (authority?.writerRunId === runId) {
      if (state !== "destroyed" || authority.epoch !== move.epoch || authority.snapshotId !== move.snapshotId
        || authority.location?.leaseId !== move.targetLeaseId || authority.location?.providerLeaseId !== move.targetProviderLeaseId) return false;
      const released = await releaseUnchangedRemoteWorkspaceWriter(transaction, { workspace, authority,
        callerOwnsWriter: true, allowWithRequiredWorkspaceRecovery: true, wakeWaiters: false, recoveryOnlyRunId: runId });
      if (!released) return false;
    }
    const recoveryEventsDigest = await replacementRecoveryEventsDigest(tx, expected.companyId, runId);
    if (!recoveryEventsDigest || !move.backup.manifestSha256) return false;
    const noTurn: ReplacementNoTurn = { schema: "paperclip.operator-replacement-no-turn.v1", requestId: move.requestId,
      runId, sourceRunId: move.sourceRunId, sourceLeaseId: move.sourceLeaseId, sourceCheckpointDigest: move.sourceCheckpointDigest,
      manifestSha256: move.backup.manifestSha256, journalDigest, recoveryEventsDigest };
    const now = new Date();
    await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`jsonb_set(coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb), '{operatorReplacementNoTurn}', ${JSON.stringify(noTurn)}::jsonb)`,
      updatedAt: now,
    }).where(and(eq(heartbeatRuns.companyId, expected.companyId), eq(heartbeatRuns.id, runId)));
    // The stopped provisional worker goes to ordinary cleanup with its stop
    // evidence. A destroyed one is already gone: no second cleanup.
    if (lockedTarget && state === "stopped" && lockedTarget.status !== "pending_cleanup") {
      await tx.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed",
        failureReason: "operator_replacement_recovered", updatedAt: now })
        .where(and(eq(environmentLeases.id, lockedTarget.id), eq(environmentLeases.companyId, expected.companyId)));
    }
    const keep = source.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as Record<string, unknown> | undefined;
    if (keep?.runId === runId && keep.replacementLeaseId === move.targetLeaseId) {
      await tx.update(environmentLeases).set({
        metadata: sql`${environmentLeases.metadata} - ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}::text`,
      }).where(eq(environmentLeases.id, source.id));
    }
    // The provisional run's own file holds end with this proof: its files were
    // the saved version (released unchanged or saved), and no turn ran. That
    // includes a no-replay hold recorded resolved-but-blocked, which otherwise
    // keeps gating dispatch, and the task's Blocked status that hold set.
    const holds = await tx.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, expected.companyId), eq(issueRecoveryActions.sourceIssueId, expected.issueId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`)).for("update");
    const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, expected.companyId), eq(issues.id, expected.issueId)));
    let releaseBlocked = false;
    for (const hold of holds) {
      const open = ["active", "escalated"].includes(hold.status);
      if (!open && !isRetainedFileHold(hold)) continue;
      if (task && hold.cause === NATIVE_NO_REPLAY_HOLD_CAUSE && holdOwnsBlockedStatus(hold, task, locked!)) releaseBlocked = true;
      const prior = readWorkspaceRecovery(hold.evidence);
      const { automaticRecovery: _released, ...evidence } = hold.evidence;
      // Complete the hold's recovery generation with a new revision, so an
      // attempt still in flight on the old generation can no longer record a
      // failure, fallback or handoff over this settlement (its CAS fails).
      // A hold that never had a generation gets a completed one, so a later
      // adoption cannot reopen it as fresh recovery work.
      const system = readSystemRecovery(hold.evidence) ?? { ...createSystemRecovery(runId), revision: -1 };
      if (system.state !== "complete" || system.revision < 0) {
        evidence.systemRecovery = { ...system, revision: system.revision + 1, state: "complete", phase: "reconcile_effects",
          nextAttemptAt: null };
      }
      await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
        ownerType: "system", ownerAgentId: null, ownerUserId: null, nextAction: "Saved work recovered.",
        resolutionNote: "operator_replacement_settled_without_turn", wakePolicy: null, monitorPolicy: null,
        evidence: { ...evidence,
          workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts",
            attempt: prior?.attempt ?? 0, attemptLimit: prior?.attemptLimit ?? 6, requestIds: prior?.requestIds ?? [], retryable: false },
          operatorReplacementSettlement: { schema: "paperclip.operator-replacement-settlement.v1", requestId: move.requestId,
            runId, target: state, recordedAt: now.toISOString() } },
      }).where(and(eq(issueRecoveryActions.companyId, expected.companyId), eq(issueRecoveryActions.id, hold.id)));
    }
    if (task && releaseBlocked) {
      await tx.update(issues).set({ status: "todo", unblockDescriptor: null, blockedTransitionAt: null,
        blockedOwnerNotifiedAt: null, updatedAt: now }).where(eq(issues.id, task.id));
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
      await notifyStatusCardIssueChange(tx, expected.companyId);
      await notifyRoutineExecutionStatus(tx, task.id, expected.companyId);
    }
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
    const { recoveryRunId: _settled, ...rest } = move;
    await writeOperatorReplacement(tx, await lockReplacementLease(tx, expected.companyId, source.id),
      { ...rest, phase: "blocked", noTurn });
    await notifyEnvironmentCleanup(tx, { companyId: expected.companyId, runId, leaseId: lockedTarget?.id });
    return true;
  });
  if (!settled) return;
  // Park the move's unsent input for the next ordinary opening, then let the
  // task's deferred work proceed. Neither step sends anything by itself.
  const { requeueNativePreDispatchInput } = await import("./native-runtime/native-predispatch-input.js");
  await requeueNativePreDispatchInput(db, { id: runId, companyId: expected.companyId });
  await db.transaction(async tx => notifyDeferredWakesForIssue(tx, { companyId: expected.companyId, issueId: expected.issueId }));
}

/**
 * Idempotent. Does nothing unless `runId` holds a replacement claim. A claimed,
 * unpublished move whose run ended goes to `reconcileUnpublishedReplacement`
 * instead. A claimed move that may have started closes `blocked` with
 * `recoveryRunId`. An unresolved hold settles once its owner released,
 * the target is stopped or proven gone, and the files are proven;
 * an unconfirmed stop stays visibly held. A committed move, including
 * one with publication pending, is never touched here.
 */
export async function reconcileOperatorReplacement(db: Db, input: RunScope): Promise<void> {
  let move = await runReplacement(db, input);
  if (!move) return;
  if (move.phase === "claimed") {
    if (!move.workspacePublished && await reconcileUnpublishedReplacement(db, input)) return;
    if (!await blockStartedReplacement(db, move)) return;
    move = await runReplacement(db, input);
  }
  if (move?.phase !== "blocked" || move.recoveryRunId !== input.runId) return;
  await settleReplacementHold(db, move);
}

/** Whether `runId` is the failed run of an unresolved replacement hold. Its
 * recovery is owned here: no generic fallback or fresh continuation settles it. */
export async function isUnresolvedReplacementRun(db: Pick<Db, "select">, input: RunScope) {
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), unresolvedReplacement,
    sql`${environmentLeases.operatorReplacement}->>'recoveryRunId' = ${input.runId}`)).limit(1);
  return Boolean(row);
}

/** Claimed moves whose run ended, and every unresolved hold, for the execution
 * finalization worker's discovery. */
export async function findOutstandingOperatorReplacements(db: Pick<Db, "select">, limit: number): Promise<RunScope[]> {
  const rows = await db.select({ companyId: environmentLeases.companyId, runId: sql<string>`${environmentLeases.operatorReplacement}->>'runId'` })
    .from(environmentLeases).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, environmentLeases.companyId),
      sql`${heartbeatRuns.id}::text = ${environmentLeases.operatorReplacement}->>'runId'`))
    .where(or(unresolvedReplacement, and(sql`${environmentLeases.operatorReplacement}->>'phase' = 'claimed'`,
      inArray(heartbeatRuns.status, [...ENDED]), sql`${heartbeatRuns.finishedAt} is not null`)))
    .limit(limit);
  return rows.filter(row => typeof row.runId === "string");
}

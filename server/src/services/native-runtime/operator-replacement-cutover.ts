import { and, eq, inArray, sql } from "drizzle-orm";
import { companies, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, readRemoteWorkspaceRunReference } from "@paperclipai/shared";
import { crashPoint } from "@paperclipai/shared/crash-points";
import { readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";
import { inspectDurablePrpCheckpointHeader, type PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { lockClaimedAllocations, lockReplacementLease, readOperatorReplacement, writeOperatorReplacement,
  type OperatorReplacement } from "../operator-replacement.js";
import { readUnchangedBaseline } from "../remote-workspace-unchanged-baseline.js";
import { retireReplacedReusableSandboxLease, REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "../reusable-sandbox-resume-replacement.js";
import { nativeSha256 } from "./canonical.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { hasLaterNativeBackupWork } from "./native-retired-backup-source.js";
import { loadNativeRunnerCheckpoint, lockNativeRunnerCheckpointOwner, type NativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { noTurnOrResult, replacementCheckpointDigest } from "./operator-replacement-proof.js";
import { publishPendingProviderPack } from "./remote-provider-pack-authority.js";

export type ReplacementOwner = NativeRunnerCheckpointOwner & { attempt: number };
type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

// A provisional owner may ONLY recover the previous session. Once the cutover
// commits a restarted owner may finish publication, never reselect a source.
export async function executionReplacement(db: Db, companyId: string, runId: string) {
  const rows = await db.select({ receipt: environmentLeases.operatorReplacement }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, companyId), sql`${environmentLeases.operatorReplacement}->>'runId' = ${runId}`)).limit(2);
  if (rows.length > 1) throw new Error("operator_replacement_run_ambiguous");
  const move = readOperatorReplacement(rows[0]?.receipt);
  if (move && (move.companyId !== companyId || move.runId !== runId || move.recoveryRunId)) {
    throw new Error("operator_replacement_recovery_required");
  }
  return move?.phase === "claimed" || move?.phase === "committed" ? move : null;
}

function liveOwner(owner: ReplacementOwner) {
  return sql`exists (select 1 from native_run_finalizations c where c.company_id = ${owner.companyId}
    and c.issue_id = ${owner.issueId} and c.run_id = ${owner.runId} and c.phase = 'observed' and c.result_id is null
    and c.controller_boot_id = ${owner.bootId} and c.controller_generation = ${owner.generation}
    and c.attempt = ${owner.attempt} and c.lease_owner = ${owner.leaseOwner} and c.lease_expires_at > clock_timestamp())`;
}

/** Already holding the task. The ordinary first-turn reservation takes the
 * run lock next, so lock the coordinator here and test its lease in the CAS. */
export async function replacementSealGuard(tx: Transaction, owner: ReplacementOwner, move: OperatorReplacement) {
  await lockNativeRunnerCheckpointOwner(tx, owner);
  return and(liveOwner(owner), sql`exists (select 1 from environment_leases l where l.company_id = ${owner.companyId}
    and l.id = ${move.sourceLeaseId} and l.issue_id = ${owner.issueId} and l.operator_replacement->>'requestId' = ${move.requestId}
    and l.operator_replacement->>'runId' = ${owner.runId} and l.operator_replacement->>'phase' = 'committed'
    and l.operator_replacement->'publicationPending' = 'false'::jsonb)`);
}

async function lockExecution(tx: Transaction, owner: ReplacementOwner, expected: OperatorReplacement, pending: boolean) {
  if (owner.companyId !== expected.companyId || owner.issueId !== expected.issueId || owner.runId !== expected.runId
    || owner.authorityRunId !== owner.runId || (!pending && owner.bootId !== expected.controllerBootId)) {
    throw new Error("operator_replacement_owner_changed");
  }
  await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, owner.companyId)).for("update");
  const [issue] = await tx.select({ run: issues.executionRunId, agent: issues.assigneeAgentId }).from(issues)
    .where(and(eq(issues.companyId, owner.companyId), eq(issues.id, owner.issueId))).for("update");
  const [environment] = await tx.select({ config: environments.config }).from(environments)
    .where(eq(environments.id, expected.environmentId)).for("update");
  if (!issue || !environment || (!pending && (issue.run !== owner.runId || issue.agent !== expected.agentId
    || nativeSha256(environment.config) !== expected.configDigest))) throw new Error("operator_replacement_context_changed");
  const coordinator = await lockNativeRunnerCheckpointOwner(tx, owner);
  if (coordinator.phase !== "observed" || coordinator.resultId || coordinator.leaseOwner !== owner.leaseOwner) {
    throw new Error("operator_replacement_owner_changed");
  }
  const runs = await tx.select({ id: heartbeatRuns.id, contextSnapshot: heartbeatRuns.contextSnapshot,
    profile: heartbeatRuns.runnerProfileJson, result: heartbeatRuns.resultJson,
    status: heartbeatRuns.status, digest: replacementCheckpointDigest(sql`${heartbeatRuns.runnerProfileJson}`) }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, owner.companyId), eq(heartbeatRuns.agentId, expected.agentId),
      eq(heartbeatRuns.nativeSessionId, expected.sessionId), eq(heartbeatRuns.nativeIssueId, owner.issueId),
      eq(heartbeatRuns.driverKind, "pi_rpc"), inArray(heartbeatRuns.id, [owner.runId, expected.sourceRunId])))
    .orderBy(heartbeatRuns.id).for("update");
  const run = runs.find(r => r.id === owner.runId), previous = runs.find(r => r.id === expected.sourceRunId);
  const ref = readRemoteWorkspaceRunReference(run?.profile?.remoteWorkspace);
  if (run?.status !== "running" || run.result?.firstTurnDispatchCommitted || readFirstTurnQueuedInputReceipt(run)
    || ref?.state !== "prepared" || ref.snapshotId !== expected.snapshotId
    || ref.workspaceId !== expected.workspaceId || ref.epoch !== expected.epoch || ref.leaseId !== expected.targetLeaseId
    || ref.providerLeaseId !== expected.targetProviderLeaseId || ref.remoteCwd !== expected.remoteCwd
    || (!pending && (previous?.status !== "succeeded" || previous.digest !== expected.sourceCheckpointDigest
      || run.result?.personStop || run.result?.personStopHeld || run.result?.startupCancellation || run.result?.nativeCancellation))) {
    throw new Error("operator_replacement_run_changed");
  }
  const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, owner.companyId),
    eq(executionWorkspaces.id, expected.workspaceId))).for("update");
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata), baseline = readUnchangedBaseline(workspace?.metadata);
  if (!authority?.dirty || authority.writerRunId !== owner.runId || authority.epoch !== expected.epoch
    || authority.snapshotId !== expected.snapshotId || authority.location?.environmentId !== expected.environmentId
    || authority.location.leaseId !== expected.targetLeaseId || authority.location.providerLeaseId !== expected.targetProviderLeaseId
    || authority.location.remoteCwd !== expected.remoteCwd
    || baseline?.runId !== owner.runId || baseline.epoch !== expected.epoch || baseline.snapshotId !== expected.snapshotId
    || baseline.releasedAt) throw new Error("operator_replacement_workspace_changed");
  const [allowed] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, owner.runId), liveOwner(owner), noTurnOrResult()));
  if (!allowed) throw new Error("operator_replacement_dispatch_not_closed");
}

async function verifyClaim(tx: Transaction, owner: ReplacementOwner, expected: OperatorReplacement) {
  await lockExecution(tx, owner, expected, false);
  const pair = await lockClaimedAllocations(tx as unknown as Db, expected);
  const { source, target, move } = pair;
  if (!move.workspacePublished || nativeSha256(move) !== nativeSha256(expected)
    || nativeSha256(source.metadata?.nativeHarnessBackup) !== nativeSha256(move.backup)
    || await hasLaterNativeBackupWork(tx, { companyId: owner.companyId, sourceLeaseId: source.id,
      stamp: move.backup, currentRunId: owner.runId })) throw new Error("operator_replacement_source_changed");
  // Publication replaces the allocation base on the lease with the prepared workspace path.
  if (target.metadata?.remoteCwd !== move.remoteCwd) throw new Error("operator_replacement_allocation_changed");
  return pair;
}

export async function admitReplacementLaunch(db: Db, owner: ReplacementOwner, move: OperatorReplacement) {
  await db.transaction(async tx => {
    await verifyClaim(tx, owner, move);
    const [live] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, owner.runId), liveOwner(owner)));
    if (!live) throw new Error("operator_replacement_owner_changed");
  });
}

async function targetCheckpoint(tx: Transaction, owner: ReplacementOwner, move: OperatorReplacement) {
  const checkpoint = await loadNativeRunnerCheckpoint(tx, owner);
  const identity = checkpoint && inspectDurablePrpCheckpointHeader(checkpoint.records.get("header") ?? "");
  if (!checkpoint || !identity || !move.binding || checkpoint.runId !== owner.runId || identity.runId !== owner.runId
    || identity.runnerInstanceId !== move.runnerInstanceId || identity.normalizedSessionId !== move.sessionId
    || identity.environmentLeaseId !== move.binding.environmentLeaseId || !checkpoint.recoveryEvidence.authenticatedConnectionCount
    || checkpoint.runnerDigest !== move.target?.runnerArtifact.digest || checkpoint.runnerVersion !== move.target.runnerArtifact.version) {
    throw new Error("operator_replacement_target_checkpoint_missing");
  }
  const ack: unknown = JSON.parse(checkpoint.records.get("cursor") ?? "null")?.ackedSourceSeq;
  // The cold launch rotated the PRP authority to this run: its cursor counts
  // in a new space and is never compared with the source's.
  if (typeof ack !== "number" || !Number.isSafeInteger(ack) || ack < 0) {
    throw new Error("operator_replacement_target_cursor_changed");
  }
  return { checkpoint, runId: owner.runId, identityDigest: nativeSha256(identity), ack,
    checkpointDigest: nativeSha256([...checkpoint.records].sort(([a], [b]) => a.localeCompare(b))) };
}

export async function commitReplacement(db: Db, owner: ReplacementOwner, expected: OperatorReplacement,
  live: PersistedNativeSession) {
  if (live.identity.runId !== owner.runId || live.identity.companyId !== owner.companyId || live.identity.issueId !== owner.issueId
    || live.identity.agentId !== expected.agentId || live.identity.sessionId !== expected.sessionId || !live.sessionId
    || live.providerSessionId !== expected.providerSessionId || live.activeTurnId || live.semanticResult) {
    throw new Error("operator_replacement_session_changed");
  }
  crashPoint("native.replacement.after_resume_before_commit");
  try {
    return await db.transaction(async tx => {
      const scoped = tx as unknown as Db;
      const { move, source, target } = await verifyClaim(tx, owner, expected);
      const restored = readNativeHarnessBackupStamp(target.metadata?.nativeHarnessBackup, move.targetProviderLeaseId!);
      if (!restored || nativeSha256({ ...restored, authorizedProviderLeaseId: move.sourceProviderLeaseId }) !== nativeSha256(move.backup)) {
        throw new Error("operator_replacement_backup_not_restored");
      }
      const { runId, identityDigest, ack, checkpointDigest } = await targetCheckpoint(tx, owner, move);
      const retired = await retireReplacedReusableSandboxLease({ db: scoped, lease: source, companyId: owner.companyId,
        heartbeatRunId: owner.runId, operatorRequestId: move.requestId });
      if (retired !== "pending_cleanup") throw new Error("operator_replacement_retirement_refused");
      await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}::text` })
        .where(eq(environmentLeases.id, source.id));
      const updated = await writeOperatorReplacement(scoped, await lockReplacementLease(scoped, owner.companyId, source.id),
        { ...move, phase: "committed", publicationPending: true, targetCheckpoint: { runId, identityDigest, ack, checkpointDigest, driverSessionId: live.sessionId } }, liveOwner(owner));
      return readOperatorReplacement(updated.operatorReplacement)!;
    });
  } catch (error) {
    // A missing commit reply is not a failed move. Read once; never run a
    // second retirement or start a second worker.
    const persisted = await executionReplacement(db, owner.companyId, owner.runId);
    if (persisted?.requestId !== expected.requestId || persisted.phase !== "committed") throw error;
    return persisted;
  }
}

export async function finishReplacementPublication(db: Db, owner: ReplacementOwner, expected: OperatorReplacement,
  root: string, checkProjection: (identityDigest: string, ack: number) => void, restart = false) {
  const { binding, previous, target, targetCheckpoint: proof } = expected;
  if (expected.phase !== "committed" || !expected.publicationPending || !binding || !previous || !target || !proof
    || target.manifest.digest !== expected.packDigest) throw new Error("operator_replacement_publication_invalid");
  const fence = (clear: boolean) => db.transaction(async tx => {
    await lockExecution(tx, owner, expected, true);
    const scoped = tx as unknown as Db;
    const lease = await lockReplacementLease(scoped, owner.companyId, expected.sourceLeaseId);
    const current = readOperatorReplacement(lease.operatorReplacement);
    const checkpoint = await targetCheckpoint(tx, owner, expected);
    if (!current || nativeSha256(current) !== nativeSha256(expected) || checkpoint.identityDigest !== proof.identityDigest
      || checkpoint.ack < proof.ack) throw new Error("operator_replacement_publication_changed");
    if (clear) await writeOperatorReplacement(scoped, lease, { ...current, publicationPending: false }, liveOwner(owner));
    return checkpoint;
  });
  if (!restart) crashPoint("native.replacement.after_commit_before_publication");
  const checkpoint = await fence(false);
  if (restart) checkpoint.checkpoint.restoreSessionDirectory(root);
  checkProjection(checkpoint.identityDigest, checkpoint.ack);
  publishPendingProviderPack({ stateDirectory: root, binding, previous, target });
  checkProjection(checkpoint.identityDigest, checkpoint.ack);
  await fence(true);
  crashPoint("native.replacement.after_publication_before_dispatch");
}

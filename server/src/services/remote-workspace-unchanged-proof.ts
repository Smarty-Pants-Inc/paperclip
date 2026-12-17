import { and, eq, inArray, sql } from "drizzle-orm";
import {
  executionWorkspaceRepositories, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations,
  nativeRunnerCheckpoints, nativeRunResults, workspaceOperations, type Db,
} from "@paperclipai/db";
import { hasWorkspaceRestoreFailure, remoteWorkspaceRunReferenceSchema, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { runOwnerFenceHeldSql } from "./remote-workspace-writer-hold.js";
import { carriesInheritedRunnerIdentity } from "./native-runtime/native-inherited-runner-retry.js";
import { PROVIDER_TURN_EVENT_TYPES, readFailedBeforeProviderTurnRecord, REFUSED_TURN_COMMAND_CAUSE,
  STARTUP_REFUSED_SESSION_CAUSE } from "./native-runtime/failed-before-provider-turn.js";
import { stoppedFollowerDidNoProviderWork } from "./native-runtime/stopped-follower.js";
import { inheritedSessionId } from "./native-runtime/refused-turn-follower.js";
import { readUnchangedBaseline, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA,
  type UnchangedBaseline } from "./remote-workspace-unchanged-baseline.js";

export { readUnchangedBaseline, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA, type UnchangedBaseline };

type Workspace = Pick<typeof executionWorkspaces.$inferSelect, "id" | "companyId" | "metadata">;
type Repository = { id: string; relativePath: string; repoUrl: string; ref: string | null; pinnedCommit?: string };

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};


/** Operations that cannot change the saved files: a restore writes exactly the
 * saved version, and finalize and recovery rows are receipts that wrap a save
 * (whose own snapshot operation is still counted). */
const FILE_NEUTRAL_OPERATION_PHASES = ["remote_workspace_restore", "workspace_finalize", "workspace_recovery"];
/** Terminal states of a run that ended without a result. */
const ENDED_WITHOUT_RESULT = ["failed", "cancelled", "interrupted", "timed_out"];

export type UnchangedProofRefusal =
  | "baseline_missing" | "authority_mismatch" | "writer_not_ended" | "writer_owner_live" | "workspace_recovery_required"
  | "process_recorded" | "reference_mismatch" | "provider_session_started" | "execution_recorded" | "result_recorded"
  | "runner_commanded" | "workspace_operation_recorded" | "repository_unsaved" | "predecessor_save_unsettled";

/**
 * The executor's own durable record that this run's controller never acquired
 * its runner's connection endpoint, and that the run has no provider session,
 * provider event or checkpoint. The runner was launched but received no
 * command, which is narrower than the runner ledger's no-provider-turn proof.
 * A deploy that then ended the run must not hold the task for files nothing
 * could have written. Any other startup failure keeps today's save.
 */
async function runnerEndpointNeverAcquired(tx: Pick<Db, "select">, run: { id: string; companyId: string }) {
  const [coordinator] = await tx.select({ failureDetail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  const detail = object(coordinator?.failureDetail);
  return detail.originalFailureCode === "runner_ingress_acquisition_failed"
    && Object.keys(object(detail.runnerIngressFailure)).length > 0 && detail.recoveryMode === "bootstrap_retry"
    && detail.providerSessionEstablished === false && detail.providerEventsExist === false
    && detail.checkpointExists === false;
}

/**
 * Whether the ended writer of `authority` provably left its files exactly as
 * the saved version it started from. The caller holds the workspace row lock.
 * Any missing, ambiguous or older-release evidence refuses; a refusal keeps
 * today's full save.
 */
export async function proveRemoteWorkspaceUnchanged(tx: Pick<Db, "select">, input: {
  workspace: Workspace; authority: RemoteWorkspaceAuthority;
  /** The caller owns the writer's finalization, so its own fence is expected. */
  callerOwnsWriter?: boolean;
  /** The caller is the recovery/save path itself and will settle any restore hold. */
  allowWithRequiredWorkspaceRecovery?: boolean;
  /** Only where a failed run's restore hold is first created: a native run that never sent its Runner a command
   * changed nothing after its own initial save (see neverRan). */
  excuseNeverRanInitialSave?: boolean;
  isSavedRepository: (repository: Repository) => boolean;
}): Promise<{ proven: true; baseline: UnchangedBaseline; excused?: "never_ran_initial_save" }
  | { proven: false; reason: UnchangedProofRefusal }> {
  const { workspace, authority } = input;
  const runId = authority.writerRunId;
  const baseline = readUnchangedBaseline(workspace.metadata);
  if (!baseline || baseline.releasedAt || !runId || baseline.runId !== runId) return { proven: false, reason: "baseline_missing" };
  if (!authority.dirty || !authority.location || authority.epoch !== baseline.epoch || authority.snapshotId !== baseline.snapshotId)
    return { proven: false, reason: "authority_mismatch" };

  const [run] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    nativeSessionId: heartbeatRuns.nativeSessionId, createdAt: heartbeatRuns.createdAt,
    status: heartbeatRuns.status, processPid: heartbeatRuns.processPid,
    processGroupId: heartbeatRuns.processGroupId, processStartedAt: heartbeatRuns.processStartedAt,
    sessionIdAfter: heartbeatRuns.sessionIdAfter, resultJson: heartbeatRuns.resultJson,
    runnerProfileJson: heartbeatRuns.runnerProfileJson, runtimeMode: heartbeatRuns.runtimeMode, error: heartbeatRuns.error,
    errorCode: heartbeatRuns.errorCode,
    ownerFenceHeld: runOwnerFenceHeldSql() }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, workspace.companyId), eq(heartbeatRuns.id, runId)));
  if (!run || !ENDED_WITHOUT_RESULT.includes(run.status)) return { proven: false, reason: "writer_not_ended" };
  if (!input.callerOwnsWriter && run.ownerFenceHeld) return { proven: false, reason: "writer_owner_live" };
  // Never steal an epoch out from under an existing workspace restore hold:
  // advancing the workspace to a newer epoch breaks the hold's source binding
  // with workspace_reference_mismatch. Only the save/recovery path itself may
  // fast-path an unchanged writer that already carries a restore hold.
  if (!input.allowWithRequiredWorkspaceRecovery
    && (hasRequiredWorkspaceRecovery(run.resultJson) || hasWorkspaceRestoreFailure(run.resultJson))) {
    return { proven: false, reason: "workspace_recovery_required" };
  }
  const failedBeforeTurn = readFailedBeforeProviderTurnRecord(run.runnerProfileJson);
  // A follow-up stopped before its first turn has the same proof in its own journal.
  const stoppedFollower = failedBeforeTurn === null
    && await stoppedFollowerDidNoProviderWork(tx, { companyId: workspace.companyId, runId }) !== null;
  const beforeProviderTurn = failedBeforeTurn !== null || stoppedFollower
    || await runnerEndpointNeverAcquired(tx, run);
  // A recorded provider session is the run's own, except the session a warm follow-up inherited: when the
  // controller refused its turn before sending it (refused-turn-follower.ts), or when a Stop ended it before any
  // provider work and its rebound checkpoint had already recorded that inherited session (stopped-follower.ts).
  if (run.sessionIdAfter !== null && ((failedBeforeTurn?.technicalCause !== REFUSED_TURN_COMMAND_CAUSE && !stoppedFollower)
    || run.sessionIdAfter !== await inheritedSessionId(tx, workspace.companyId, runId, run.runnerProfileJson)))
    return { proven: false, reason: "process_recorded" };
  if (!beforeProviderTurn && (run.processPid !== null || run.processGroupId !== null || run.processStartedAt !== null)
    && !await carriesInheritedRunnerIdentity(tx, run)) return { proven: false, reason: "process_recorded" };
  const profile = object(run.runnerProfileJson);
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(profile.remoteWorkspace);
  if (profile.nativeWorkspaceSync != null || !reference.success || reference.data.state !== "prepared"
    || reference.data.workspaceId !== workspace.id || reference.data.epoch !== authority.epoch
    || reference.data.snapshotId !== authority.snapshotId || reference.data.leaseId !== authority.location.leaseId
    || reference.data.remoteCwd !== authority.location.remoteCwd) return { proven: false, reason: "reference_mismatch" };
  // A rebound admission checkpoint may name this run; it proves nothing ran
  // only while it holds no turn, result or terminal state of its own.
  const checkpoint = object(profile.sessionCheckpoint);
  if (object(checkpoint.identity).runId === runId && (checkpoint.activeTurnId != null || checkpoint.semanticResult != null
    || checkpoint.terminal != null || (checkpoint.terminalTurns != null
      && (!Array.isArray(checkpoint.terminalTurns) || checkpoint.terminalTurns.length > 0))))
    return { proven: false, reason: "provider_session_started" };

  const [event] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, workspace.companyId), eq(heartbeatRunEvents.runId, runId),
    beforeProviderTurn ? inArray(heartbeatRunEvents.eventType, PROVIDER_TURN_EVENT_TYPES) : executionStartedEventPredicate())).limit(1);
  if (event) return { proven: false, reason: "execution_recorded" };
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, workspace.companyId), eq(nativeRunResults.runId, runId))).limit(1);
  if (result) return { proven: false, reason: "result_recorded" };
  // The controller writes this checkpoint before every runner command.
  const [commanded] = await tx.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, workspace.companyId), eq(nativeRunnerCheckpoints.runId, runId))).limit(1);
  if (commanded && !beforeProviderTurn) return { proven: false, reason: "runner_commanded" };
  // Never ran: the controller writes a checkpoint before every Runner command and none exists, and no command can
  // be journaled later, because checkpoint writes are fenced on the coordinator's lease and it is terminal with no
  // lease owner. That holds because a remote workspace's initial save needs a remote target
  // (requireRemoteWorkspaceTarget), and the executor gives every remote target checkpoint persistence. Only the
  // interruption causes a restart writes qualify. The unavailable-listener failure (same cause) is excluded only
  // to be conservative: it too fails before any command, but it is a different fault and keeps today's hold.
  const neverRan = input.excuseNeverRanInitialSave === true && run.runtimeMode === "native" && !commanded
    && NEVER_RAN_CAUSES.includes(run.errorCode ?? "")
    && await neverRanCoordinator(tx, workspace.companyId, runId, run.error);
  // Provisioning and saves record their operation before they touch files.
  const [operation] = await tx.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.heartbeatRunId, runId),
    sql`(${workspaceOperations.executionWorkspaceId} is null or ${workspaceOperations.executionWorkspaceId} = ${workspace.id})`,
    sql`${workspaceOperations.phase} not in (${sql.join(FILE_NEUTRAL_OPERATION_PHASES.map(phase => sql`${phase}`), sql`, `)})`,
    // A writer whose provider refused its session before any turn changed no file after its own first save,
    // which produced the baseline version by capturing the folder. Every other writer keeps that save counted.
    // So did a run that never ran (see neverRan), where its restore hold is first created.
    ...(failedBeforeTurn?.technicalCause === STARTUP_REFUSED_SESSION_CAUSE || neverRan ? [sql`not (${workspaceOperations.phase} = 'remote_workspace_snapshot'
      and ${workspaceOperations.status} = 'succeeded' and ${workspaceOperations.metadata}->>'boundary' = 'initial'
      and ${workspaceOperations.metadata}->>'snapshotId' = ${baseline.snapshotId}
      and ${workspaceOperations.metadata}->>'epoch' = ${String(baseline.epoch)})`] : []),
    // A never-ran run's finished configuration freshness receipt: its recorder runs no command and touches no
    // file (recordWorkspaceConfigFreshnessOperation); a refresh or replace records its file work under its own
    // phases, which still count. Its place among the local command phases only stamps an owner on the row.
    ...(neverRan ? [sql`not (${workspaceOperations.phase} = 'workspace_config_freshness'
      and ${workspaceOperations.status} = 'succeeded')`] : []))).limit(1);
  if (operation) return { proven: false, reason: "workspace_operation_recorded" };
  if (beforeProviderTurn) {
    const [unsettled] = await tx.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
      eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
      eq(workspaceOperations.status, "running"), sql`${workspaceOperations.heartbeatRunId} is distinct from ${runId}`)).limit(1);
    if (unsettled) return { proven: false, reason: "predecessor_save_unsettled" };
  }
  // A requested repository is cloned before its save is recorded. Only
  // repositories already in the saved version are proven untouched.
  const repositories = await tx.select().from(executionWorkspaceRepositories).where(and(
    eq(executionWorkspaceRepositories.companyId, workspace.companyId),
    eq(executionWorkspaceRepositories.executionWorkspaceId, workspace.id)));
  if (repositories.some(row => !row.pinnedCommit || !input.isSavedRepository({ id: row.id, relativePath: row.relativePath,
    repoUrl: row.repoUrl, ref: row.requestedRef === "HEAD" ? null : row.requestedRef, pinnedCommit: row.pinnedCommit })))
    return { proven: false, reason: "repository_unsaved" };
  return { proven: true, baseline, ...(neverRan ? { excused: "never_ran_initial_save" as const } : {}) };
}

const LISTENER_UNAVAILABLE = "local_runtime_api_listener_unavailable";
/** A session interruption (the executor's own end after a restart) or a blocked restart recovery. */
const NEVER_RAN_CAUSES = ["native_session_interrupted", "native_restart_recovery_blocked"];

/** The coordinator is terminal with no lease owner and with no result, and the run did not fail on the unavailable
 * local runtime listener (by the run's error or the coordinator's record). A missing coordinator proves nothing. */
async function neverRanCoordinator(tx: Pick<Db, "select">, companyId: string, runId: string, error: string | null) {
  if (error?.includes(LISTENER_UNAVAILABLE)) return false;
  const [coordinator] = await tx.select({ phase: nativeRunFinalizations.phase, leaseOwner: nativeRunFinalizations.leaseOwner,
    resultId: nativeRunFinalizations.resultId, failureCode: nativeRunFinalizations.failureCode,
    failureDetail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId))).limit(1);
  return Boolean(coordinator && coordinator.phase === "terminal_failure" && coordinator.leaseOwner === null && coordinator.resultId === null
    && NEVER_RAN_CAUSES.includes(coordinator.failureCode ?? "")
    && !JSON.stringify(coordinator.failureDetail ?? null).includes(LISTENER_UNAVAILABLE));
}

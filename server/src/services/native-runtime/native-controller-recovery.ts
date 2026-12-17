import { posix } from "node:path";
import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { captureLegacyDurablePrpCheckpoint, parseNativeExecutionInput, type DurablePrpCheckpoint, type PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { readRunCancellation } from "../run-cancellation.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { SAME_RUN_RESUME_DISPOSITION } from "./same-run-resume-disposition.js";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";
import { nativeSha256 } from "./canonical.js";
import { findNativeSessionResumeRun, findNativeSessionResumeRunForKeep, isNativeSessionId, isUnusedNativeSessionBootstrap, NATIVE_PROVIDER_PROCESS_CRASHED, nativeSessionProviderEvidence } from "./native-session-resume.js";
import { lostBoxOwnerAdmitted } from "./lost-box-owner.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { offlineMigrationExecutionWhere } from "../offline-migration-execution.js";
import { redactRunnerApiPayloads } from "./runner-api-log-redaction.js";
import { NATIVE_AGENT_DIRECTORY_BUSY_WAIT, NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { logger } from "../../middleware/logger.js";
import { stoppedFollowerDidNoProviderWork } from "./stopped-follower.js";
import { refusedTurnFollowerDidNoProviderWork } from "./refused-turn-follower.js";
import { NATIVE_RUN_PAYLOAD_TOO_LARGE } from "./native-run-payload-too-large.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";

export { NATIVE_AGENT_DIRECTORY_BUSY_WAIT, NATIVE_RETAINED_OWNER_WAIT };

export const NATIVE_CONTROLLER_RECOVERY_MAX_BYTES = 4 * 1024;

/** Private run-profile metadata. No credentials or controller-local paths. */
export interface NativeControllerRecovery {
  schema: "paperclip.native-controller-recovery.v1";
  snapshotSha256: string;
  configDigest: string;
  processConfigDigest: string | null;
  checkpoint: {
    runId: string;
    runnerInstanceId: string;
    normalizedSessionId: string;
  } | null;
}

export type NativeControllerCompatibility = Pick<NativeControllerRecovery, "configDigest" | "processConfigDigest">;

export function createNativeControllerRecovery(
  snapshot: PersistedNativeSession,
  compatibility: NativeControllerCompatibility,
  checkpoint: NativeControllerRecovery["checkpoint"],
): NativeControllerRecovery {
  const value: NativeControllerRecovery = {
    schema: "paperclip.native-controller-recovery.v1",
    snapshotSha256: nativeSha256(snapshot),
    configDigest: compatibility.configDigest,
    processConfigDigest: compatibility.processConfigDigest,
    checkpoint,
  };
  if (Buffer.byteLength(JSON.stringify(value)) > NATIVE_CONTROLLER_RECOVERY_MAX_BYTES) {
    throw new Error("native_controller_recovery_metadata_too_large");
  }
  return value;
}

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

export function readNativeControllerRecovery(value: unknown, snapshot: unknown): NativeControllerRecovery | null {
  const envelope = record(value), checkpoint = record(envelope.checkpoint);
  if (Buffer.byteLength(JSON.stringify(value) ?? "null") > NATIVE_CONTROLLER_RECOVERY_MAX_BYTES
    || envelope.schema !== "paperclip.native-controller-recovery.v1"
    || typeof envelope.snapshotSha256 !== "string" || envelope.snapshotSha256 !== nativeSha256(snapshot)
    || typeof envelope.configDigest !== "string" || !/^sha256:[a-f0-9]{64}$/.test(envelope.configDigest)
    || !(envelope.processConfigDigest === null || (typeof envelope.processConfigDigest === "string" && /^[a-f0-9]{64}$/.test(envelope.processConfigDigest)))
    || ![checkpoint.runId, checkpoint.runnerInstanceId, checkpoint.normalizedSessionId].every(v => typeof v === "string" && v.length > 0)) return null;
  return envelope as unknown as NativeControllerRecovery;
}

export type NativeControllerRecoveryOutcome =
  | { kind: "recoverable"; snapshot: PersistedNativeSession; metadata: NativeControllerRecovery; checkpoint: DurablePrpCheckpoint }
  | { kind: "waiting_for_owner"; deadline: Date }
  | { kind: "missing_evidence" | "unsupported" | "dependency_unavailable"; reason: string; cause?: unknown }
  | { kind: "no_prior_execution" };


export type NativeRetainedOwnerWait = { runId: string; controllerBootId: string };

/** A named owner that has not handed its session over within this long is reported on every later re-check. */
export const WARM_OWNER_HANDOVER_UNANSWERED_MS = 60_000;
export const NATIVE_WARM_OWNER_HANDOVER_UNANSWERED = "native_warm_owner_handover_unanswered";

/** The seconds a run has waited on a named warm owner that has not handed its session over, once past the bound. */
export function unansweredWarmOwnerHandoverSeconds(failureDetail: unknown, now = new Date()): number | null {
  const since = Date.parse(String(record(record(failureDetail).waitingForOwner).since ?? ""));
  if (!Number.isFinite(since) || now.getTime() - since < WARM_OWNER_HANDOVER_UNANSWERED_MS) return null;
  return Math.floor((now.getTime() - since) / 1000);
}

/** The hand-over request a waiting run sends to the controller that holds its session warm. */
export function warmOwnerHandoverHint(owner: NativeRetainedOwnerWait): string {
  return JSON.stringify({ runId: owner.runId, controllerBootId: owner.controllerBootId });
}

export function readWarmOwnerHandoverHint(hint: string): NativeRetainedOwnerWait | null {
  try {
    const value = record(JSON.parse(hint));
    return typeof value.runId === "string" && typeof value.controllerBootId === "string"
      ? { runId: value.runId, controllerBootId: value.controllerBootId } : null;
  } catch { return null; }
}

export class NativeControllerRecoveryWaitingError extends Error {
  constructor(readonly retryAt: Date, readonly owner?: NativeRetainedOwnerWait) {
    super(NATIVE_RETAINED_OWNER_WAIT);
    this.name = "NativeControllerRecoveryWaitingError";
  }
}

/** Admission has not crossed the provider boundary. Retain this same business
 * run on the existing retry owner; never turn an ownership wait into a failure
 * or invent a new provider attempt. The usual resumption gates recheck Stop,
 * permissions and task ownership when this deadline arrives. */
export async function deferNativeControllerRecovery(db: Db, input: {
  companyId: string; agentId: string; issueId: string; runId: string;
  leaseOwner?: string; retryAt: Date; waitingForOwner?: NativeRetainedOwnerWait;
}): Promise<void> {
  await db.transaction(async tx => {
    const [task] = await tx.select({ executionRunId: issues.executionRunId }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
    const [owner] = await tx.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
      eq(nativeRunFinalizations.runId, input.runId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId))).for("update");
    const [authority] = await tx.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
      .where(and(eq(nativeRunnerCheckpoints.companyId, input.companyId), eq(nativeRunnerCheckpoints.runId, input.runId))).limit(1);
    const progress = await nativeSessionProviderEvidence(tx as unknown as Db, [input.runId]);
    const cancellation = record(run?.resultJson?.nativeCancellation);
    const stop = readRunCancellation(run?.resultJson);
    const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
    // Across processes a same-run resume claim takes a new generation before any provider attempt.
    // The exact current resume claimant (its history entry names this boot and generation, and it
    // holds the lease, checked below) may still wait for the retained owner.
    const lastClaim = record(Array.isArray(owner?.recoveryHistory) ? owner.recoveryHistory.at(-1) : null);
    const currentResumeClaimant = crossProcessWorkEnabled() && Boolean(owner) && input.leaseOwner !== undefined
      && lastClaim.disposition === SAME_RUN_RESUME_DISPOSITION && lastClaim.controllerBootId === owner!.controllerBootId
      && lastClaim.controllerGeneration === owner!.controllerGeneration;
    const hasProcessIdentity = Boolean(run?.processPid || run?.processGroupId || run?.processStartedAt);
    const inheritedProcessIdentity = hasProcessIdentity
      && typeof record(run?.runnerProfileJson).inheritedProcessIdentityRunId === "string"
      && !(await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
        isNull(heartbeatRunEvents.sourceEventId),
        inArray(heartbeatRunEvents.eventType, [...OWN_PROCESS_START_EVENT_TYPES]))).limit(1)).length;
    if (!run || run.runtimeMode !== "native" || run.status !== "running" || task?.executionRunId !== input.runId
      || !owner || owner.phase !== "observed" || owner.resultId || owner.attempt !== 0
      || (owner.controllerGeneration !== 0 && !currentResumeClaimant) || owner.leaseOwner !== (input.leaseOwner ?? null)
      || (input.leaseOwner && (!owner.leaseExpiresAt || owner.leaseExpiresAt <= new Date(clock.now)))
      || (hasProcessIdentity && !inheritedProcessIdentity) || authority || progress.size
      || !record(run.runnerProfileJson).nativeExecutionInput || run.resultJson?.startupCancellation
      || (stop?.source === "operator" && stop.expected)
      || (["run", "issue"].includes(String(cancellation.scope)) && ["pending", "acknowledged"].includes(String(cancellation.dispatchState)))) {
      throw new Error("native_controller_recovery_wait_authority_changed");
    }
    if (inheritedProcessIdentity) {
      await tx.update(heartbeatRuns).set({ processPid: null, processGroupId: null, processStartedAt: null, updatedAt: new Date() })
        .where(eq(heartbeatRuns.id, input.runId));
    }
    await notifyNativeFinalizationWork(tx, input);
    // The controller that holds the session warm learns at this commit that a run waits on it, and hands the
    // session over through its hand-over close. Without this it keeps the session until its idle timeout.
    // Each re-check writes the wait again, so a lost hint is sent again within one re-check.
    if (input.waitingForOwner) {
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover, warmOwnerHandoverHint(input.waitingForOwner));
    }
    // When this run started waiting on this same owner: kept across re-checks (each resume claim carries the
    // previous wait as its evidence), so a hand-over that does not come is reported, not waited out silently.
    const priorWait = record(record(lastClaim.evidence).waitingForOwner);
    const waitingSince = input.waitingForOwner && priorWait.runId === input.waitingForOwner.runId
      && priorWait.controllerBootId === input.waitingForOwner.controllerBootId && typeof priorWait.since === "string"
      ? priorWait.since : new Date(clock.now).toISOString();
    await tx.update(nativeRunFinalizations).set({
      phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null,
      nextAttemptAt: input.retryAt, recoveryState: "resuming_session", failureCode: NATIVE_RETAINED_OWNER_WAIT,
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT,
        message: "Waiting for the retained native controller owner to release its lease.",
        recoveryMode: record(run.runnerProfileJson).sessionCheckpoint ? "same_session_resume" : "bootstrap_retry",
        providerSessionEstablished: false, providerEventsExist: false,
        ...(input.waitingForOwner ? { waitingForOwner: { runId: input.waitingForOwner.runId,
          controllerBootId: input.waitingForOwner.controllerBootId, since: waitingSince } } : {}) },
      updatedAt: new Date(),
    }).where(eq(nativeRunFinalizations.runId, input.runId));
  });
}


export async function deferNativeRunForBusyAgentDirectory(db: Db, input: {
  companyId: string; runId: string; leaseOwner?: string; retryAt: Date; maxDeferrals: number;
}): Promise<"deferred" | "pre_admission" | "refused"> {
  return db.transaction(async tx => {
    const [current] = await tx.select({ issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)));
    const [existing] = await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
      .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId)));
    if (!current?.issueId || !existing) return "pre_admission";
    const [task] = await tx.select({ executionRunId: issues.executionRunId }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, current.issueId))).for("update");
    const [owner] = await tx.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, current.issueId),
      eq(nativeRunFinalizations.runId, input.runId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.nativeIssueId, current.issueId))).for("update");
    const cancellation = record(run?.resultJson?.nativeCancellation);
    const stop = readRunCancellation(run?.resultJson);
    const context = record(run?.contextSnapshot);
    const deferrals = typeof context.agentDirectoryBusyDeferrals === "number" ? context.agentDirectoryBusyDeferrals : 0;
    const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
    if (!run || run.runtimeMode !== "native" || run.status !== "running" || task?.executionRunId !== input.runId
      || !owner || owner.resultId || owner.phase !== "observed"
      || owner.leaseOwner !== (input.leaseOwner ?? null)
      || (input.leaseOwner && (!owner.leaseExpiresAt || owner.leaseExpiresAt <= new Date(clock.now)))
      || run.resultJson?.startupCancellation || stop
      || (["run", "issue"].includes(String(cancellation.scope)) && ["pending", "acknowledged"].includes(String(cancellation.dispatchState)))
      || deferrals >= input.maxDeferrals) return "refused";
    await notifyNativeFinalizationWork(tx, { companyId: input.companyId, issueId: current.issueId, runId: input.runId });
    await tx.update(heartbeatRuns).set({ contextSnapshot: { ...context, agentDirectoryBusyDeferrals: deferrals + 1 }, updatedAt: new Date() })
      .where(eq(heartbeatRuns.id, input.runId));
    const detail = record(owner.failureDetail);
    await tx.update(nativeRunFinalizations).set({
      phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null,
      nextAttemptAt: input.retryAt, recoveryState: "resuming_session", failureCode: NATIVE_AGENT_DIRECTORY_BUSY_WAIT,
      failureDetail: {
        recoveryMode: record(run.runnerProfileJson).sessionCheckpoint ? "same_session_resume" : "bootstrap_retry",
        providerSessionEstablished: false, providerEventsExist: false,
        ...detail,
        originalFailureCode: detail.originalFailureCode ?? NATIVE_AGENT_DIRECTORY_BUSY_WAIT,
        message: "Waiting for another run of this agent to finish with its files.",
      },
      updatedAt: new Date(),
    }).where(eq(nativeRunFinalizations.runId, input.runId));
    return "deferred";
  });
}

/** The retained Runner keeps its state under the directory its own lease
 * recorded. A workspace can move to a new allocation of the SAME sandbox: its
 * prior epoch was abandoned, so the last save was restored into a fresh root
 * named for the new lease. Both roots are canonical siblings under the
 * sandbox's `.paperclip-workspaces` and carry the same execution-workspace ID.
 * Anything else (another workspace, another parent, a non-canonical path) is
 * not the retained allocation and stays refused. */
function sameSandboxWorkspaceAllocation(recorded: string, current: string): boolean {
  if (recorded === current) return true;
  const canonical = (path: string) => posix.isAbsolute(path) && posix.normalize(path) === path && !path.endsWith("/");
  if (!canonical(recorded) || !canonical(current)) return false;
  const parent = posix.dirname(recorded);
  if (posix.basename(parent) !== ".paperclip-workspaces" || posix.dirname(current) !== parent) return false;
  const workspace = WORKSPACE_ALLOCATION.exec(posix.basename(recorded))?.[1];
  return Boolean(workspace && WORKSPACE_ALLOCATION.exec(posix.basename(current))?.[1] === workspace);
}

/** The published allocation names (remote-workspaces publishedWorkspaceDirectory):
 * exactly `<workspaceId>`, or `<workspaceId>-<epoch>-<leaseId>`. */
const UUID = "[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}";
const WORKSPACE_ALLOCATION = new RegExp(`^(${UUID})(?:-[1-9][0-9]*-${UUID})?$`);

/** TEST build only (smarty-dev#4605): say in a log line which condition refused the binding.
 * Ids, counts and enum words only: no metadata and no path. Logging never changes the refusal. */
function warnRetainedSandboxBindingRefusal(cond: string, priorRunId: string,
  owner: { recoveryState: string | null; leaseOwner: string | null; phase: string } | undefined,
  leases: { status: string }[]): void {
  const word = (value: string | undefined) => value === undefined ? "none" : /^[a-z_]{1,40}$/.test(value) ? value : "other";
  const fields = { cond, priorRunId, leases: leases.length, leaseStatus: word(leases.length === 1 ? leases[0].status : undefined),
    recoveryState: owner?.recoveryState ? "set" : "null", leaseOwner: owner?.leaseOwner ? "set" : "null", phase: word(owner?.phase) };
  try {
    logger.warn(fields, `native_controller_recovery_missing_evidence:retained_sandbox_binding [cond=${fields.cond} priorRunId=${fields.priorRunId} leases=${fields.leases} leaseStatus=${fields.leaseStatus} recoveryState=${fields.recoveryState} leaseOwner=${fields.leaseOwner} phase=${fields.phase}]`);
  } catch { /* measuring only */ }
}

/** Bind a read of retained Runner lifecycle to the surviving sandbox and
 * return the directory that Runner wrote under. The ordinary admission owner
 * still checks current permissions before execution. */
export async function assertNativeRetainedSandboxBinding(db: Db, input: {
  companyId: string; issueId: string; runId: string;
  target: Extract<AdapterExecutionTarget, { kind: "remote" }>;
  /** The run asking to resume the owner's session. Only a run that carries the keep rule's stamp (a continuation the system or a person's wake kept the session for) can be
   * admitted onto a result-less owner whose box was lost (`lost_box_stopped`); every other run keeps the committed-result rule. */
  keptContinuationRunId?: string;
}): Promise<{ remoteCwd: string; admittedBy: "committed_result" | "start_failure_stopped" | "stopped_follower" | "refused_turn_follower" | "lost_box_stopped" }> {
  const { target } = input;
  if (target.transport !== "sandbox" || target.sandboxLeaseAcquisition?.outcome !== "resumed"
    || !target.providerKey || !target.environmentId || !target.leaseId) {
    throw new Error("native_controller_recovery_dependency_unavailable:retained_sandbox");
  }
  const [owner] = await db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
    eq(nativeRunFinalizations.runId, input.runId)));
  const leases = await db.select({ metadata: environmentLeases.metadata, status: environmentLeases.status }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.issueId, input.issueId),
    eq(environmentLeases.heartbeatRunId, input.runId), eq(environmentLeases.environmentId, target.environmentId),
    eq(environmentLeases.provider, target.providerKey), eq(environmentLeases.providerLeaseId, target.sandboxLeaseAcquisition.providerLeaseId)));
  const recordedCwd = leases.length === 1 ? leases[0].metadata?.remoteCwd : undefined;
  // A provider start failure the guard handled (the provider crashed, froze or
  // exited at start: native-session-executor.ts stopSandboxAfterProviderCrash)
  // ends as a terminal failure with no result, held for its owner. Its record
  // names the sandbox the guard stopped and kept. That record for this exact
  // sandbox binds the read as a committed result does. It accepts nothing by
  // itself: the Runner's own state must still say `suspended` for that run.
  const providerCrash = owner?.failureDetail?.providerCrash as Record<string, unknown> | null | undefined;
  const startFailureStopped = Boolean(owner && !owner.resultId && owner.phase === "terminal_failure"
    && owner.failureCode === NATIVE_PROVIDER_PROCESS_CRASHED && providerCrash && typeof providerCrash === "object"
    && providerCrash.sandboxStop === "stop_and_retain"
    && providerCrash.providerLeaseId === target.sandboxLeaseAcquisition.providerLeaseId
    && (!owner.recoveryState || owner.recoveryState === "blocked"));
  // A warm follow-up stopped by an acknowledged Stop before its first turn ends the same way, with no
  // result (stoppedFollowerDidNoProviderWork). Its lease row for this exact sandbox binds the read; it too
  // accepts nothing by itself: the Runner's own state must still say `suspended` for that run.
  const stoppedFollower = !startFailureStopped && Boolean(owner && !owner.resultId && owner.phase === "terminal_failure"
    && owner.failureCode === "native_retry_cancelled" && (!owner.recoveryState || owner.recoveryState === "blocked")
    && await stoppedFollowerDidNoProviderWork(db, { companyId: input.companyId, runId: input.runId }));
  // A warm follow-up whose turn the controller refused unsent ends the same way, after the same handover and a
  // completed suspend (refusedTurnFollowerDidNoProviderWork). It too binds only this read of its sandbox: the
  // Runner's own state must still say `suspended` for that run.
  const refusedTurnFollower = !startFailureStopped && !stoppedFollower && Boolean(owner && !owner.resultId
    && owner.phase === "terminal_failure" && owner.failureCode === NATIVE_RUN_PAYLOAD_TOO_LARGE
    && (!owner.recoveryState || owner.recoveryState === "blocked")
    && await refusedTurnFollowerDidNoProviderWork(db, { companyId: input.companyId, runId: input.runId }));
  // The box the PRODUCT stopped under a run that was mid-turn (its notification transport failed closed): the owner ends as a terminal failure with no result, by definition.
  // The owner's own sealed evidence admits it, for the one stamped continuation of that run (lost-box-owner.ts), on exactly this box (the lease query above).
  const lostBoxStopped = !startFailureStopped && !stoppedFollower && !refusedTurnFollower && input.keptContinuationRunId !== undefined && owner !== undefined
    && leases.length === 1 && await lostBoxOwnerAdmitted(db, { companyId: input.companyId, issueId: input.issueId, priorRunId: input.runId, keptRunId: input.keptContinuationRunId });
  const stoppedWithoutResult = startFailureStopped || stoppedFollower || refusedTurnFollower || lostBoxStopped;
  if (!owner || (!stoppedWithoutResult && (!owner.resultId || owner.recoveryState)) || typeof recordedCwd !== "string"
    || !sameSandboxWorkspaceAllocation(recordedCwd, target.remoteCwd)
    || !["active", "released", "expired"].includes(leases[0].status)) {
    warnRetainedSandboxBindingRefusal(!owner ? "c2 finalization_row_missing" : !stoppedWithoutResult && !owner.resultId ? "c3 result_id_null"
      : !stoppedWithoutResult && owner.recoveryState ? "c4 recovery_state_set" : leases.length !== 1 ? "c5 lease_rows_not_one"
      : typeof recordedCwd !== "string" ? "c5 recorded_cwd_not_string"
      : !sameSandboxWorkspaceAllocation(recordedCwd, target.remoteCwd) ? "c6 cwd_mismatch" : "c7 lease_status_not_allowed",
      input.runId, owner, leases);
    throw new Error("native_controller_recovery_missing_evidence:retained_sandbox_binding");
  }
  if (owner.leaseOwner && owner.leaseExpiresAt && owner.leaseExpiresAt > new Date()) {
    throw new NativeControllerRecoveryWaitingError(owner.leaseExpiresAt);
  }
  if (owner.leaseOwner || (owner.phase !== "committed" && !stoppedWithoutResult)) {
    warnRetainedSandboxBindingRefusal(owner.leaseOwner ? "c9 lease_owner_set" : "c9 phase_not_committed", input.runId, owner, leases);
    throw new Error("native_controller_recovery_missing_evidence:retained_sandbox_binding");
  }
  return { remoteCwd: recordedCwd,
    admittedBy: startFailureStopped ? "start_failure_stopped" : stoppedFollower ? "stopped_follower"
      : refusedTurnFollower ? "refused_turn_follower" : lostBoxStopped ? "lost_box_stopped" : "committed_result" };
}

/** Only the existing bounded selector chooses history. Never search backwards
 * again when its selected record is incomplete or incompatible. This operation
 * reads evidence; it grants neither command nor acknowledgement authority. */
export async function resolveNativeControllerRecovery(db: Db, input: {
  companyId: string; agentId: string; issueId: string; normalizedSessionId: string; currentRunId: string;
}): Promise<NativeControllerRecoveryOutcome> {
  if (!isNativeSessionId(input.normalizedSessionId)) return { kind: "missing_evidence", reason: "session_binding" };
  const [current] = await db.select({ createdAt: heartbeatRuns.createdAt, processPid: heartbeatRuns.processPid,
    processGroupId: heartbeatRuns.processGroupId, processStartedAt: heartbeatRuns.processStartedAt,
    runnerProfileJson: heartbeatRuns.runnerProfileJson, contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, input.currentRunId), eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
    eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId)));
  if (!current) return { kind: "missing_evidence", reason: "current_binding" };
  // Only a run that carries the keep rule's own stamp gets the extended selection (the same one runtime selection used for it); every other run keeps the release base's.
  const keptSession = current.contextSnapshot?.keptSessionContinuation === true && current.contextSnapshot.forceFreshSession !== true;
  const source = await (keptSession ? findNativeSessionResumeRunForKeep : findNativeSessionResumeRun)(db, { ...input, beforeCreatedAt: current.createdAt, includeProgressBarrier: true });
  if (!source) {
    // An exhausted candidate window is unknown history, not fresh-bootstrap
    // proof. Read only IDs, and retain the selector's existing 32-row boundary.
    const prior = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      ne(heartbeatRuns.id, input.currentRunId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId))).limit(33);
    if (prior.length > 32) return { kind: "missing_evidence", reason: "candidate_window_exhausted" };
    const progress = await nativeSessionProviderEvidence(db, [input.currentRunId]);
    if (!isUnusedNativeSessionBootstrap(current, progress.has(input.currentRunId))) {
      return { kind: "missing_evidence", reason: "current_execution_progress" };
    }
    // The normal admission and remote untouched-session claim still execute.
    return { kind: "no_prior_execution" };
  }
  const [owner] = await db.select({ leaseOwner: nativeRunFinalizations.leaseOwner, leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.runId, source.id), eq(nativeRunFinalizations.companyId, input.companyId),
      eq(nativeRunFinalizations.issueId, input.issueId)));
  if (owner?.leaseOwner && owner.leaseExpiresAt && owner.leaseExpiresAt.getTime() > Date.now()) {
    return { kind: "waiting_for_owner", deadline: owner.leaseExpiresAt };
  }
  if (source.runtimeMode !== "native" || !["succeeded", "failed", "cancelled", "interrupted", "timed_out"].includes(source.status)
    || source.createdAt > current.createdAt) return { kind: "missing_evidence", reason: "newer_progress_barrier" };
  const profile = record(source.runnerProfileJson), snapshot = record(profile.sessionCheckpoint);
  const identity = record(snapshot.identity);
  if (identity.companyId !== input.companyId || identity.agentId !== input.agentId
    || identity.issueId !== input.issueId || identity.runId !== source.id || identity.sessionId !== input.normalizedSessionId) {
    return { kind: "missing_evidence", reason: "snapshot_binding" };
  }
  if (record(profile.nativeControllerRecovery).schema !== "paperclip.native-controller-recovery.v1") {
    return { kind: "unsupported", reason: "metadata_format" };
  }
  const metadata = readNativeControllerRecovery(profile.nativeControllerRecovery, snapshot);
  if (!metadata?.checkpoint || metadata.checkpoint.runId !== source.id
    || metadata.checkpoint.normalizedSessionId !== input.normalizedSessionId
    || metadata.checkpoint.runnerInstanceId !== source.runnerInstanceId) {
    return { kind: "missing_evidence", reason: "snapshot_digest_or_checkpoint_binding" };
  }
  let checkpoint: DurablePrpCheckpoint | null;
  try {
    checkpoint = await loadNativeRunnerCheckpoint(db, { companyId: input.companyId, issueId: input.issueId, runId: source.id });
  } catch (cause) {
    return { kind: "dependency_unavailable", reason: "checkpoint_authority_unreadable", cause };
  }
  if (!checkpoint || checkpoint.recoveryEvidence.runnerInstanceId !== metadata.checkpoint.runnerInstanceId
    || checkpoint.recoveryEvidence.normalizedSessionId !== input.normalizedSessionId) {
    return { kind: "missing_evidence", reason: "checkpoint_binding" };
  }
  return { kind: "recoverable", snapshot: snapshot as unknown as PersistedNativeSession, metadata, checkpoint };
}

/** Bounded internal migration of ONE retained source while its disk is available.
 * The migration owner supplies compatibility computed from the admitted input.
 * This never repairs/replaces the saved snapshot or claims a live execution. */
export async function importNativeControllerRecovery(db: Db, input: {
  companyId: string; agentId: string; issueId: string; runId: string; normalizedSessionId: string;
  expectedConfigDigest: string;
  supervisor?: unknown;
  offline?: { writersStopped: true; legacyControllerState?: string; legacyRunnerArtifact?: { version: string; digest: string } };
  legacyCheckpoint?: { legacyControllerState?: string; legacyRunnerArtifact?: { version: string; digest: string } };
}): Promise<{ kind: "imported" | "unchanged" } | Exclude<NativeControllerRecoveryOutcome, { kind: "recoverable" } | { kind: "no_prior_execution" }>> {
  if (input.offline && input.legacyCheckpoint) throw new Error("Conflicting native controller migration authority");
  const legacy = input.offline ?? input.legacyCheckpoint;
  const supervisor = record(input.supervisor);
  if (input.supervisor !== undefined && (supervisor.schema !== "paperclip.native-session-supervisor.v1" || supervisor.configDigest !== input.expectedConfigDigest)) {
    return { kind: "unsupported", reason: "supervisor_compatibility" };
  }
  return db.transaction(async tx => {
    const [task] = await tx.select({ executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId }).from(issues)
      .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("share");
    const [owner] = await tx.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.issueId, input.issueId),
      eq(nativeRunFinalizations.runId, input.runId))).for("update");
    if (!task || !owner) return { kind: "missing_evidence" as const, reason: "owner_binding" };
    if (input.offline) {
      const [active] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(offlineMigrationExecutionWhere()).limit(1);
      if (!input.offline.writersStopped || active) return { kind: "missing_evidence" as const, reason: "offline_writers_required" };
    }
    const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
    const liveOwner = owner.leaseOwner && (!owner.leaseExpiresAt || owner.leaseExpiresAt > new Date(clock.now));
    if (input.offline ? liveOwner : owner.leaseOwner || task.executionRunId) {
      return owner.leaseExpiresAt && owner.leaseExpiresAt > new Date(clock.now)
        ? { kind: "waiting_for_owner" as const, deadline: owner.leaseExpiresAt }
        : { kind: "missing_evidence" as const, reason: "normal_ownership_recovery_required" };
    }
    if (!input.offline && (!(owner.phase === "committed" && owner.resultId) || owner.recoveryState)) {
      return { kind: "missing_evidence" as const, reason: "pending_finalization" };
    }
    if (input.legacyCheckpoint) {
      const [active] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, input.companyId), inArray(heartbeatRuns.status, ["queued", "running"]),
        or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId),
          eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId)))).limit(1);
      if (task.checkoutRunId || active) return { kind: "missing_evidence" as const, reason: "legacy_source_active" };
    }
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.runId),
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId))).for("update");
    const profile = record(run?.runnerProfileJson), snapshot = record(profile.sessionCheckpoint), identity = record(snapshot.identity);
    if (run?.runtimeMode !== "native" || !(run.status === "succeeded" || input.legacyCheckpoint && run.status === "failed"
      || input.offline && ["failed", "cancelled", "interrupted", "timed_out"].includes(run.status)) || !run.finishedAt
      || identity.runId !== input.runId || identity.companyId !== input.companyId || identity.issueId !== input.issueId
      || identity.agentId !== input.agentId || identity.sessionId !== input.normalizedSessionId
      || input.supervisor !== undefined && nativeSha256(snapshot) !== nativeSha256(redactRunnerApiPayloads(supervisor.snapshot))) {
      return { kind: "missing_evidence" as const, reason: "stale_supervisor_snapshot" };
    }
    let checkpoint = await loadNativeRunnerCheckpoint(tx, input);
    if (input.supervisor === undefined) {
      try {
        const admitted = parseNativeExecutionInput(profile.nativeExecutionInput);
        if (!legacy || (!checkpoint && admitted.session.lifecyclePolicy.mode !== "per_turn")
          || admitted.session.normalizedSessionId !== input.normalizedSessionId
          || admitted.binding.runId !== input.runId || admitted.binding.companyId !== input.companyId
          || admitted.binding.agentId !== input.agentId || admitted.binding.issueId !== input.issueId) {
          return { kind: "missing_evidence" as const, reason: "admitted_per_turn_binding" };
        }
      } catch { return { kind: "unsupported" as const, reason: "admitted_input_format" }; }
    }
    const importing = !checkpoint && legacy?.legacyControllerState !== undefined;
    if (importing) {
      if (!run.runnerInstanceId) return { kind: "missing_evidence" as const, reason: "checkpoint_binding" };
      checkpoint = captureLegacyDurablePrpCheckpoint(legacy!.legacyControllerState!, {
        runId: input.runId, runnerInstanceId: run.runnerInstanceId, normalizedSessionId: input.normalizedSessionId,
      }, legacy!.legacyRunnerArtifact);
    }
    if (!checkpoint || checkpoint.recoveryEvidence.normalizedSessionId !== input.normalizedSessionId
      || checkpoint.recoveryEvidence.runnerInstanceId !== run.runnerInstanceId) {
      return { kind: "missing_evidence" as const, reason: "checkpoint_binding" };
    }
    const metadata = createNativeControllerRecovery(snapshot as unknown as PersistedNativeSession, {
      configDigest: input.expectedConfigDigest,
      processConfigDigest: typeof supervisor.processConfigDigest === "string" ? supervisor.processConfigDigest : null,
    }, { runId: input.runId, runnerInstanceId: checkpoint.recoveryEvidence.runnerInstanceId, normalizedSessionId: input.normalizedSessionId });
    if (!readNativeControllerRecovery(metadata, snapshot)) return { kind: "unsupported" as const, reason: "metadata_format" };
    if (profile.nativeControllerRecovery) {
      if (nativeSha256(profile.nativeControllerRecovery) !== nativeSha256(metadata)) {
        return { kind: "missing_evidence" as const, reason: "existing_metadata_conflict" };
      }
      if (importing) await insertMigratedNativeRunnerCheckpoint(tx, input, checkpoint);
      return { kind: importing ? "imported" as const : "unchanged" as const };
    }
    if (importing) await insertMigratedNativeRunnerCheckpoint(tx, input, checkpoint);
    await tx.update(heartbeatRuns).set({ runnerProfileJson: { ...profile, nativeControllerRecovery: metadata }, updatedAt: new Date() })
      .where(eq(heartbeatRuns.id, input.runId));
    return { kind: "imported" as const };
  });
}

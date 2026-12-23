import { randomUUID } from "node:crypto";
import { posix } from "node:path";
import { and, eq, gte, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { afterTransactionCommit, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { captureLegacyDurablePrpCheckpoint, parseNativeExecutionInput, type DurablePrpCheckpoint, type PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { readRunCancellation } from "../run-cancellation.js";
import { hasPendingNativeRunStop } from "./native-cancellation-request.js";
import { settleNativeTerminalWake } from "./native-run-projection.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { RESUME_PREPARATION_EXHAUSTED_KEY } from "../continuation-cause.js";
import { REFUSED_WAITER_ENDED_AT_BOUND } from "./refused-waiter-end-receipt.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { handBackRefusedWaiterMessages, messagesOwed, taskGoesOnByItself } from "./refused-waiter-handback.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { currentSameRunResumeClaim, dueWithinOwnerWaitBound, FROM_SAME_RUN_CLAIM_KEY, sameRunClaimOwnerWait } from "./same-run-resume-disposition.js";
import { OWN_PROCESS_START_EVENT_TYPES } from "../native-process-start-events.js";
import { nativeSha256 } from "./canonical.js";
import { findNativeSessionResumeRun, isNativeSessionId, isUnusedNativeSessionBootstrap, NATIVE_PROVIDER_PROCESS_CRASHED, nativeSessionProviderEvidence } from "./native-session-resume.js";
import { insertMigratedNativeRunnerCheckpoint, loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { offlineMigrationExecutionWhere } from "../offline-migration-execution.js";
import { redactRunnerApiPayloads } from "./runner-api-log-redaction.js";
import { NATIVE_AGENT_DIRECTORY_BUSY_WAIT, NATIVE_RETAINED_OWNER_WAIT, NATIVE_WARM_OWNER_HANDOVER_TIMEOUT,
  NATIVE_WARM_OWNER_WEDGED } from "./native-recovery-wait-codes.js";
import { readWarmOwnerAnswer } from "./warm-owner-answer.fork.js";
import { endRefusedWait, endSaidWait, refusedWaitReason, sayOwnerWait } from "./owner-wait-line.fork.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { logger } from "../../middleware/logger.js";
import { piModelRefusalOwners } from "./pi-model-refusal.fork.js";
import { suspendedModelRefusal } from "./startup-refusal-follower.js";
import { stoppedFollowerDidNoProviderWork } from "./stopped-follower.js";
import { refusedTurnFollowerDidNoProviderWork } from "./refused-turn-follower.js";
import { NATIVE_RUN_PAYLOAD_TOO_LARGE } from "./native-run-payload-too-large.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { notifyExternalAgentSettlement } from "../../modules/external-agents/index.js";
import { notifyUnsafeWorkspaceExportRunChange } from "../unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "../instruction-collection-notifications.js";
import { notifyQueuedRunDispatch } from "../run-dispatch-notifications.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { notifyLiveRunRecovery, notifyLiveResourceRecovery } from "../live-run-recovery-notifications.js";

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
  | { kind: "suspended_model_follower"; checkpoint: DurablePrpCheckpoint;
      /** Fork: the last writer's own saved session, and its record when that proves the session's settings. */
      snapshot: PersistedNativeSession; metadata: NativeControllerRecovery | null }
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

/** How long a run waits on a live controller that holds its session warm before the run ends, keeping the session. */
export const WARM_OWNER_HANDOVER_TIMEOUT_MS = 10 * 60_000;
/** Hand-over timeouts on one task within an hour before the owner is named as wedged. */
export const WARM_OWNER_WEDGED_TIMEOUTS = 3;
const WARM_OWNER_WEDGED_WINDOW_MS = 60 * 60_000;

/** The run stopped waiting on a warm owner that did not hand its session over; it ends before any provider turn. */
export class NativeWarmOwnerHandoverTimeoutError extends Error {
  readonly code = NATIVE_WARM_OWNER_HANDOVER_TIMEOUT;
  constructor(readonly owner: NativeRetainedOwnerWait, readonly waitedSeconds: number, /** Fork */ readonly refusedBy?: string) {
    super(`${NATIVE_WARM_OWNER_HANDOVER_TIMEOUT}: ${refusedBy ? `this run was not let in again for ${waitedSeconds} s (${refusedBy}): ${refusedWaitReason(refusedBy)}`
      : `the controller holding this session did not hand it over in ${waitedSeconds} s`}`);
    this.name = "NativeWarmOwnerHandoverTimeoutError";
  }
}

/** The hand-over request a waiting run sends to the controller that holds its session warm. */
type WarmOwnerHandover = NativeRetainedOwnerWait & { companyId: string };

export function warmOwnerHandoverHint(owner: WarmOwnerHandover): string {
  return JSON.stringify({ companyId: owner.companyId, runId: owner.runId, controllerBootId: owner.controllerBootId });
}

export function readWarmOwnerHandoverHint(hint: string): WarmOwnerHandover | null {
  try {
    const value = record(JSON.parse(hint));
    return typeof value.companyId === "string" && typeof value.runId === "string" && typeof value.controllerBootId === "string"
      ? { companyId: value.companyId, runId: value.runId, controllerBootId: value.controllerBootId } : null;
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
  let since = Date.now();
  const timedOut = await db.transaction(async (tx): Promise<NativeWarmOwnerHandoverTimeoutError | null> => {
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
    const progress = await nativeSessionProviderEvidence(tx as unknown as Db, [input.runId], input.companyId);
    const cancellation = record(run?.resultJson?.nativeCancellation);
    const stop = readRunCancellation(run?.resultJson);
    const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
    // Across processes a same-run resume claim takes a new generation before any provider attempt.
    // The exact current resume claimant (its history entry names this boot and generation, and it
    // holds the lease, checked below) may still wait for the retained owner.
    // The claim is read past any later entry of another writer (restart recovery's own ownership wait).
    const resumeClaim = owner ? currentSameRunResumeClaim(owner) : null;
    const currentResumeClaimant = crossProcessWorkEnabled() && Boolean(owner) && input.leaseOwner !== undefined
      && resumeClaim?.controllerGeneration === owner!.controllerGeneration;
    const hasProcessIdentity = Boolean(run?.processPid || run?.processGroupId || run?.processStartedAt);
    const inheritedProcessIdentity = hasProcessIdentity
      && typeof record(run?.runnerProfileJson).inheritedProcessIdentityRunId === "string"
      && !(await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
        isNull(heartbeatRunEvents.sourceEventId),
        inArray(heartbeatRunEvents.eventType, [...OWN_PROCESS_START_EVENT_TYPES]))).limit(1)).length;
    if (!run || run.runtimeMode !== "native" || run.status !== "running" || task?.executionRunId !== input.runId
      || !owner || owner.phase !== "observed" || owner.resultId
      // A run past its first provider attempt waits only on its own exact same-run claim, and (below) only with no
      // provider evidence and no checkpoint authority of its own: it carries its predecessor's session untouched.
      || (owner.attempt !== 0 && !(resumeClaim && input.leaseOwner !== undefined && owner.leaseOwner === input.leaseOwner))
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
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
        warmOwnerHandoverHint({ ...input.waitingForOwner, companyId: input.companyId }));
    }
    // When this run started waiting on this same owner: kept across re-checks (each resume claim carries the
    // previous wait as its evidence), so a hand-over that does not come is reported, not waited out silently.
    const priorWait = record(record(resumeClaim?.evidence).waitingForOwner);
    const waitingSince = input.waitingForOwner && priorWait.runId === input.waitingForOwner.runId
      && priorWait.controllerBootId === input.waitingForOwner.controllerBootId && typeof priorWait.since === "string"
      ? priorWait.since : new Date(clock.now).toISOString();
    const waitedMs = new Date(clock.now).getTime() - Date.parse(waitingSince);
    since = Date.now() - waitedMs;
    if (input.waitingForOwner && waitedMs >= WARM_OWNER_HANDOVER_TIMEOUT_MS && !waiterStopRecorded(run)) {
      // Fork: the attempt that waited closes its log and then ends the run (waiterEnd).
      return endOwnerWaitAtBound(tx, { ...input, waitingForOwner: input.waitingForOwner, run, waitingSince, waitedMs, now: clock.now });
    }
    await tx.update(nativeRunFinalizations).set({
      phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null,
      // A re-check is never due past the hand-over bound, so the wait ends at it and not one re-check later.
      nextAttemptAt: input.waitingForOwner && waitedMs < WARM_OWNER_HANDOVER_TIMEOUT_MS
        ? new Date(Math.min(input.retryAt.getTime(), Date.parse(waitingSince) + WARM_OWNER_HANDOVER_TIMEOUT_MS))
        : input.retryAt,
      recoveryState: "resuming_session", failureCode: NATIVE_RETAINED_OWNER_WAIT,
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT,
        message: "Waiting for the retained native controller owner to release its lease.",
        recoveryMode: record(run.runnerProfileJson).sessionCheckpoint ? "same_session_resume" : "bootstrap_retry",
        providerSessionEstablished: false, providerEventsExist: false,
        ...(input.waitingForOwner ? { waitingForOwner: { runId: input.waitingForOwner.runId,
          controllerBootId: input.waitingForOwner.controllerBootId, since: waitingSince } } : {}) },
      updatedAt: new Date(),
    }).where(eq(nativeRunFinalizations.runId, input.runId));
    return null;
  });
  if (timedOut) throw timedOut;
  sayOwnerWait(db, { companyId: input.companyId, agentId: input.agentId, runId: input.runId }, since); // Fork
}


/** Result keys of a recorded Stop or cancellation, pending or settled (the same keys a retired Runner's attach launch
 * reads before it goes on). */
const RECORDED_STOP_RESULT_KEYS = ["personStop", "personStopHeld", "cancellation", "startupCancellation",
  "nativeCancellation", "executionCancellation", "stoppedWhileWaitingForOwner"] as const;

/** Whether a Stop or cancellation is recorded on the locked run, in any of its stages. */
export function waiterStopRecorded(run: typeof heartbeatRuns.$inferSelect): boolean {
  return nativeRunHasStopRequest(run.resultJson) || hasPendingNativeRunStop(run) || RECORDED_STOP_RESULT_KEYS.some(key => record(run.resultJson)[key] != null);
}

/**
 * A run that waits on a named warm owner, past the hand-over bound, whose task refuses its resume claim (the task is
 * not open, or held by another run). Only a claimed run reaches the bound in the executor, so a refused waiter ended
 * nowhere: it stayed running and kept the task's execution lock for as long as the task refused it. It ends here as a
 * claimed one ends at the bound: before any provider turn, the task keeping its session, the lock released.
 * Written under the claim's row locks (task, coordinator, run); returns the ended run, or null when it does not apply.
 */
export async function endRefusedOwnerWaitAtBound(tx: Parameters<Parameters<Db["transaction"]>[0]>[0], input: {
  run: typeof heartbeatRuns.$inferSelect; coordinator: typeof nativeRunFinalizations.$inferSelect; now: Date;
  /** Fork: the check that refuses the run. */ refusedBy?: string;
}): Promise<typeof heartbeatRuns.$inferSelect | null> {
  const { run, coordinator, now } = input;
  const wait = record(record(coordinator.failureDetail).waitingForOwner);
  const since = typeof wait.since === "string" ? Date.parse(wait.since) : Number.NaN;
  if (run.status !== "running" || coordinator.phase !== "retryable_failure" || coordinator.resultId
    || (coordinator.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carriedOwnerWait(coordinator)) || typeof wait.runId !== "string"
    || typeof wait.controllerBootId !== "string" || !Number.isFinite(since)) return null;
  // A Stop or cancellation recorded on the locked run, pending or settled, is left to settle its own way: run control
  // commits a person's Stop fence before it dispatches the cancellation, and an end here in that gap would take the
  // run from the Stop and release the task's saved wakes.
  if (waiterStopRecorded(run)) return null;
  const waitedMs = now.getTime() - since;
  if (waitedMs < WARM_OWNER_HANDOVER_TIMEOUT_MS) return null;
  // A first attempt can have asked for a process and failed before any provider event. This end takes that run too.
  if (!await waiterDidNoWork(tx, run, true)) return null;
  const timeout = await endOwnerWaitAtBound(tx, { companyId: run.companyId, agentId: run.agentId, issueId: coordinator.issueId,
    runId: run.id, waitingForOwner: { runId: wait.runId, controllerBootId: wait.controllerBootId }, run,
    waitingSince: wait.since as string, waitedMs, now, refusedBy: input.refusedBy });
  // A preparation failed after that wait, or the agent's files were busy: that is what kept the run from its turn.
  const failure = record(coordinator.failureDetail).lastFailure;
  const [ended] = await tx.update(heartbeatRuns).set({ status: "failed", finishedAt: now, errorCode: timeout.code,
    error: typeof failure === "string" ? failure : timeout.message, nativePhase: "terminal_failure", nativePhaseUpdatedAt: now, updatedAt: now,
    executionStatusDeliveryId: randomUUID(), // An open page hears of the end, as of every other one (run-lifecycle.ts).
    ...(typeof failure === "string" ? { contextSnapshot: { ...run.contextSnapshot, [RESUME_PREPARATION_EXHAUSTED_KEY]: true } } : {}) })
    .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.status, "running")))
    .returning();
  if (!ended) throw new Error("native_refused_owner_wait_run_changed");
  await settleWaiterEnd(tx, ended, coordinator.issueId, now);
  return ended;
}

/** The task was closed for good after the comment that this run carries: it ends now, without the ten minutes and without blaming the
 * other server. The comment goes back in line, and is offered again only once somebody opens the task. */
export async function endWaiterOfClosedTask(tx: WaiterTx, input: { run: WaiterRun; coordinator: typeof nativeRunFinalizations.$inferSelect; now: Date }): Promise<WaiterRun | null> {
  const { run, coordinator, now } = input, code = "issue_terminalized", reason = "Not started: the task was closed after this message";
  if (waiterStopRecorded(run) || !await waiterDidNoWork(tx, run)) return null;
  await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, nextAttemptAt: null,
    recoveryState: null, failureCode: code, updatedAt: now, failureDetail: { originalFailureCode: code, message: reason, providerSessionEstablished: false,
      providerEventsExist: false, waitingForOwner: record(coordinator.failureDetail).waitingForOwner } }).where(eq(nativeRunFinalizations.runId, run.id));
  const [ended] = await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: now, errorCode: code, error: reason, nativePhase: "terminal_failure",
    nativePhaseUpdatedAt: now, updatedAt: now, executionStatusDeliveryId: randomUUID(),
    resultJson: { ...run.resultJson, stopReason: code, cancellation: requestedRunCancellation({}, reason) } })
    .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.status, "running"))).returning();
  if (!ended) throw new Error("native_refused_owner_wait_run_changed");
  await endRefusedWait(tx as unknown as Db, { companyId: run.companyId, agentId: run.agentId, runId: run.id }, code);
  await settleWaiterEnd(tx, ended, coordinator.issueId, now);
  return ended;
}

type WaiterTx = Parameters<Parameters<Db["transaction"]>[0]>[0];
type WaiterRun = typeof heartbeatRuns.$inferSelect;

export async function waiterDidNoWork(tx: Pick<Db, "select">, run: WaiterRun, mayHaveAskedForAProcess = false) {
  // Only a waiter that holds no session of its own ends here: no provider work, no turn the provider accepted or
  // completed, no result and no checkpoint authority of its own.
  const [authority] = await tx.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.companyId, run.companyId), eq(nativeRunnerCheckpoints.runId, run.id))).limit(1);
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  const [turn] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["turn.accepted", "turn.completed"]))).limit(1);
  return !authority && !result && !turn && (mayHaveAskedForAProcess || !run.sessionIdAfter && !await hasNativeExecutionStartEvidence(tx, run))
    && !(await nativeSessionProviderEvidence(tx, [run.id], run.companyId)).size;
}

type WaiterOwner = typeof nativeRunFinalizations.$inferSelect;
type NamedWait = { runId: string; controllerBootId: string; since: string };

function namedWait(value: unknown): NamedWait | null {
  const wait = record(value);
  return typeof wait.runId === "string" && typeof wait.controllerBootId === "string" && typeof wait.since === "string"
    && Number.isFinite(Date.parse(wait.since)) ? wait as NamedWait : null;
}

/** A failed preparation or a busy directory under the exact same-run claim, past the bound of the wait it carries or out of
 * tries: the attempt ends the run instead of handing it back. It still has its log to close, so it does that itself
 * (waiterEnd) and keeps its claim until then. */
export async function waitingClaimEnds(tx: WaiterTx, run: WaiterRun, owner: WaiterOwner, exhausted: boolean, now: Date) {
  const wait = namedWait(sameRunClaimOwnerWait(owner).waitingForOwner);
  return wait !== null && (exhausted || now.getTime() - Date.parse(wait.since) >= WARM_OWNER_HANDOVER_TIMEOUT_MS)
    && !waiterStopRecorded(run) && owner.issueId === run.nativeIssueId && !owner.resultId && await waiterDidNoWork(tx, run)
    && await somethingGoesOn(tx, run, owner.issueId);
}

/** Whether something follows this end: a person's message goes back in line, or the task starts its next run by itself. If not,
 * the run fails the ordinary way, which leaves a Retry on the task. */
const somethingGoesOn = async (tx: Pick<Db, "select">, run: WaiterRun, issueId: string) =>
  await messagesOwed(tx as Db, { run, issueId }) !== null || await taskGoesOnByItself(tx as Db, run.companyId, issueId);

/** Whether this attempt may end the run as one that only waited: its own live claim, or the wait that it just ended at the bound. */
async function attemptMayEndWaiter(tx: Pick<Db, "select">, run: WaiterRun, owner: WaiterOwner, leaseOwner: string | undefined) {
  const ownClaim = owner.phase === "observed" && leaseOwner !== undefined && owner.leaseOwner === leaseOwner
    && namedWait(sameRunClaimOwnerWait(owner).waitingForOwner);
  const endedWait = owner.phase === "terminal_failure" && owner.failureCode === NATIVE_WARM_OWNER_HANDOVER_TIMEOUT && !owner.leaseOwner
    && namedWait(record(owner.failureDetail).waitingForOwner);
  return run.status === "running" && run.runtimeMode === "native" && owner.issueId === run.nativeIssueId && !owner.resultId
    && Boolean(ownClaim || endedWait) && !waiterStopRecorded(run) && await waiterDidNoWork(tx, run)
    && await somethingGoesOn(tx, run, owner.issueId);
}

export async function runOnlyWaited(db: Db, scope: { companyId: string; runId: string; leaseOwner?: string }): Promise<boolean> {
  const [row] = await db.select({ run: heartbeatRuns, owner: nativeRunFinalizations }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId)));
  return row !== undefined && db.transaction(tx => attemptMayEndWaiter(tx, row.run, row.owner, scope.leaseOwner));
}

/** Under the status write's locks, distinguish an ordinary failure of our own attempt from another
 * controller's run. Only a timeout this attempt recorded can stand in place of its live claim. */
export function waiterEnd(scope: { companyId: string; runId: string; leaseOwner?: string; preparationFailed: boolean; timedOut?: boolean }) {
  let owner: WaiterOwner | undefined;
  const end = {
    committed: false,
    ended: false,
    handedBack: false,
    async before(db: Db, failing: boolean): Promise<"waiter" | "ordinary" | "not_owned"> {
      const tx = db as unknown as WaiterTx;
      const [bound] = await tx.select({ issueId: nativeRunFinalizations.issueId }).from(nativeRunFinalizations)
        .where(and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.runId, scope.runId)));
      if (!bound) return "not_owned";
      await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, scope.companyId), eq(issues.id, bound.issueId))).for("update");
      [owner] = await tx.select().from(nativeRunFinalizations)
        .where(and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.runId, scope.runId))).for("update");
      const [run] = await tx.select().from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId))).for("update");
      if (!owner || !run || run.status !== "running" || run.runtimeMode !== "native" || owner.resultId
        || owner.issueId !== bound.issueId || owner.issueId !== run.nativeIssueId) return "not_owned";
      if (scope.timedOut) {
        if (owner.phase !== "terminal_failure" || owner.failureCode !== NATIVE_WARM_OWNER_HANDOVER_TIMEOUT || owner.leaseOwner
          || !namedWait(record(owner.failureDetail).waitingForOwner)) return "not_owned";
      } else if (owner.phase !== "observed" || !scope.leaseOwner || owner.leaseOwner !== scope.leaseOwner) return "not_owned";
      const asWaiter = failing && await attemptMayEndWaiter(tx, run, owner, scope.leaseOwner);
      // Reading the owed messages can wait on a wake lock. Check the database clock after that wait.
      if (!scope.timedOut) {
        const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
        if (!owner.leaseExpiresAt || owner.leaseExpiresAt <= new Date(clock.now)) return "not_owned";
      }
      return asWaiter ? "waiter" : "ordinary";
    },
    async after(db: Db, ended: WaiterRun, decision: "ordinary" | "waiter"): Promise<void> {
      const tx = db as unknown as WaiterTx, now = new Date();
      if (decision === "ordinary") {
        if (owner!.phase === "observed") await tx.update(nativeRunFinalizations)
          .set({ leaseOwner: null, leaseExpiresAt: null, updatedAt: now })
          .where(and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.runId, scope.runId)));
        afterTransactionCommit(() => { end.committed = true; });
        return;
      }
      const wait = namedWait(record(owner!.failureDetail).waitingForOwner) ?? namedWait(sameRunClaimOwnerWait(owner!).waitingForOwner);
      if (scope.preparationFailed) await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: ended.errorCode,
        recoveryState: null, leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, nextAttemptAt: null, updatedAt: now,
        failureDetail: { originalFailureCode: ended.errorCode, message: ended.error, providerEventsExist: false, providerSessionEstablished: false,
          ...(wait ? { waitingForOwner: wait } : {}) },
      }).where(and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.runId, scope.runId)));
      await tx.update(heartbeatRuns).set({ nativePhase: "terminal_failure", nativePhaseUpdatedAt: now,
        // No try reached the session, so the next run may resume it, also after a person's Retry (failedOnlyOnControllerLease).
        ...(scope.preparationFailed ? { contextSnapshot: { ...ended.contextSnapshot, [RESUME_PREPARATION_EXHAUSTED_KEY]: true } } : {}) })
        .where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId)));
      const handedBack = await settleWaiterEnd(tx, ended, owner!.issueId, now);
      afterTransactionCommit(() => {
        end.committed = true;
        end.ended = true;
        end.handedBack = handedBack;
      });
    },
  };
  return end;
}
export type WaiterEnd = ReturnType<typeof waiterEnd>;

/** Every end before a turn leaves the same receipt, releases only its own locks and wakes the same workers. Returns whether a
 * message went back in line. */
async function settleWaiterEnd(tx: WaiterTx, run: WaiterRun, issueId: string, now: Date): Promise<boolean> {
  // It decided nothing for the task: the saved-receipt worker reads this mark and hands on what waited behind it.
  await tx.update(nativeRunFinalizations).set({
    failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify({ [REFUSED_WAITER_ENDED_AT_BOUND]: true })}::jsonb`,
  }).where(and(eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId)));
  // A person's messages that started it (its own claimed wake, and wakes merged into it) were never sent: hand them
  // back once, in order, before that claim settles.
  const handedBack = await handBackRefusedWaiterMessages(tx as unknown as Db, { run, issueId }) !== null;
  // Its own claimed wake ends with it, as a run's end settles it.
  await settleNativeTerminalWake(tx as unknown as Db, run);
  await tx.update(issues).set({ executionRunId: null, executionAgentNameKey: null, executionLockedAt: null, updatedAt: now })
    .where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId), eq(issues.executionRunId, run.id)));
  await tx.update(issues).set({ checkoutRunId: null, updatedAt: now })
    .where(and(eq(issues.id, issueId), eq(issues.companyId, run.companyId), eq(issues.checkoutRunId, run.id)));
  // What waited behind it (a person's saved message) is the task's next turn: hint each saved wake, as an obsolete
  // stall notification's end does, so none waits for a status change that may never wake the assignee.
  await notifyDeferredWakesForIssue(tx, { companyId: run.companyId, issueId });
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, run.companyId);
  await notifyLiveRunRecovery(tx, { companyId: run.companyId, runId: run.id, agentId: run.agentId });
  await notifyQueuedRunDispatch(tx, { companyId: run.companyId });
  await notifyExternalAgentSettlement(tx, { companyId: run.companyId, runId: run.id });
  await notifyInstructionCollection(tx, { companyId: run.companyId, runId: run.id });
  await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
  await notifyUnsafeWorkspaceExportRunChange(tx, run);
  await notifyNativeFinalizationWork(tx, { companyId: run.companyId, issueId, runId: run.id });
  // A refusal may have no executor left to return the session's box. Wake its lease worker on the same commit.
  await notifyLiveResourceRecovery(tx, { companyId: run.companyId, runId: run.id });
  // Fork: no attempt may be left to close the run's debug trace.
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.obsoleteStallTraceSeal);
  return handedBack;
}

/**
 * Ends a run's wait on a warm owner that did not hand its session over within the bound: the run ends before any
 * provider turn, so the task keeps its session and its continuation resumes it. The owner is left to a person.
 * Written under the caller's row locks; the caller throws the returned error.
 */
async function endOwnerWaitAtBound(tx: Parameters<Parameters<Db["transaction"]>[0]>[0], input: {
  companyId: string; agentId: string; issueId: string; runId: string; waitingForOwner: NativeRetainedOwnerWait;
  run: typeof heartbeatRuns.$inferSelect; waitingSince: string; waitedMs: number; now: Date | string; refusedBy?: string;
}): Promise<NativeWarmOwnerHandoverTimeoutError> {
  const { run, waitingSince, waitedMs } = input;
  const clock = { now: input.now };
  // The owner was asked on every re-check and did not hand the session over. Stop waiting: the run ends before
  // any provider turn, so the task keeps its session and its continuation resumes it. The owner is left to a
  // person (Stop on its run); it is never abandoned here, which could lose the turns it holds unsaved.
  const timeout = new NativeWarmOwnerHandoverTimeoutError(input.waitingForOwner, Math.floor(waitedMs / 1000), input.refusedBy);
  const owner = { runId: input.waitingForOwner.runId, controllerBootId: input.waitingForOwner.controllerBootId };
  await tx.update(nativeRunFinalizations).set({
    phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, nextAttemptAt: null,
    recoveryState: null, failureCode: NATIVE_WARM_OWNER_HANDOVER_TIMEOUT,
    failureDetail: { originalFailureCode: NATIVE_WARM_OWNER_HANDOVER_TIMEOUT, message: timeout.message,
      recoveryMode: record(run.runnerProfileJson).sessionCheckpoint ? "same_session_resume" : "bootstrap_retry",
      providerSessionEstablished: false, providerEventsExist: false,
      waitingForOwner: { ...owner, since: waitingSince }, waitedSeconds: timeout.waitedSeconds,
      ...(input.refusedBy ? { refusedBy: input.refusedBy } : {}) },
    updatedAt: new Date(),
  }).where(eq(nativeRunFinalizations.runId, input.runId));
  await tx.update(heartbeatRuns).set({ nativePhase: "terminal_failure", nativePhaseUpdatedAt: new Date() })
    .where(eq(heartbeatRuns.id, input.runId));
  // Fork: only where the person had read that the run waits. A refused run says why it did not start.
  if (input.refusedBy) await endRefusedWait(tx as unknown as Db, { companyId: input.companyId, agentId: input.agentId, runId: input.runId }, input.refusedBy);
  else await endSaidWait(tx as unknown as Db, { companyId: input.companyId, agentId: input.agentId, runId: input.runId }, "save_not_finished");
  const holder = input.refusedBy ? null : await readWarmOwnerAnswer(tx, { companyId: input.companyId, waitingForOwner: { ...owner, since: waitingSince } });
  await appendHeartbeatRunEvent(tx as unknown as Db, { companyId: input.companyId, runId: input.runId, agentId: input.agentId,
    eventType: "lifecycle", stream: "system", level: "error",
    // Fork: with what the holder answered, if it did.
    message: input.refusedBy ? `native continuation stopped waiting: not let in again for ${timeout.waitedSeconds} s (${input.refusedBy}); the task keeps its session`
      : `native continuation stopped waiting: the controller holding this session did not hand it over in ${
      timeout.waitedSeconds} s (${holder!.text}); the task keeps its session`,
    payload: { code: NATIVE_WARM_OWNER_HANDOVER_TIMEOUT, retryReasonCode: NATIVE_WARM_OWNER_HANDOVER_TIMEOUT,
      ownerRunId: owner.runId, ownerControllerBootId: owner.controllerBootId, waitedSeconds: timeout.waitedSeconds,
      ...(input.refusedBy ? { refusedBy: input.refusedBy } : {}), ...(holder?.answer ? { ownerAnswer: holder.answer } : {}) } });
  // Fork: the owner of a refused run was perhaps never asked for: it is not named as wedged.
  if (input.refusedBy) return timeout;
  // Repeated timeouts on one task within the hour name the owner once, for whoever watches for a wedged controller.
  const since = new Date(new Date(clock.now).getTime() - WARM_OWNER_WEDGED_WINDOW_MS);
  const recent = await tx.select({ code: sql<string>`${heartbeatRunEvents.payload}->>'code'` }).from(heartbeatRunEvents)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId))
    .where(and(eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      eq(heartbeatRunEvents.eventType, "lifecycle"), gte(heartbeatRunEvents.createdAt, since),
      inArray(sql`${heartbeatRunEvents.payload}->>'code'`, [NATIVE_WARM_OWNER_HANDOVER_TIMEOUT, NATIVE_WARM_OWNER_WEDGED]),
      sql`${heartbeatRunEvents.payload}->>'refusedBy' is null`));
  const timeouts = recent.filter(row => row.code === NATIVE_WARM_OWNER_HANDOVER_TIMEOUT).length;
  if (timeouts >= WARM_OWNER_WEDGED_TIMEOUTS && !recent.some(row => row.code === NATIVE_WARM_OWNER_WEDGED)) {
    await appendHeartbeatRunEvent(tx as unknown as Db, { companyId: input.companyId, runId: input.runId, agentId: input.agentId,
      eventType: "lifecycle", stream: "system", level: "error",
      message: `warm owner wedged: the controller holding this task's session did not hand it over ${timeouts} times in the last hour`,
      payload: { code: NATIVE_WARM_OWNER_WEDGED, ownerRunId: owner.runId, ownerControllerBootId: owner.controllerBootId,
        timeouts, windowSeconds: WARM_OWNER_WEDGED_WINDOW_MS / 1000 } });
  }
  return timeout;
}

export async function deferNativeRunForBusyAgentDirectory(db: Db, input: {
  companyId: string; runId: string; leaseOwner?: string; retryAt: Date; maxDeferrals: number;
  failureText?: string;
  /** The time the deferred run is due: `retryAt`, or earlier at the bound of an owner wait it carries. */
  onDeferred?: (dueAt: Date) => void;
}): Promise<"deferred" | "pre_admission" | "refused"> {
  let dueAt = input.retryAt;
  let ended: NativeWarmOwnerHandoverTimeoutError | undefined;
  const outcome = await deferNativeRunForBusyAgentDirectoryInTransaction(db, input, due => { dueAt = due; }, error => { ended = error; });
  // The owner wait the attempt's claim carried is past its bound: the run ends there instead of deferring again.
  if (ended) throw ended;
  if (outcome === "deferred") input.onDeferred?.(dueAt);
  return outcome;
}

async function deferNativeRunForBusyAgentDirectoryInTransaction(db: Db, input: {
  companyId: string; runId: string; leaseOwner?: string; retryAt: Date; maxDeferrals: number; failureText?: string;
}, deferredUntil: (dueAt: Date) => void, endedAtBound: (error: NativeWarmOwnerHandoverTimeoutError) => void): Promise<"deferred" | "pre_admission" | "refused"> {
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
      || (["run", "issue"].includes(String(cancellation.scope)) && ["pending", "acknowledged"].includes(String(cancellation.dispatchState))))
      return "refused";
    // The owner wait the attempt's claim carried is past its hand-over bound: the run ends there, before any write of
    // a deferral, instead of being due again at a bound that has already passed. The bound decides before the
    // deferral limit, so a run reaching both ends with the named hand-over timeout.
    const exhausted = deferrals >= input.maxDeferrals;
    const claimedWait = namedWait(sameRunClaimOwnerWait(owner).waitingForOwner);
    const waitedMs = claimedWait ? new Date(clock.now).getTime() - Date.parse(claimedWait.since) : 0;
    if (claimedWait && waitedMs >= WARM_OWNER_HANDOVER_TIMEOUT_MS && !waiterStopRecorded(run)) {
      endedAtBound(await endOwnerWaitAtBound(tx, { companyId: input.companyId, agentId: run.agentId, issueId: current.issueId,
        runId: input.runId, waitingForOwner: { runId: claimedWait.runId, controllerBootId: claimedWait.controllerBootId },
        run, waitingSince: claimedWait.since, waitedMs, now: clock.now }));
      return "refused";
    }
    if (exhausted) return "refused";
    await notifyNativeFinalizationWork(tx, { companyId: input.companyId, issueId: current.issueId, runId: input.runId });
    await tx.update(heartbeatRuns).set({ contextSnapshot: { ...context, agentDirectoryBusyDeferrals: deferrals + 1 }, updatedAt: new Date() })
      .where(eq(heartbeatRuns.id, input.runId));
    const detail = record(owner.failureDetail);
    // A same-run retry's claim cleared the coordinator's detail; what it carried from the wait it consumed (the warm
    // owner and since when, the recovery mode) goes back, so the next claim waits on the same owner on the same clock,
    // and the retry is never due past that wait's bound.
    // An unstarted retry (attempt 0) that waited on no named owner keeps its own checkpoint's mode and stays with the
    // same-run dispatcher. A claim that waited on a named owner, or a retry past its first provider attempt, carries
    // the claim's provenance back, so the next claim sees what this one saw and the existing recovery routes it.
    const claimed = sameRunClaimOwnerWait(owner);
    const unstarted = owner.attempt === 0;
    const carried = claimed.waitingForOwner || !unstarted ? claimed : {};
    const fromSameRunClaim = unstarted && Boolean(input.leaseOwner?.includes(":resume:") && currentSameRunResumeClaim(owner));
    const dueAt = dueWithinOwnerWaitBound(input.retryAt, claimed.waitingForOwner, WARM_OWNER_HANDOVER_TIMEOUT_MS);
    deferredUntil(dueAt);
    await tx.update(nativeRunFinalizations).set({
      phase: "retryable_failure", leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null,
      nextAttemptAt: dueAt,
      recoveryState: "resuming_session", failureCode: NATIVE_AGENT_DIRECTORY_BUSY_WAIT,
      failureDetail: {
        recoveryMode: record(run.runnerProfileJson).sessionCheckpoint ? "same_session_resume" : "bootstrap_retry",
        providerSessionEstablished: false, providerEventsExist: false,
        ...carried,
        ...(fromSameRunClaim ? { [FROM_SAME_RUN_CLAIM_KEY]: true } : {}),
        ...detail,
        ...(claimed.waitingForOwner ? { lastFailure: input.failureText ?? "Another run of this agent is still using its files" } : {}),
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
}): Promise<{ remoteCwd: string; admittedBy: "committed_result" | "start_failure_stopped" | "stopped_follower" | "refused_turn_follower" | "model_refusal" }> {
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
  // Fork: the failed attachment owns the suspension, not a result. The lease,
  // allocation and Runner's own settled identity must still match below.
  const modelRefusal = owner?.failureCode === "native_provider_model_rejected" && Boolean(await suspendedModelRefusal(db, input));
  const stoppedWithoutResult = startFailureStopped || stoppedFollower || refusedTurnFollower || modelRefusal;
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
      : refusedTurnFollower ? "refused_turn_follower" : modelRefusal ? "model_refusal" : "committed_result" };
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
    runnerProfileJson: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, input.currentRunId), eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
    eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId)));
  if (!current) return { kind: "missing_evidence", reason: "current_binding" };
  const source = await findNativeSessionResumeRun(db, { ...input, beforeCreatedAt: current.createdAt, includeProgressBarrier: true });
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
  // Fork: no session opened, so there is no new supervisor snapshot. Restore
  // just the settled command journal. The provider checkpoint is the one of the
  // last writer, as at admission, never a fabricated recovery record.
  if (source.errorCode === "native_provider_model_rejected" && profile.nativeControllerRecovery == null) {
    const owners = await piModelRefusalOwners(db, { ...input, runId: input.currentRunId }, source.id);
    if (owners) return { kind: "suspended_model_follower", checkpoint: owners.checkpoint,
      snapshot: owners.saved.sessionCheckpoint as PersistedNativeSession,
      metadata: readNativeControllerRecovery(owners.saved.nativeControllerRecovery, owners.saved.sessionCheckpoint) };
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

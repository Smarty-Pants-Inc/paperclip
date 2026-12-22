import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
  nativeRunResults, type Db } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON } from "@paperclipai/shared";
import { readRunStartDecision } from "../../modules/run-dispatch/index.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { LEASE_RELEASE_DEFERRAL_KEY, type LeaseReleaseDeferral } from "../environment-lease-release-deferral.js";
import { hasPendingRunCleanup } from "../execution-blocker.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "../heartbeat/run-terminal-statuses.js";
import { startsPastOpenDependency } from "../heartbeat/queued-dependency-start.fork.js";
import { issueService } from "../issues.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { isBorrowedReusableSandboxLease } from "../sandbox-creation-operations.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { NATIVE_AGENT_DIRECTORY_BUSY_WAIT, NATIVE_RESUME_PREPARATION_FAILED, NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { settleNativeTerminalWake } from "./native-run-projection.js";
import { nativeSessionProviderEvidence } from "./native-session-resume.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { REFUSED_WAITER_ENDED_AT_BOUND } from "./refused-waiter-end-receipt.js";
import { handBackRefusedWaiterMessages, handedBackDecision } from "./refused-waiter-handback.js";
import { currentSameRunResumeClaim } from "./same-run-resume-disposition.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "executionRunId" | "checkoutRunId">;

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** On the claim's history entry: the start rule of this wake, not the strict rule, admitted the claim. */
export const START_RULE_WAKE_KEY = "startRuleWakeId";

/** Every recorded Stop or cancellation, pending or settled: it settles its own way. */
const STOP_KEYS = ["personStop", "personStopHeld", "cancellation", "startupCancellation", "nativeCancellation",
  "executionCancellation", "stoppedWhileWaitingForOwner"] as const;

/** The start rule's answer, freshly read. `again`: this wake was already handed back once by an earlier refused waiter. */
export type OwnerWaiterStart = { starts: true } | { starts: false; code: string; reason: string; again: boolean };

/** A claim the start rule admitted, handed back before any provider work (its preparation failed, or the agent's files
 * were busy): it still only waited, so the same rule judges it again. */
export function carriedStartRuleWait(run: Run, owner: Owner): boolean {
  return owner.attempt === 0 && !!run.wakeupRequestId
    && (owner.failureCode === NATIVE_RESUME_PREPARATION_FAILED || owner.failureCode === NATIVE_AGENT_DIRECTORY_BUSY_WAIT)
    && currentSameRunResumeClaim(owner)?.[START_RULE_WAKE_KEY] === run.wakeupRequestId;
}

/**
 * A run that waited on another controller's warm session and did nothing else: judged by the START rule of its own wake,
 * freshly read, as if it were still queued. The strict resumption rule is for a run that broke in the middle. Null when
 * this is not such a run (it did provider work, has a recorded Stop, or its wake is not its own): the strict rule stays.
 * A stalled-blocker notice keeps its own check (readStallWaiter). Under the claim's task, coordinator and run locks.
 */
export async function readOwnerWaiterStart(tx: Db, task: Task, run: Run, owner: Owner, now: Date): Promise<OwnerWaiterStart | null> {
  const context = record(run.contextSnapshot), detail = record(owner.failureDetail), result = record(run.resultJson);
  if (run.status !== "running" || run.runtimeMode !== "native" || !run.wakeupRequestId || run.processStartedAt || run.sessionIdAfter
      || task.executionRunId !== run.id || (task.checkoutRunId && task.checkoutRunId !== run.id) || context.issueId !== task.id
      || context.wakeReason === ISSUE_BLOCKER_STALLED_WAKE_REASON
      || !run.runnerProfileJson?.nativeExecutionInput || run.runnerProfileJson.nativeControllerRecovery
      || record(run.runnerProfileJson.sessionCheckpoint).activeTurnId != null
      || STOP_KEYS.some(key => result[key] != null) || nativeRunHasStopRequest(run.resultJson)
      || owner.attempt !== 0 || owner.resultId || detail.restartOnlyRouting
      || !(owner.failureCode === NATIVE_RETAINED_OWNER_WAIT || carriedStartRuleWait(run, owner))
      || detail.providerEventsExist === true || detail.providerSessionEstablished === true) return null;
  const [wake] = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.status, "claimed"))).for("update");
  if (record(wake?.payload).issueId !== task.id || !await didNoProviderWork(tx, run)) return null;
  const again = handedBackDecision(wake!.id, wake!.payload) !== null;
  const readiness = await issueService(tx).getDependencyReadiness(task.id, tx);
  if (!readiness.isDependencyReady && !await startsPastOpenDependency(tx, run, task.id)) {
    return { starts: false, again, code: "issue_dependencies_blocked",
      reason: "Not started: the task's dependencies are still blocked, and this wake does not run past them" };
  }
  const decision = await readRunStartDecision(tx, { companyId: run.companyId, runId: run.id, now });
  if (!decision) return null;
  return decision.stale ? { starts: false, again, code: decision.errorCode, reason: decision.reason } : { starts: true };
}

/** No journal, result, turn, launch or provider event of its own. */
export async function didNoProviderWork(tx: Db, run: Run): Promise<boolean> {
  const [journal] = await tx.select({ id: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.companyId, run.companyId), eq(nativeRunnerCheckpoints.runId, run.id))).limit(1);
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  const [turn] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, ["turn.accepted", "turn.started", "turn.completed"]))).limit(1);
  return !journal && !result && !turn && !await hasNativeExecutionStartEvidence(tx, run)
    && !(await nativeSessionProviderEvidence(tx, [run.id])).has(run.id);
}

/**
 * The start rule refused the waiter: it ends now, with that rule's reason, as a queued run it refuses would. No provider
 * turn started, so the task keeps its status and session and gets no hold; a person's messages go back in line as
 * theirs, once; what waited behind it goes on when its box is given back. Under the claim's row locks.
 */
export async function settleRefusedOwnerWaiter(tx: Db, run: Run, issueId: string, refusal: { code: string; reason: string }, now: Date): Promise<Run> {
  const scope = { companyId: run.companyId, issueId, agentId: run.agentId, runId: run.id };
  const { code, reason } = refusal;
  await notifyNativeFinalizationWork(tx, scope);
  await notifyExecutionRunWork(tx, scope);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.obsoleteStallTraceSeal);
  await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", nextAttemptAt: null, recoveryState: null, failureCode: code,
    failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, message: reason, providerEventsExist: false,
      providerSessionEstablished: false, [REFUSED_WAITER_ENDED_AT_BOUND]: true },
    leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, updatedAt: now,
  }).where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueId),
    eq(nativeRunFinalizations.runId, run.id)));
  const [ended] = await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: now, updatedAt: now, error: reason, errorCode: code,
    nativePhase: "terminal_failure", nativePhaseUpdatedAt: now,
    resultJson: { ...run.resultJson, stopReason: code, cancellation: requestedRunCancellation({}, reason) },
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "running"))).returning();
  if (!ended) throw new Error("native_refused_owner_wait_run_changed");
  await giveBackRefusedWaiterBox(tx, ended, now);
  await handBackRefusedWaiterMessages(tx, { run: ended, issueId });
  await settleNativeTerminalWake(tx, ended);
  await tx.update(issues).set({ executionRunId: null, executionAgentNameKey: null, executionLockedAt: null, updatedAt: now })
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(issues.executionRunId, run.id)));
  await tx.update(issues).set({ checkoutRunId: null, updatedAt: now })
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(issues.checkoutRunId, run.id)));
  await notifyDeferredWakesForIssue(tx, scope);
  await appendHeartbeatRunEvent(tx, { ...scope, eventType: "lifecycle", level: "info", stream: "system", message: reason,
    payload: { code, reason: "owner_waiter_start_refused", wakeupRequestId: run.wakeupRequestId } });
  return ended;
}

/**
 * A refused waiter ends in the database, with no executor to give its box back, so the lease sweep is told now. The
 * session's own box is asked to be stopped and kept: a reusable box that this run resumed and did not make. It was being
 * kept before the run took it, so this keeps nothing new, and it ends as every reusable box does. Any other lease (one
 * that cannot be reused, or a box this run made, which holds no session) is left to the ordinary cleanup.
 */
export async function giveBackRefusedWaiterBox(tx: Db, run: Pick<Run, "id" | "companyId">, now: Date): Promise<void> {
  // Asked of the write as well as the read: a release another pass has recorded since is that pass's decision.
  const undecided = and(eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
    eq(environmentLeases.status, "active"), sql`not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ? ${LEASE_RELEASE_DEFERRAL_KEY})`);
  const leases = await tx.select().from(environmentLeases).where(undecided);
  const owed: LeaseReleaseDeferral = { reason: "refused_owner_waiter", attempts: 0, retryAt: now.toISOString(),
    failingSince: now.toISOString(), providerResourceDisposition: "stop_and_retain" };
  for (const lease of leases) {
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.orphanActiveLeases, JSON.stringify({ companyId: run.companyId, runId: run.id, leaseId: lease.id }));
    if (record(lease.metadata?.sandboxLeaseAcquisition).outcome !== "resumed" || !await isBorrowedReusableSandboxLease(tx, lease)) continue;
    await tx.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb)
      || ${JSON.stringify({ [LEASE_RELEASE_DEFERRAL_KEY]: owed })}::jsonb` }).where(and(eq(environmentLeases.id, lease.id), undecided));
  }
}

/**
 * The refused waiter of this task whose box is not confirmed given back, if any. The task's next run stays queued until
 * it is: started earlier it gets a new box, and the session's backup is refused there (backup_without_reusable_lease).
 * No timer lets it go: an acquisition's own 20 s settle wait is shorter than a stop. Every step of the release signals
 * the queue again.
 */
export async function refusedWaiterHoldingBox(tx: Db, input: { companyId: string; agentId: string; issueId: string; runId: string }): Promise<string | null> {
  const waiters = await tx.selectDistinct({ id: heartbeatRuns.id }).from(environmentLeases)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId)))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId)))
    .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.issueId, input.issueId),
      inArray(environmentLeases.status, ["active", "pending_cleanup"]), eq(environmentLeases.leasePolicy, "reuse_by_environment"),
      eq(heartbeatRuns.agentId, input.agentId), ne(heartbeatRuns.id, input.runId),
      inArray(heartbeatRuns.status, [...HEARTBEAT_RUN_TERMINAL_STATUSES]),
      sql`(${nativeRunFinalizations.failureDetail}->>${REFUSED_WAITER_ENDED_AT_BOUND} = 'true' or ${nativeRunFinalizations.failureDetail} ? 'obsoleteStallWakeId')`));
  for (const { id } of waiters) if (await hasPendingRunCleanup(tx, input.companyId, id)) return id;
  return null;
}

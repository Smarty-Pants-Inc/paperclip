import { and, eq, isNull, like, or } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunnerCheckpoints, type Db } from "@paperclipai/db";
import { hasAcknowledgedNativeRunStopRequest, hasRecordedUserStopRequest } from "../acknowledged-native-stop.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { writeExecutionControl } from "../execution-control-notifications.js";
import { nativeRunOnlyWaitedForPredecessor, PREDECESSOR_WAIT_ENDED } from "../native-local-process-stop.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { carriesInheritedRunnerIdentity } from "./native-inherited-runner-retry.js";

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * Fork: this native run never asked for a Runner. The executor records its request before a backend can start, attach or adopt
 * one, and a remote controller writes its journal before the first command. So a run with neither was still being prepared: it
 * was sending or unpacking the pack, or it paused between two tries of that. Nothing of it can still work, and the conversation
 * is as the run before it left it.
 *
 * A follow-up carries the process number of the run before it from its admission on. Exactly that number is not its own. A run
 * that took over another controller's Runner, or whose Runner the provider starts itself as a task, is never proven here. Two
 * others have a proof and a rule of their own and are left to them: one that waited for the turn before it to be saved
 * (nativeRunOnlyWaitedForPredecessor), and one that no executor had claimed yet (personStartupStopDidNoProviderWork).
 */
export async function nativeRunAskedForNoRunner(db: Pick<Db, "select">, input: { companyId: string; runId: string;
  /** For a caller that leaves the decision to the teardown of the closed run, which a run without a claim gets as well. */
  unclaimedToo?: boolean }): Promise<boolean> {
  const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    nativeSessionId: heartbeatRuns.nativeSessionId, createdAt: heartbeatRuns.createdAt, runtimeMode: heartbeatRuns.runtimeMode,
    processPid: heartbeatRuns.processPid, processGroupId: heartbeatRuns.processGroupId, processStartedAt: heartbeatRuns.processStartedAt,
    sessionIdAfter: heartbeatRuns.sessionIdAfter, result: heartbeatRuns.resultJson, profile: heartbeatRuns.runnerProfileJson,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  if (!run || run.runtimeMode !== "native" || run.sessionIdAfter !== null || object(run.result).firstTurnDispatchCommitted === true
    || object(run.profile).nativeControllerRecovery != null) return false;
  if ((run.processPid !== null || run.processGroupId !== null || run.processStartedAt !== null)
    && !await carriesInheritedRunnerIdentity(db, run)) return false;
  const ofRun = { companyId: input.companyId, runId: input.runId };
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, ofRun.companyId), eq(heartbeatRunEvents.runId, ofRun.runId),
    // A recorded turn is work, also when nothing else of its Runner is left in the events.
    or(executionStartedEventPredicate(), like(heartbeatRunEvents.eventType, "turn.%"), eq(heartbeatRunEvents.eventType, PREDECESSOR_WAIT_ENDED)))).limit(1);
  if (started) return false;
  const [coordinator] = await db.select({ attempt: nativeRunFinalizations.attempt }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, ofRun.companyId), eq(nativeRunFinalizations.runId, ofRun.runId))).limit(1);
  if (!coordinator || coordinator.attempt === 0 && !input.unclaimedToo) return false;
  const [journal] = await db.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, ofRun.companyId), eq(nativeRunnerCheckpoints.runId, ofRun.runId))).limit(1);
  if (journal) return false;
  const leases = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, ofRun.companyId), eq(environmentLeases.heartbeatRunId, ofRun.runId)));
  return leases.every(lease => object(lease.metadata).runnerTaskLease !== true);
}

/**
 * Fork: a person's acknowledged Stop ended the run, and it had asked for no Runner. A retry of the same run keeps the older rule:
 * the hold that is recorded for it is also what gives its claim back (native-finalization-reconciler.ts names its owner ":resume:").
 */
export async function personStoppedBeforeRunner(db: Pick<Db, "select">, run: Parameters<typeof hasAcknowledgedNativeRunStopRequest>[0]): Promise<boolean> {
  return run.status === "cancelled" && hasRecordedUserStopRequest(run) && hasAcknowledgedNativeRunStopRequest(run)
    && !await retriesUnderItsOwnClaim(db, run) && await nativeRunAskedForNoRunner(db, { companyId: run.companyId, runId: run.id });
}

async function retriesUnderItsOwnClaim(db: Pick<Db, "select">, run: { id: string; companyId: string }): Promise<boolean> {
  const [coordinator] = await db.select({ leaseOwner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  return coordinator?.leaseOwner?.includes(":resume:") === true;
}

/**
 * Fork: a Stop is written on the run before its server hears of it. A start that comes to its last check in between is refused and
 * ends, and its executor knows of no Stop that would let it settle its claim. The claim would then hold the task's next message until
 * it runs out, up to a minute. So the claim is given back once the run is closed as stopped, and only if it is still exactly the one
 * under which that executor ended and the run asked for no Runner.
 */
export async function giveBackClaimOfStoppedStart(db: Db, run: { id: string; companyId: string },
  claim: { leaseOwner: string; attempt: number; waitedForSave?: true }): Promise<boolean> {
  const scope = { companyId: run.companyId, runId: run.id };
  const [closed] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  if (closed?.status !== "cancelled") return false;
  const noLaunch = claim.waitedForSave ? nativeRunOnlyWaitedForPredecessor : nativeRunAskedForNoRunner;
  if (!await noLaunch(db, scope)) return false;
  const given = await writeExecutionControl(db, [DELIVERY_QUEUES.executionFinalization, DELIVERY_QUEUES.accounting], tx => tx.update(nativeRunFinalizations).set({
    phase: "terminal_failure", failureCode: "native_retry_cancelled", nextAttemptAt: null,
    leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, recoveryState: null, updatedAt: new Date(),
  }).where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.phase, "observed"),
    eq(nativeRunFinalizations.leaseOwner, claim.leaseOwner), eq(nativeRunFinalizations.attempt, claim.attempt), isNull(nativeRunFinalizations.resultId),
  )).returning({ runId: nativeRunFinalizations.runId }), scope);
  return given.length > 0;
}

import { and, desc, eq, inArray, lte } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { hasAcknowledgedNativeRunStopRequest } from "../acknowledged-native-stop.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { hasRecoveredCleanupStopReceipt, hasStoppedEphemeralPluginTaskCleanupReceipt } from "../remote-execution-termination.js";
import { readRunCancellation } from "../run-cancellation.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { hasNativeProviderOrRunnerEvidence, isUnacknowledgedPersonRunOnlyStop, messageInterruptedRun } from "./pre-provider-person-stop.js";

type Source = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "nativeIssueId" | "runtimeMode" | "status" | "resultJson">;

function undispatchedPersonStop(run: Source, issueId: string): boolean {
  const result = run.resultJson;
  if (run.runtimeMode !== "native" || run.status !== "cancelled" || run.nativeIssueId !== issueId ||
      result?.cancelledByActorType !== "user" || typeof result.cancelledByUserId !== "string" || !result.cancelledByUserId.trim() ||
      messageInterruptedRun(result) || !hasAcknowledgedNativeRunStopRequest(run) || parseObject(result.nativeCancellation).dispatched !== false) return false;
  const cancellation = readRunCancellation(result);
  return !cancellation || (cancellation.source === "operator" && cancellation.initiator.type === "user" &&
    cancellation.initiator.id === result.cancelledByUserId);
}

/** Release only: the empty start has no work to reconcile. */
export async function emptyStartupStop(db: Db, run: Source, issueId: string | undefined) {
  return !!issueId && undispatchedPersonStop(run, issueId) && !await hasNativeProviderOrRunnerEvidence(db, run);
}

/** The stopped run's environment is still in use, or its stop is not proven. A proven stop with
 * only the deletion left holds nothing back, as for every other start (execution-blocker.ts). */
async function environmentUnsettled(db: Db, run: Source) {
  const leases = await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
    inArray(environmentLeases.status, ["active", "pending_cleanup"])));
  return leases.some(lease => !hasRecoveredCleanupStopReceipt(lease) && !hasStoppedEphemeralPluginTaskCleanupReceipt(lease));
}

/** For a message saved after the Stop. The empty start left its task open. A
 * blocked or closed task holds another decision, and that one has its own rules
 * for the messages that wait. The message also waits for the environment. The
 * pass over saved messages asks again until both are settled. */
export async function emptyStartupStopMayResume(db: Db, run: Source, issueId: string) {
  if (!await emptyStartupStop(db, run, issueId)) return false;
  const [open] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId),
    eq(issues.id, issueId), inArray(issues.status, ["todo", "in_progress", "in_review"])));
  return !!open && !await environmentUnsettled(db, run);
}

/** Only the latest run can be the predecessor. */
async function latestTaskRun(db: Db, companyId: string, issueId: string, agentId: string) {
  const [latest] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeIssueId: heartbeatRuns.nativeIssueId,
    runtimeMode: heartbeatRuns.runtimeMode, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, finishedAt: heartbeatRuns.finishedAt,
    resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["nativeCancellation", "cancellation",
      "cancelledByUserId", "cancelledByActorType", "queuedCommentInterruptQueueId", "queuedCommentInterruptTarget",
      "interruptionSource", "startupCancellation"]),
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(boundRunIssueIdSql(), issueId))).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return latest;
}

/** The empty start whose saved messages can start now, if the latest run is one. */
export async function resumableStartupStop(db: Db, companyId: string, issueId: string, agentId: string) {
  const latest = await latestTaskRun(db, companyId, issueId, agentId);
  return latest && await emptyStartupStopMayResume(db, latest, issueId) ? latest.id : null;
}

/** Every pass that starts a saved message asks this under the task's lock, also
 * one that knows only a settled hold and not the stopped run. */
export async function savedMessageAwaitsEnvironment(db: Db, companyId: string, issueId: string, agentId: string) {
  const latest = await latestTaskRun(db, companyId, issueId, agentId);
  return !!latest && await emptyStartupStop(db, latest, issueId) && environmentUnsettled(db, latest);
}

/** A checkpoint can arrive after release. Recheck work at admission, under
 * the task lock. Leave ordinary session selection and account compatibility
 * to session preparation. */
export async function startupStopHasLateWork(db: Db, companyId: string, issueId: string, agentId: string) {
  const latest = await latestTaskRun(db, companyId, issueId, agentId);
  if (!latest || latest.nativeIssueId !== issueId || latest.runtimeMode !== "native") return false;
  const deadline = latest.status === "failed" && latest.errorCode === "execution_finalization_deadline_exceeded" &&
    isUnacknowledgedPersonRunOnlyStop(latest);
  return (deadline || undispatchedPersonStop(latest, issueId)) && await hasNativeProviderOrRunnerEvidence(db, latest)
    && !await askedForRunnerBeforeItsEnd(db, latest);
}

/** Fork: the server records its request for a Runner before anything of a start can work. With that record from before the run's end, the work was
 * known when the Stop was settled: the task got its hold, or a person had already closed it. Whoever settled that decided about this work, so
 * the next message is an ordinary one. */
async function askedForRunnerBeforeItsEnd(db: Db, run: { id: string; companyId: string; finishedAt: Date | null }): Promise<boolean> {
  if (!run.finishedAt) return false;
  const [asked] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, run.companyId),
    eq(heartbeatRunEvents.runId, run.id), executionStartedEventPredicate(), lte(heartbeatRunEvents.createdAt, run.finishedAt))).limit(1);
  return asked !== undefined;
}

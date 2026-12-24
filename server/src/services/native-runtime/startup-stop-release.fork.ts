import { and, desc, eq, inArray, lte, sql } from "drizzle-orm";
import { environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, workspaceOperations, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { hasAcknowledgedNativeRunStopRequest } from "../acknowledged-native-stop.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { hasRecoveredCleanupStopReceipt, hasStoppedEphemeralPluginTaskCleanupReceipt } from "../remote-execution-termination.js";
import { readRunCancellation } from "../run-cancellation.js";
import { executionStartedEventPredicate } from "../pre-dispatch-execution-evidence.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { hasNativeProviderOrRunnerEvidence, messageInterruptedRun } from "./pre-provider-person-stop.js";
import { personStoppedStart } from "./stopped-start.fork.js";
import { lastWordOnBlock } from "./person-block.fork.js";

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

/** Only a person's later comment may use the ordinary interaction path while
 * the task still waits on a dependency. Admission reads this again under lock. */
export async function startupStopGate(db: Db, run: Source & { agentId: string }, issueId: string) {
  if (!await emptyStartupStop(db, run, issueId)) return null;
  const [task] = await db.select({ id: issues.id, companyId: issues.companyId, status: issues.status,
    blockedTransitionAt: issues.blockedTransitionAt, assignee: issues.assigneeAgentId }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, issueId), inArray(issues.status, ["todo", "in_progress", "in_review", "blocked"])));
  if (!task || await environmentUnsettled(db, run)) return null;
  if (task.status !== "blocked") return "open" as const;
  if (task.assignee !== run.agentId) return null;
  const { listIssueDependencyReadinessMap } = await import("../issues.js");
  const readiness = (await listIssueDependencyReadinessMap(db, run.companyId, [issueId])).get(issueId);
  if (!readiness?.unresolvedBlockerIssueIds.length) return null;
  // The person's last word counts, also when it names the tasks to wait for: a message from before it waits.
  return { blockedAt: task.blockedTransitionAt, personal: (await lastWordOnBlock(db, task))?.saidAt ?? null };
}

export function emptyStartupStopMayResume(gate: Awaited<ReturnType<typeof startupStopGate>>, writtenAt: Date | null) {
  return gate === "open" || Boolean(gate && writtenAt && (!gate.blockedAt || writtenAt > gate.blockedAt)
    && (!gate.personal || writtenAt > gate.personal));
}

/** Only the latest run can be the predecessor. */
async function latestTaskRun(db: Db, companyId: string, issueId: string, agentId: string) {
  const [latest] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeIssueId: heartbeatRuns.nativeIssueId,
    runtimeMode: heartbeatRuns.runtimeMode, driverKind: heartbeatRuns.driverKind, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, finishedAt: heartbeatRuns.finishedAt,
    resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["nativeCancellation", "cancellation",
      "cancelledByUserId", "cancelledByActorType", "firstTurnDispatchCommitted", "executionCancellation", "queuedCommentInterruptQueueId", "queuedCommentInterruptTarget",
      "interruptionSource", "startupCancellation"]),
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(boundRunIssueIdSql(), issueId))).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return latest;
}

/** A decision can also hold a message behind a confirmed Stop of a turn. Revisit only that exact predecessor;
 * resumeRemoteStopComments still checks the Stop, the execution and the message before it can start. */
export async function resumableStartupStop(db: Db, companyId: string, issueId: string, agentId: string, afterStopRunId?: string | null) {
  const latest = await latestTaskRun(db, companyId, issueId, agentId);
  if (afterStopRunId && latest?.id === afterStopRunId && latest.status === "cancelled") return latest.id;
  return latest && await startupStopGate(db, latest, issueId) ? latest.id : null;
}

/** Every pass that starts a saved message asks this under the task's lock, also
 * one that knows only a settled hold and not the stopped run. */
export async function savedMessageAwaitsEnvironment(db: Db, companyId: string, issueId: string, agentId: string) {
  const latest = await latestTaskRun(db, companyId, issueId, agentId);
  return !!latest && await emptyStartupStop(db, latest, issueId) && await environmentUnsettled(db, latest) && !await filesSaved(db, latest);
}

/** The recovery has saved the stopped run's files and verified them. It stops the run's writer first, so nothing of the environment is owed to
 * a message then: one that waited for those files starts (saved-stop-message.ts), and so does one that waited on another hold. */
async function filesSaved(db: Db, run: Source) {
  const [saved] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, run.companyId), eq(workspaceOperations.heartbeatRunId, run.id),
    eq(workspaceOperations.phase, "workspace_finalize"), eq(workspaceOperations.status, "succeeded"),
    sql`${workspaceOperations.metadata}->>'owningService' = 'workspace_recovery'`)).limit(1);
  return !!saved;
}

/** A checkpoint can arrive after release. Recheck work at admission, under
 * the task lock. Leave ordinary session selection and account compatibility
 * to session preparation. */
export async function startupStopHasLateWork(db: Db, companyId: string, issueId: string, agentId: string) {
  const latest = await latestTaskRun(db, companyId, issueId, agentId);
  if (!latest || latest.nativeIssueId !== issueId || latest.runtimeMode !== "native") return false;
  // A stopped Pi start in a sandbox: its Runner is evidence, but not of work, and it may not have ended yet. The next start asks the
  // record and the sandbox itself, and only a proof lets it go on in the conversation (stopped-start-sandbox.fork.ts).
  if (latest.driverKind === "pi_rpc" && personStoppedStart(latest) && await ranInSandbox(db, companyId, latest.id)) return false;
  return undispatchedPersonStop(latest, issueId) && await hasNativeProviderOrRunnerEvidence(db, latest)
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

async function ranInSandbox(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [lease] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .innerJoin(environments, and(eq(environments.id, environmentLeases.environmentId), eq(environments.driver, "sandbox")))
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId))).limit(1);
  return lease !== undefined;
}

import { and, desc, eq, inArray } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import { hasAcknowledgedNativeRunStopRequest } from "../acknowledged-native-stop.js";
import { heartbeatRunJsonKeys } from "../heartbeat/run-json-keys.js";
import { readRunCancellation } from "../run-cancellation.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { hasNativeProviderOrRunnerEvidence, isUnacknowledgedPersonRunOnlyStop } from "./pre-provider-person-stop.js";

type Source = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "nativeIssueId" | "runtimeMode" | "status" | "resultJson">;

function undispatchedPersonStop(run: Source, issueId: string): boolean {
  const result = run.resultJson;
  if (run.runtimeMode !== "native" || run.status !== "cancelled" || run.nativeIssueId !== issueId ||
      result?.cancelledByActorType !== "user" || typeof result.cancelledByUserId !== "string" || !result.cancelledByUserId.trim() ||
      result.queuedCommentInterruptQueueId != null || result.queuedCommentInterruptTarget != null ||
      !hasAcknowledgedNativeRunStopRequest(run) || parseObject(result.nativeCancellation).dispatched !== false) return false;
  const cancellation = readRunCancellation(result);
  return !cancellation || (cancellation.source === "operator" && cancellation.initiator.type === "user" &&
    cancellation.initiator.id === result.cancelledByUserId);
}

/** Release only: the empty start has no work to reconcile. */
export async function emptyStartupStop(db: Db, run: Source, issueId: string | undefined) {
  return !!issueId && undispatchedPersonStop(run, issueId) && !await hasNativeProviderOrRunnerEvidence(db, run);
}

/** For a message saved after the Stop. The empty start left its task open. A
 * blocked or closed task holds another decision, and that one has its own rules
 * for the messages that wait. While the stopped run's environment is still in
 * use or owes its cleanup, the message waits too: the pass that ends the lease
 * goes through the saved messages again. */
export async function emptyStartupStopMayResume(db: Db, run: Source, issueId: string) {
  if (!await emptyStartupStop(db, run, issueId)) return false;
  const [open] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, run.companyId),
    eq(issues.id, issueId), inArray(issues.status, ["todo", "in_progress", "in_review"])));
  if (!open) return false;
  const [unsettled] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
    inArray(environmentLeases.status, ["active", "pending_cleanup"]))).limit(1);
  return !unsettled;
}

/** A checkpoint can arrive after release. Recheck work at admission, under
 * the task lock. Only the latest run can be the predecessor. Leave ordinary
 * session selection and account compatibility to session preparation. */
export async function startupStopHasLateWork(db: Db, companyId: string, issueId: string, agentId: string) {
  const [latest] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeIssueId: heartbeatRuns.nativeIssueId,
    runtimeMode: heartbeatRuns.runtimeMode, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    resultJson: heartbeatRunJsonKeys(heartbeatRuns.resultJson, ["nativeCancellation", "cancellation",
      "cancelledByUserId", "cancelledByActorType", "queuedCommentInterruptQueueId", "queuedCommentInterruptTarget"]),
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(boundRunIssueIdSql(), issueId))).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (!latest || latest.nativeIssueId !== issueId || latest.runtimeMode !== "native") return false;
  const deadline = latest.status === "failed" && latest.errorCode === "execution_finalization_deadline_exceeded" &&
    isUnacknowledgedPersonRunOnlyStop(latest);
  return (deadline || undispatchedPersonStop(latest, issueId)) && hasNativeProviderOrRunnerEvidence(db, latest);
}

import { stopPress } from "./person-stop-clock.js";
import { CRASH_START_OWED, CRASH_START_OWED_TEXT, crashStartOwed, crashStoppedAfter } from "./native-runtime/crash-start-owed.fork.js";
import { notifyUnsafeWorkspaceExportRecovery } from "./unsafe-workspace-export-notifications.js";
import { personStoppedAfterDirection, readAgentDirection } from "./agent-direction.fork.js";
import { nativeEffectiveRunTerminalStateSql, nativeEffectiveRunTerminalStateSqlText } from "./native-runtime/native-accepted-outcome.js";
import { isAgentDirectoryPreparationWait, isWorkspacePreparationWait } from "./pre-dispatch-execution-evidence.js";
import { assertDurableChatWakeupRequest, assertDurableChatWakeupReceipt, type DurableChatWakeupRequest } from "./durable-chat-wakeup.js";
import { notifyExecutionRunWork } from "./execution-control-notifications.js";
import { canSelectFreshWorkspace, freshReadinessSchema, retainedIssueWorkspaceForRetry, type ContinuationReadiness } from "./fresh-workspace-continuation.js";
import { verifiedWorkspaceSnapshotReceipt } from "./workspace-recovery-snapshot.js";
import { readTaskRetryIntent, retireTaskRetriesContinuedBy, taskRetryMutationAllowed } from "./task-retry.js";
import { readBoundAcceptedInteractionId, readStrandedAcceptedConfirmation } from "./stopped-accepted-confirmation.js";
import { canActorRetryConversation } from "../lib/conversation-wake-policy.js";
import { hasNativeExecutionStartEvidence, suspendedByCleanDrain } from "./native-runtime/native-restart-recovery.js";
import { personStopOutcome } from "./person-stop-result.js";
import { hasRecordedUserStopRequest, isAcknowledgedNativeStop, recordedStopRequest } from "./acknowledged-native-stop.js";
import { keepStalledConversation, RUN_STALLED_CODE, stalledStopUnderWay, stallHoldEndedBefore, stoppedAsStalled } from "./native-runtime/kept-restart-source.fork.js";
import { nativeRunTurnStopRequested } from "./native-runtime/status-decision-committer.js";
import { endedAsInterrupted, readStallTurnStop, settleStalledHold, stalledRunStillOwned } from "./stalled-turn.fork.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, readPredecessorRetirementFallback, readReplaceBeforeReuseMarker, type PredecessorRetirementFallback } from "./native-runtime/predecessor-retirement.js";
import { NATIVE_PRE_DISPATCH_FAILURE_CODE } from "./heartbeat/run-failure-cause.js";
import { isPreDispatchExecutionWaitVerified } from "./pre-dispatch-execution-wait.js";
import { UNRECOVERED_FILES_NOTICE_KIND } from "@paperclipai/shared";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { CONTINUE_FROM_SAVED_STATE_TEXT, gitStateSaveRest, gitStateSaveRestCauseText, readSystemRecovery,
  savedFilesUnrecoverable, spentProviderSave, unrecoverableSavedFilesFailure, unrecoverableSavedFilesNotice } from "./system-recovery-state.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";
import { GIT_STATE_RESTORED_KEY } from "./git-state-restore.js";
import { hasVerifiedWorkspaceRepair } from "./workspace-recovery-receipt.js";
import { readMigratedLegacyWorkspaceSource } from "./legacy-workspace-recovery-migration.js";
import { readNativeWorkspaceSyncReference } from "./native-runtime/native-workspace-sync.js";
import { pendingFailedWriterCapture, preserveNativeFailedWorkspace, preserveTaskRemoteWorkspaceWriter } from "./native-runtime/native-failed-workspace-recovery.js";
import { createHash } from "node:crypto";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { canContinueCancelledRun, readRunCancellation, recordedUserStop, userStopBoundaryAt } from "./run-cancellation.js";
import { readQueuedInteractionResponse } from "./queued-interaction-response.js";
import { isCancelledNativeStartup, isFailedNativePreparation, isFailedNativePreparationRetryAncestor } from "./cancelled-native-startup.js";
import { hasNativeLocalProcessStop, hasHistoricalSuspendedNativeSession, nativeGatedRunNeverLaunched, nativeRunNeverLaunched, nativeRunOnlyWaitedForPredecessor, recordedLocalExecutionStopped, recordUnidentifiedLocalRunnerStop } from "./native-local-process-stop.js";
import { completeTerminatedLocalNativeSessionCleanup, completeTerminatedRemoteNativeSessionCleanup, nativeSessionCleanupBlock } from "../vendor/paperclip-runner/index.js";
import { hasRecoveredCleanupStopReceipt, hasRemoteTerminationReceipt, remoteLeaseCleanupScope } from "./remote-execution-termination.js";
import { z } from "zod";
import { and, desc, eq, gt, inArray, isNotNull, isNull, ne, not, or, sql, type SQL } from "drizzle-orm";
import {
  agents, agentWakeupRequests, approvals, chatMessageLinks, issueApprovals, issueThreadInteractions,
  environmentLeases, heartbeatRuns, issueComments, issueRecoveryActions,
  issues, nativeRunFinalizations, nativeRunResults, type Db,
} from "@paperclipai/db";
import { executionBlockerPredicate, getExecutionBlocker, hasPendingRunCleanup, nativeExecutionRecoveryActionPredicate, restoreHoldPredicate, restoreHoldReleasedForCurrentOwnerPredicate } from "./execution-blocker.js";
import { buildExecutionContinuation } from "./execution-continuation.js";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { persistActivity } from "./activity-log.js";
import { activeIssueInteractionCondition, askedBeforeAnswer } from "./issue-question-context.js";

import { hasHermesGatewayTerminalStopProof } from "@paperclipai/hermes-paperclip-adapter/gateway/server";
import { historicalAdapterType, isConversationAdapter } from "./conversation-continuation.js";
import { queuedCommentIdsFromWakePayload } from "./issue-queued-comment-queue.js";
import { CHAT_CONVERSATION_ID_KEY, DEFERRED_WAKE_CONTEXT_KEY, readWakeChatConversationId } from "../lib/queued-comment-context.js";
import { chatRunSourceMessageId } from "./chat-channels/run-origin.js";
import { isRunCutByPause } from "./governance-pause-stop.js";
import { personMessageWakeRequestSql } from "./person-own-wake.js";
import { HttpError } from "../errors.js";
import { readObject } from "../lib/objects.js";
import { undeliveredLegacyUserCommentIds } from "./queued-comment-delivery.js";
import { canResumePreservedResultFinalization, newerResultAttempt } from "./preserved-result-finalization.js";
import { retireSavedResult, savedResultRetirementProof, type SavedResultRetirement } from "./superseded-preserved-result.fork.js";
import { ownStopOnMessage, savedInputFollowsStops } from "./saved-receipt-authority.js";
import { isServerReplacementInterruption } from "./server-replacement-interruption.js";
import { normalizeAgentNameKey } from "./agent-name-key.js";
import { canonicalExecutionUuid, isCanonicalExecutionUuid } from "./execution-identity.js";
import { liftInterruptionBlock } from "./interruption-block-release.js";
import { COORDINATOR_BUSY_MESSAGE, lockSourceCoordinator } from "./source-coordinator-lock.js";
import { postgresErrorCode } from "./transient-lock-contention.js";

type Run = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "status" | "startedAt" | "finishedAt" | "createdAt" |
  "issueId" | "nativeIssueId" | "nativeSessionId" | "runnerInstanceId" | "runtimeMode" |
  "runtimeModeResolvedAt" | "errorCode" | "error" | "resultJson" | "contextSnapshot" |
  "runnerProfileJson" | "processPid" | "processGroupId" | "processStartedAt" |
  "sessionIdAfter" | "controllerBootId" | "controllerLeaseExpiresAt" | "executionStage" |
  "responsibleUserId">; // Fork: whose run it was
// `nativeQuestionCancellation` is read only as a requested stop's mark (hasRequestedStopMark).
const continuationContextKeys = ["issueId", "wakeCommentId", "wakeCommentIds", "source", CHAT_CONVERSATION_ID_KEY,
  "connectionIntentResolution", "interactionKind", "interactionStatus", "mutation", "interactionId",
  "nativeQuestionCancellation"];
const continuationContext = sql<Run["contextSnapshot"]>`case
  when ${heartbeatRuns.contextSnapshot} is null then null else (
    select coalesce(jsonb_object_agg(field.key, field.value), '{}'::jsonb)
    from jsonb_each(case when jsonb_typeof(${heartbeatRuns.contextSnapshot}) = 'object'
      then ${heartbeatRuns.contextSnapshot} else '{}'::jsonb end) as field(key, value)
    where field.key in (${sql.join(continuationContextKeys.map(key => sql`${key}`), sql`, `)})
  ) end`;
const preflightProfile = sql<Run["runnerProfileJson"]>`case
  when ${heartbeatRuns.runnerProfileJson} is null then null else (
    select coalesce(jsonb_object_agg(field.key, case when field.key = 'adapterDispatch'
      then jsonb_build_object('adapterType', field.value->'adapterType') else field.value end), '{}'::jsonb)
    from jsonb_each(case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object'
      then ${heartbeatRuns.runnerProfileJson} else '{}'::jsonb end) as field(key, value)
    where field.key in ('adapterDispatch', 'nativeWorkspaceSync', 'remoteWorkspace')
  ) end`;
const continuationRunFields = {
  id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
  status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt, finishedAt: heartbeatRuns.finishedAt,
  createdAt: heartbeatRuns.createdAt, issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId,
  nativeSessionId: heartbeatRuns.nativeSessionId, runnerInstanceId: heartbeatRuns.runnerInstanceId,
  runtimeMode: heartbeatRuns.runtimeMode, runtimeModeResolvedAt: heartbeatRuns.runtimeModeResolvedAt,
  errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error, resultJson: heartbeatRuns.resultJson,
  contextSnapshot: continuationContext, runnerProfileJson: heartbeatRuns.runnerProfileJson,
  processPid: heartbeatRuns.processPid, processGroupId: heartbeatRuns.processGroupId,
  processStartedAt: heartbeatRuns.processStartedAt, sessionIdAfter: heartbeatRuns.sessionIdAfter,
  controllerBootId: heartbeatRuns.controllerBootId, controllerLeaseExpiresAt: heartbeatRuns.controllerLeaseExpiresAt,
  executionStage: heartbeatRuns.executionStage,
  responsibleUserId: heartbeatRuns.responsibleUserId, // Fork
};
const terminal = ["failed", "interrupted", "timed_out", "cancelled"];
const PREVIOUS_EXECUTION_UNVERIFIED = "Paperclip can't confirm that the previous attempt stopped before it started work, so Retry can't continue from it. Your message is saved.";

export function isUserCommentContinuationReason(reason: string | null | undefined): boolean {
  return reason === "issue_commented" || reason === "issue_reopened_via_comment" || reason === "issue_assigned";
}

/** The marks a requested stop leaves on a run's result, whatever its cancellation record later says. A Pause's or a
 * control-plane cancel's run can still finish with a cancellation of source `unknown`, so a mark alone means someone
 * asked: a person's Stop, interrupt or held Stop, and its readmitted input; a manual, governance or tree pause or hold,
 * and its Resume; a reassignment, a change to the task, or its close; a control-plane, startup, native, budget or status
 * decision cancel; a withdrawn or cancelled question; a case hand-off's yield; a retirement retry stop; a held turn
 * ended for a configuration change. */
const REQUESTED_STOP_MARKS = ["personStop", "personStopHeld", "personStopReadmitted", "pauseTurnStop", "pauseStop",
  "pauseReturnedReadmitted", "agentPauseResume", "treeHoldTurnStop", "treeHoldSuppression", "treeHoldResume",
  "executionCancellation", "startupCancellation", "nativeCancellation", "budgetAdmissionStop",
  "reassignmentStopRequested", "reassignmentStopConfirmed", "terminalizationStopConfirmed", "issueMutationStopId",
  "retirementRetryStop", "caseHandoffYieldStop", "caseHandoffId", "caseHandoffExecutionReleased",
  "heldNativeConfigurationEnd", "cancelledByActorType", "cancelledByActorId", "cancelledByUserId", "cancelledByAgentId",
  "cancelledByIssueStatus", "cancelledIssueId", "cancelledInteractionId", "withdrawnInteractionId",
  "withdrawnByActorType", "withdrawnByActorId", "operatorInterrupted", "interruptionSource", "interruptedByActorType",
  "interruptedByActorId", "interruptedIssueId", "queuedCommentInterruptQueueId"] as const;
/** The same for a mark kept in the run's context: a question's cancel request, written when the task closes or the
 * question is withdrawn or cancelled while the run waits for input. */
const REQUESTED_STOP_CONTEXT_MARKS = ["nativeQuestionCancellation"] as const;
const isMarked = (value: unknown) => value != null && value !== false;

/** Whether anyone asked this run to stop: a person's or an agent's cancellation, the operator interrupt, a recorded
 * person's Stop request, an acknowledged native Stop, a person's or a Pause's turn stop, or any mark a requested stop
 * leaves. It uses only helpers that every release branch has, so its code is the same on each. */
export function hasRequestedStopMark(run: Run): boolean {
  const result = run.resultJson, context = run.contextSnapshot;
  const cancellation = readRunCancellation(result);
  return Boolean(cancellation && ["user", "agent"].includes(cancellation.initiator.type))
    || result?.operatorInterrupted === true || hasRecordedUserStopRequest(run) || isAcknowledgedNativeStop(run)
    || nativeRunTurnStopRequested(result) || personStopOutcome(result) !== null
    || REQUESTED_STOP_MARKS.some(mark => isMarked(result?.[mark]))
    || REQUESTED_STOP_CONTEXT_MARKS.some(mark => isMarked(context?.[mark]));
}

/**
 * Fork: the watchdog's own cancellation of a stalled turn (stalled-turn.fork.ts), and no other stop of the run. Its own records are
 * only those that say so: the fence and the request with its code, and a native cancellation that came after that fence.
 */
function onlyTheWatchdogStopped(run: Run): boolean {
  const { startupCancellation, executionCancellation, nativeCancellation, ...others } = run.resultJson ?? {};
  const cancellation = readRunCancellation(run.resultJson);
  const fence = startupCancellation as { errorCode?: unknown; requestedAt?: unknown; budgetEnforcement?: unknown } | null | undefined;
  const native = nativeCancellation as { recordedAt?: unknown } | null | undefined;
  const ownNative = Date.parse(String(native?.recordedAt)) >= Date.parse(String(fence?.requestedAt));
  // A budget's Stop that comes later keeps this fence and writes itself into it.
  return readStallTurnStop(run.resultJson) !== null && fence?.errorCode === RUN_STALLED_CODE && fence.budgetEnforcement == null
    && cancellation?.expected === true && cancellation.source === "control_plane" && cancellation.initiator.type === "system"
    && !hasRequestedStopMark({ ...run, resultJson: { ...others, ...(ownNative ? {} : { nativeCancellation }),
      ...(recordedStopRequest(run)?.errorCode === RUN_STALLED_CODE ? {} : { executionCancellation }) } });
}

function isUnrequestedNativeCancellation(run: Run, coordinator: typeof nativeRunFinalizations.$inferSelect): boolean {
  // Fork: the watchdog's stop of a stalled turn leaves a stop's records, but no one asked for it. Its own records don't count.
  // The mark of anyone else's stop beside them does.
  if (run.runtimeMode === "native" && stoppedAsStalled(run)) return onlyTheWatchdogStopped(run);
  if (run.runtimeMode !== "native" || run.status !== "cancelled" || hasRequestedStopMark(run)) return false;
  // Fork: nor for its interrupt, when that ended the turn as cancelled.
  if (endedAsInterrupted(run.resultJson)) return true;
  // A graceful drain can hand an accepted result to the next finalizer. It projects
  // the cancelled terminal without the executor's cancellation receipt. Only the
  // unconsumed handoff explains an absent receipt; never override a recorded Stop.
  if (run.resultJson?.cancellation === undefined) return suspendedByCleanDrain(coordinator);
  const cancellation = readRunCancellation(run.resultJson);
  return cancellation?.expected === false && ["unknown", "provider", "transport"].includes(cancellation.source)
    && ["system", "provider"].includes(cancellation.initiator.type);
}

function processStopped(pid: number): boolean {
  try { process.kill(pid, 0); return false; }
  catch (error) { return (error as NodeJS.ErrnoException).code === "ESRCH"; }
}

// GitHub supersession stops the stale review after it has a separate queued wake.
// That authorized wake can predate the system cancellation.
async function isSavedGitHubReviewReplacement(
  db: Db, run: Run, issueId: string, commentId: string | null, savedGitHubConversationId: string | null,
): Promise<boolean> {
  if (!commentId || !savedGitHubConversationId || run.runtimeMode !== "native" ||
      run.status !== "cancelled" || run.errorCode !== "github_review_superseded") return false;
  const cancellation = readRunCancellation(run.resultJson);
  if (!cancellation?.expected || cancellation.source !== "control_plane" ||
      cancellation.initiator.type !== "system") return false;
  if ((run.contextSnapshot?.source !== "chat:github" ||
      readWakeChatConversationId(run.contextSnapshot) !== savedGitHubConversationId) &&
      !(await runGitHubSourceInConversation(db, run, savedGitHubConversationId))) return false;
  const undelivered = await undeliveredLegacyUserCommentIds(db, run.companyId, issueId, run.agentId, [commentId]);
  return undelivered.length > 0;
}

// A run started another way (a person moving the task back to todo) can carry
// the GitHub review's identity without a chat:github wake. The review service
// acts for it through that identity, so verify the same source: the run's
// GitHub message must belong to the saved receipt's conversation.
async function runGitHubSourceInConversation(db: Db, run: Run, conversationId: string): Promise<boolean> {
  const [source] = await db.select({
    id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    responsibleUserId: heartbeatRuns.responsibleUserId, activeIdentityContextId: heartbeatRuns.activeIdentityContextId,
    nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId, contextSnapshot: heartbeatRuns.contextSnapshot,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  if (!source) return false;
  // A changed or unverifiable provenance is no match; a database error is retried.
  const messageId = await chatRunSourceMessageId(db, source, { allowLegacyWakeComment: true, provider: "github" })
    .catch(error => { if (error instanceof HttpError) return null; throw error; });
  if (!messageId) return false;
  const [link] = await db.select({ id: chatMessageLinks.id }).from(chatMessageLinks).where(and(
    eq(chatMessageLinks.companyId, run.companyId), eq(chatMessageLinks.commentId, messageId),
    eq(chatMessageLinks.conversationId, conversationId))).limit(1);
  return Boolean(link);
}

function continuationDecisionHolds(companyId: string, wait: { issueId: SQL; actorId: SQL; taskRetrySourceRunId: SQL; answeredCardId: SQL }) {
  return sql<boolean>`(exists (select 1 from ${issueThreadInteractions}
      where ${issueThreadInteractions.companyId} = ${companyId} and ${issueThreadInteractions.issueId} = ${wait.issueId}
        and ${issueThreadInteractions.status} = 'pending'
        and ${activeIssueInteractionCondition({ responsibleUser: wait.actorId })}
        and ${askedBeforeAnswer(sql`answer.id = ${wait.answeredCardId}`)} is not true
        and (${wait.taskRetrySourceRunId} is null or (not (${issueThreadInteractions.kind} in ('ask_user_questions', 'connection_intent')
          and not (${issueThreadInteractions.payload} ?| array['toolAction', 'secretProposal', 'connectionAuthorization'])
          and coalesce(${issueThreadInteractions.payload} #>> '{target,type}', '') <> 'issue_document')
          and not exists (select 1 from ${heartbeatRuns} admitted
            where admitted.company_id = ${companyId} and admitted.id = ${canonicalExecutionUuid(wait.taskRetrySourceRunId)}
              and admitted.created_at > ${issueThreadInteractions.createdAt}))))
    or exists (select 1 from ${issueApprovals} inner join ${approvals}
      on ${approvals.id} = ${issueApprovals.approvalId} and ${approvals.companyId} = ${companyId}
      where ${issueApprovals.companyId} = ${companyId} and ${issueApprovals.issueId} = ${wait.issueId}
        and ${approvals.status} in ('pending', 'revision_requested')))`;
}

export async function hasPendingContinuationDecision(db: Db, input: {
  companyId: string; issueId: string; actorId: string; taskRetrySourceRunId?: string | null; answeredCardId?: string | null;
}): Promise<boolean> {
  const [row] = await db.execute<{ holds: boolean }>(sql`select ${continuationDecisionHolds(input.companyId, {
    issueId: sql`${input.issueId}::uuid`, actorId: sql`${input.actorId}::text`,
    taskRetrySourceRunId: sql`${input.taskRetrySourceRunId ?? null}::text`, answeredCardId: sql`${input.answeredCardId ?? null}::uuid`,
  })} as holds`);
  return row?.holds === true;
}

export async function pendingContinuationDecisionWaits(db: Db, companyId: string,
  waits: Array<{ id: string; issueId: string; actorId: string; taskRetrySourceRunId: string | null; answeredCardId: string | null }>): Promise<Set<string>> {
  if (!waits.length) return new Set();
  const rows = await db.execute<{ id: string }>(sql`select held.id from unnest(
      ${sql.param(waits.map(wait => wait.id))}::text[], ${sql.param(waits.map(wait => wait.issueId))}::uuid[],
      ${sql.param(waits.map(wait => wait.actorId))}::text[], ${sql.param(waits.map(wait => wait.taskRetrySourceRunId))}::text[],
      ${sql.param(waits.map(wait => wait.answeredCardId))}::uuid[])
      as held(id, issue_id, actor_id, source_run_id, answered_card_id)
    where ${continuationDecisionHolds(companyId, { issueId: sql`held.issue_id`, actorId: sql`held.actor_id`,
      taskRetrySourceRunId: sql`held.source_run_id`, answeredCardId: sql`held.answered_card_id` })}`);
  return new Set(rows.map(row => row.id));
}

/** Fork: messages that a question held come back when the person closes it. That is when they ask for them again, not when they wrote them. */
async function givenBackByPersonAt(db: Db, companyId: string, issueId: string, payload: unknown, writtenAt: Date | undefined): Promise<Date | null> {
  const card = readObject(payload)?.restoredFromCard;
  if (!writtenAt || !z.string().guid().safeParse(card).success) return null;
  const [closed] = await db.select({ at: sql<string | null>`coalesce(${issueThreadInteractions.dismissedAt}, ${issueThreadInteractions.resolvedAt})` }).from(issueThreadInteractions)
    .where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.issueId, issueId), eq(issueThreadInteractions.id, card as string),
      or(isNotNull(issueThreadInteractions.dismissedAt), isNotNull(issueThreadInteractions.resolvedByUserId))));
  const at = closed?.at ? new Date(closed.at) : null;
  return at && at > writtenAt ? at : null;
}

/** Called under the issue lock, in the transaction that creates the new turn.
 * A user request authorizes a new conversation, not replay of the failed run.
 * Unknown action outcomes and all prior records stay intact.
 */
export async function admitExplicitNativeContinuation(input: {
  db: Db; companyId: string; issueId: string; agentId: string;
  actorType: string | null | undefined; actorId: string | null | undefined;
  reason: string | null; commentId: string | null; successorRunId: string;
  failedRunId?: string | null;
  taskRetryRequestId?: string;
  queuedCommentInterruptId?: string;
  /** Internal delivery of an unconsumed, user-authored saved queue entry. */
  queuedCommentRequestId?: string;
  /** Fork: only the locked, re-verified question receipt can take this path. */
  resumingSavedResultAnswer?: boolean;
  /** Fork: the answer to a card waited for the server's own start after a crash (native-runtime/crash-start-returned.fork.ts), so the run can have
   * ended after it. */
  answerCameBack?: boolean;
  /** Fork: the person asked for a new conversation. */
  newConversation?: boolean;
  durableChatRequest?: DurableChatWakeupRequest;
  interactionPayload?: unknown;
  dryRun?: boolean;
  onBlocked?: (reason: string, message: string) => void;
}): Promise<{ previousRunId: string; commentId: string | null; failedRunId?: string; taskRetryRequestId?: string; queuedCommentInterruptId?: string;
  readiness?: ContinuationReadiness; savedAnswerActionId?: string } | null> {
  const { db, companyId, issueId, agentId, actorId, commentId } = input;
  const blocked = (reason: string, message: string) => { input.onBlocked?.(reason, message); return null; };
  let blocker: Awaited<ReturnType<typeof getExecutionBlocker>> = null;
  const refused = (reason: string, message: string) => blocker ? blocked(reason, message) : null;
  // Fork: the agent that broke this one's turn off with a comment gave it a new direction. That one comment goes a person's message's way.
  const direction = input.actorType === "agent" && actorId && commentId && isUserCommentContinuationReason(input.reason)
    ? await readAgentDirection(db, { companyId, issueId, agentId, actorId, commentId }) : null;
  if (!actorId || input.actorType !== "user" && !direction) return null;
  const retry = input.reason === "retry_failed_run" &&
    z.string().guid().safeParse(input.failedRunId).success;
  const decisionResponse = !retry && !input.taskRetryRequestId && !input.queuedCommentInterruptId &&
    !input.queuedCommentRequestId && input.reason === "issue_commented" && input.interactionPayload
    ? await readQueuedInteractionResponse(db, companyId, issueId, input.interactionPayload) : null;
  // Fork: an answer's request also names the message its turn was asked with. The answer is the person's word here, unless that message is newer.
  const [newerMessage] = decisionResponse && commentId && z.string().guid().safeParse(commentId).success ? await db.select({ id: issueComments.id }).from(issueComments)
    .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.id, commentId), gt(issueComments.createdAt, decisionResponse.comment.createdAt))) : [];
  const decided = decisionResponse && !newerMessage && decisionResponse.comment.authorType === "user" &&
    decisionResponse.comment.authorUserId === actorId && !decisionResponse.toolActionOutcome ? decisionResponse : null;
  if (!retry && !input.taskRetryRequestId && !input.queuedCommentInterruptId && !decided && (!commentId || !z.string().guid().safeParse(commentId).success ||
      !isUserCommentContinuationReason(input.reason))) return null;
  const [task] = await db.select().from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, issueId),
  ));
  if (!task || task.assigneeAgentId !== agentId || task.status === "cancelled"
    || task.status === "done" && !input.queuedCommentInterruptId) return null;
  // R53: after a refused Git-state Retry restored the last saved files, the task
  // waits for the person's message. Their message ends that wait and is the turn.
  if (commentId && !input.taskRetryRequestId && !input.dryRun && z.string().guid().safeParse(commentId).success
      && (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, issueId), eq(issueComments.id, commentId), eq(issueComments.authorType, "user"),
        isNull(issueComments.deletedAt), sql`length(trim(${issueComments.body})) > 0`)).limit(1)).length) {
    const now = new Date();
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
      ownerType: "system", resolutionNote: "person_message_continues" }).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      inArray(issueRecoveryActions.status, ["active", "escalated"]),
      sql`${issueRecoveryActions.evidence} ? ${GIT_STATE_RESTORED_KEY}`));
  }
  const [retryWake] = input.taskRetryRequestId ? await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, input.taskRetryRequestId),
    eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.requestedByActorId, actorId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
  )) : [];
  const taskRetry = readTaskRetryIntent(retryWake?.payload);
  if (input.taskRetryRequestId && (!taskRetry || taskRetry.generationId !== retryWake?.id || taskRetry.actorId !== actorId)) return null;
  const [interruptQueue] = input.queuedCommentInterruptId ? await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, input.queuedCommentInterruptId),
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt'->>'actorId' = ${actorId}`,
  )) : [];
  const response = interruptQueue
    ? await readQueuedInteractionResponse(db, companyId, issueId, interruptQueue.payload) : decided;
  const queuedInterrupt = Boolean(interruptQueue && (response || (commentId &&
    queuedCommentIdsFromWakePayload(interruptQueue.payload).includes(commentId))));
  if (input.queuedCommentInterruptId && !queuedInterrupt) return null;
  const [savedQueue] = input.queuedCommentRequestId ? await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.id, input.queuedCommentRequestId),
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
  )) : [];
  const queuedRequest = Boolean(savedQueue && commentId &&
    !savedQueue.idempotencyKey?.startsWith("chat-inbound:") &&
    queuedCommentIdsFromWakePayload(savedQueue.payload).includes(commentId));
  if (input.queuedCommentRequestId && !queuedRequest) return null;
  const chatRequest = input.durableChatRequest;
  let savedChatRequestId: string | undefined;
  let savedGitHubConversationId: string | null = null;
  if (chatRequest) {
    assertDurableChatWakeupRequest(chatRequest, { companyId, issueId, agentId, commentId,
      requestedByActorType: input.actorType ?? undefined, requestedByActorId: actorId });
    if (chatRequest.failedRunRetry || !chatRequest.resumeDeferred) return null;
    const [receipt] = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.id, chatRequest.id), eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    ));
    if (!receipt || !commentId || !queuedCommentIdsFromWakePayload(receipt.payload).includes(commentId)) return null;
    assertDurableChatWakeupReceipt(chatRequest, receipt);
    savedChatRequestId = receipt.id;
    const context = readObject(receipt.payload?.[DEFERRED_WAKE_CONTEXT_KEY]);
    // Fork: a person's comment that joined this receipt renamed its source, but not its conversation. The stopped run must
    // be the GitHub review of the same conversation (isSavedGitHubReviewReplacement).
    if (context) savedGitHubConversationId = readWakeChatConversationId(context);
  }
  let partiallyDeliveredQueue = false;
  if (queuedRequest) {
    const ids = queuedCommentIdsFromWakePayload(savedQueue!.payload);
    const undelivered = await undeliveredLegacyUserCommentIds(db, companyId, issueId, agentId, ids);
    // A partly consumed queue still owns its remaining input. Admission and
    // adoption both recheck the durable queue and discard already delivered IDs.
    if (undelivered.at(-1) !== commentId) return null;
    partiallyDeliveredQueue = undelivered.length !== ids.length;
  }
  const [comment] = direction ? [direction.comment] : retry || taskRetry || response ? [] : await db.select().from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    eq(issueComments.id, commentId!), eq(issueComments.authorType, "user"),
    queuedInterrupt ? undefined : eq(issueComments.authorUserId, actorId), isNull(issueComments.createdByRunId),
    isNull(issueComments.deletedAt),
  ));
  if (!retry && !taskRetry && !response && !comment?.body.trim()) return null;
  const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
  if (!agent || (!isConversationAdapter(agent.adapterType) && agent.adapterType !== "paperclip_runner")) return null;
  const agentIsNative = agent.adapterType === "paperclip_runner";
  const interruptIntent = interruptQueue?.payload?.queuedCommentInterrupt as Record<string, unknown> | undefined;
  const interruptRequestedAt = typeof interruptIntent?.requestedAt === "string" ? new Date(interruptIntent.requestedAt) : null;
  const nativeQueuedSend = queuedInterrupt && agentIsNative;
  if (nativeQueuedSend && (!interruptRequestedAt || !Number.isFinite(interruptRequestedAt.getTime())))
    return blocked("send_intent_missing", "Send the saved message again to continue.");
  const requestedAt = nativeQueuedSend ? interruptRequestedAt!
    : response?.comment.createdAt ?? await givenBackByPersonAt(db, companyId, issueId, input.interactionPayload, comment?.createdAt) ?? comment?.createdAt ?? retryWake?.requestedAt ?? new Date();
  // The person's own message that a Pause saved. The Resume sends it: it is newer than the run that Pause cut, however old the message is.
  // Until then the agent's own gate refuses every wake (heartbeat/queue.ts). A run's own saved input is not one (person-own-wake.ts).
  const pauseSaved = commentId ? (await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId), personMessageWakeRequestSql,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    // The company's Stop also keeps a message from a chat channel (pause-turn-before-cancel.ts), whose receipt has no such mark.
    sql`(${agentWakeupRequests.payload}#>'{executionWait,savedAtPauseStop}' = 'true'::jsonb
      or ${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%')`,
  ))).some(wake => queuedCommentIdsFromWakePayload(wake.payload).includes(commentId)) : false;
  if (!input.dryRun) await preserveTaskRemoteWorkspaceWriter(db, companyId, issueId);
  blocker = await getExecutionBlocker(db, companyId, issueId);
  // Fork: the server still owes this task a start in its saved conversation. This message or Retry waits for it, and goes with it.
  if (agentIsNative && !input.newConversation && !retry && !input.durableChatRequest && !queuedInterrupt && !taskRetry?.modelCorrection
      && await crashStartOwed(db, { companyId, issueId, agentId })) return blocked(CRASH_START_OWED, CRASH_START_OWED_TEXT);
  if (agentIsNative && (queuedRequest || taskRetry || input.answerCameBack) && !queuedInterrupt && await crashStoppedAfter(db, { companyId, issueId, userId: input.actorId ?? null,
    commentIds: queuedCommentIdsFromWakePayload(savedQueue?.payload) }, requestedAt))
    return blocked("message_predates_stop", "This message arrived before the previous run stopped. Send a new message to continue.");
  const [boundary] = await db.select({ createdAt: issueComments.createdAt }).from(issues).innerJoin(issueComments, and(
    eq(issueComments.companyId, issues.companyId), eq(issueComments.issueId, issues.id),
    eq(issueComments.id, issues.conversationBoundaryCommentId),
  )).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId), sql`${issues.conversationAgentId} is not null`)).limit(1);
  const actions = await db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    boundary ? or(gt(issueRecoveryActions.createdAt, boundary.createdAt), nativeExecutionRecoveryActionPredicate(),
      restoreHoldPredicate(),
      blocker?.recoveryActionId ? eq(issueRecoveryActions.id, blocker.recoveryActionId) : undefined) : undefined,
    not(restoreHoldReleasedForCurrentOwnerPredicate()),
    or(executionBlockerPredicate(), and(
      inArray(issueRecoveryActions.cause, ["native_workspace_sync_out_unrecoverable", "native_workspace_sync_out_retry_exhausted"]),
      // A saved run reference can precede settlement of its preservation
      // operation. Keep its result in the decision throughout that window.
      or(sql`${issueRecoveryActions.evidence}#>>'{workspaceRecovery,status}' = 'recovered'`, and(
        inArray(issueRecoveryActions.status, ["active", "escalated"]),
        sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled','running','awaiting_evidence')`,
        sql`exists (select 1 from ${nativeRunFinalizations} f
          where f.company_id = ${companyId} and f.issue_id = ${issueId} and f.phase = 'terminal_failure'
            and f.run_id::text = ${issueRecoveryActions.evidence}->>'runId' and f.result_id is not null)`)),
      sql`${issueRecoveryActions.evidence}->'executionReconciliation' is null`,
      sql`${issueRecoveryActions.evidence}->'explicitUserContinuation' is null`,
      sql`not exists (select 1 from ${heartbeatRuns} completed
        join ${nativeRunFinalizations} finalized on finalized.run_id = completed.id and finalized.company_id = completed.company_id
        join ${nativeRunResults} result on result.id = finalized.result_id and result.run_id = completed.id and result.company_id = completed.company_id
        where completed.company_id = ${companyId} and result.issue_id = ${issueId}
          and completed.id = ${canonicalExecutionUuid(sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`)}
          and completed.runtime_mode = 'native' and completed.status = 'succeeded' and finalized.phase = 'committed'
          and result.schema_status = 'accepted' and ${sql.raw(nativeEffectiveRunTerminalStateSqlText("result.result_json"))} = 'succeeded')`,
    )),
  )).for("update");
  const sourceChecks: Array<{ id?: string; cause: string; evidence: Record<string, unknown> }> =
    actions.map(action => ({ id: action.id, cause: action.cause, evidence: action.evidence }));
  if (nativeQueuedSend) {
    const [latest] = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
        eq(heartbeatRuns.runtimeMode, "native"),
        or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId),
          sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)))
      .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
    if (latest?.status === "succeeded") {
      const { busy, coordinator } = await lockSourceCoordinator(db, companyId, latest.id);
      if (busy) return blocked("controller_settling", COORDINATOR_BUSY_MESSAGE);
      const [completed] = await db.select({ agentId: heartbeatRuns.agentId, status: heartbeatRuns.status,
        runtimeMode: heartbeatRuns.runtimeMode, finishedAt: heartbeatRuns.finishedAt,
        nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId, contextSnapshot: continuationContext,
      }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, latest.id))).for("update");
      if (!completed || completed.agentId !== agentId || completed.runtimeMode !== "native"
        || completed.status !== "succeeded" || !completed.finishedAt
        || (completed.nativeIssueId ?? completed.issueId ?? completed.contextSnapshot?.issueId) !== issueId
        || coordinator?.phase !== "committed" || coordinator.leaseOwner || adapterExecutionControls.has(latest.id))
        return blocked("controller_settling", "Waiting for the previous run to finish recovery. Your message will start automatically.");
      const [result] = coordinator.resultId ? await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
        eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId),
        eq(nativeRunResults.runId, latest.id), eq(nativeRunResults.id, coordinator.resultId),
        eq(nativeRunResults.schemaStatus, "accepted"),
        sql`${nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson)} = 'succeeded'`,
      )).limit(1) : [];
      if (!result || await hasPendingRunCleanup(db, companyId, latest.id))
        return blocked("cleanup_pending", "Waiting for the previous run to finish cleanup. Your message is saved.");
    }
    if (latest?.runtimeMode === "native" && ["cancelled", "failed"].includes(latest.status) &&
        !sourceChecks.some(source => (source.evidence.runId ?? source.evidence.sourceRunId) === latest.id)) {
      sourceChecks.push({ cause: "native_continuation_requires_reconciliation", evidence: { runId: latest.id } });
    }
  }
  if (taskRetry && !sourceChecks.some(source => (source.evidence.runId ?? source.evidence.sourceRunId) === taskRetry.sourceRunId)) {
    const { busy, coordinator } = await lockSourceCoordinator(db, companyId, taskRetry.sourceRunId);
    if (busy) return blocked("controller_settling", COORDINATOR_BUSY_MESSAGE);
    const [source] = await db.select(continuationRunFields).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, taskRetry.sourceRunId), eq(heartbeatRuns.agentId, agentId),
    )).for("update");
    if (!source || (source.nativeIssueId ?? source.issueId ?? source.contextSnapshot?.issueId) !== issueId
      || adapterExecutionControls.has(source.id) ||
      !(await isFailedNativePreparation(db, source, coordinator)
        || source.errorCode === "adapter_failed" && await isFailedNativePreparationRetryAncestor(db, source, coordinator)
        || await isPreDispatchExecutionWaitVerified(db, source))) return refused("previous_execution_unverified", PREVIOUS_EXECUTION_UNVERIFIED);
    sourceChecks.push({ cause: "legacy_execution_requires_reconciliation", evidence: { runId: source.id } });
  }
  if (!sourceChecks.length && !nativeQueuedSend) return null;
  if (blocker && blocker.recoveryActionId === null) return null;
  if (await hasPendingContinuationDecision(db, { companyId, issueId, actorId,
    taskRetrySourceRunId: taskRetry?.sourceRunId ?? null, answeredCardId: response?.source.interactionId ?? null }))
    return blocked("decision_pending", "A pending approval or question must be resolved before this message can start.");
  if (!sourceChecks.length) return null;

  const sources: Run[] = [];
  let readiness: ContinuationReadiness | undefined;
  const freshSources = new Map<string, string>();
  const freshCandidates: Array<{ run: Run; intent: string; cause: string; evidence: Record<string, unknown>;
    remote: boolean; leaseIds: string[] }> = [];
  const stoppedSessions: Array<{ evidence: Record<string, unknown>; retire: () => boolean }> = [];
  const cancelledStartupIds = new Set<string>();
  const superseded = new Map<string, SavedResultRetirement>();
  for (const action of sourceChecks) {
    // R53: a live hold resting on the workspace's Git state continues only through the
    // fallback after a person's refused Retry, never through a strategy chosen here,
    // whether or not the run has an accepted result.
    const liveHold = action.id ? actions.find(row => row.id === action.id) : undefined;
    const liveRest = liveHold && ["active", "escalated"].includes(liveHold.status)
      && !liveHold.evidence[GIT_STATE_RESTORED_KEY] ? readSystemRecovery(liveHold.evidence) : null;
    if (liveRest && gitStateSaveRest(liveRest))
      return blocked("saved_work_user_action_required",
        `${gitStateSaveRestCauseText(liveRest)} ${CONTINUE_FROM_SAVED_STATE_TEXT} Your message is saved.`);
    const runId = action.evidence.runId ?? action.evidence.sourceRunId;
    if (typeof runId !== "string") return blocked("source_missing", "The stopped run could not be identified. Your message is saved.");
    // Canonical UUID validation keeps malformed historical evidence a hold
    // without casting heartbeat_runs.id::text (which defeats heartbeat_runs_pkey).
    let [run] = isCanonicalExecutionUuid(runId)
      ? await db.select({ ...continuationRunFields, runnerProfileJson: preflightProfile }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
      ))
      : [];
    if (!run || run.agentId !== agentId || !terminal.includes(run.status) ||
        (run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId) !== issueId ||
        !run.finishedAt) return blocked("source_unavailable", "The previous execution has not finished or its owner changed. Your message is saved.");
    if (adapterExecutionControls.has(run.id)
      // Fork: a stalled run's hold does not say yet whether its conversation goes on.
      || stalledStopUnderWay(run, action)) return blocked("execution_settling", "Waiting for the previous run to stop. Your message will start automatically.");
    // The in-process control above is visible only on the server that runs the executor. A requested Stop during a
    // legacy run's preparation (no process, no session, no recovery verdict yet) that its controller is still unwinding
    // may yet be settled as never started, so its hold is not a verdict yet on any server.
    if (run.runtimeMode === "legacy" && run.status === "cancelled" && readRunCancellation(run.resultJson)?.expected === true
        && run.resultJson?.executionRecovery === undefined && run.executionStage === "preparing"
        && !run.processPid && !run.processGroupId && !run.processStartedAt && !run.sessionIdAfter && !run.nativeSessionId
        && run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date())
      return blocked("execution_settling", "Waiting for the previous run to stop. Your message will start automatically.");
    // Admission owns the issue. Never wait here for a finalizer that locks the coordinator first.
    const locked = await lockSourceCoordinator(db, companyId, run.id);
    if (locked.busy) return blocked("controller_settling", COORDINATOR_BUSY_MESSAGE);
    let coordinator = locked.coordinator;
    const stalled = run.runtimeMode === "native" && run.status === "cancelled" && run.errorCode === RUN_STALLED_CODE;
    if (stalled) {
      // A dead server may have left a result-less coordinator open. Time alone cannot
      // establish that: preview and commit must both defer to a live writer.
      if (!coordinator || coordinator.issueId !== issueId || await stalledRunStillOwned(db, companyId, run.id))
        return blocked("controller_settling", COORDINATOR_BUSY_MESSAGE);
      if (!input.dryRun) {
        await settleStalledHold(db, { companyId, runId: run.id });
        // The transaction still holds the lock; use the phase and owner after settlement.
        [coordinator] = await db.select().from(nativeRunFinalizations).where(and(
          eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, run.id)));
      }
    }
    const [lockedRun] = await db.select(continuationRunFields).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id),
    )).for("update");
    if (!lockedRun || lockedRun.status !== run.status || lockedRun.agentId !== run.agentId ||
        lockedRun.finishedAt?.getTime() !== run.finishedAt.getTime()) return refused("execution_settling", "Waiting for the previous run to stop. Your message will start automatically.");
    run = lockedRun;
    // A user's message written after their Stop request is new direction even
    // when the stopped native run settled later.
    if (direction && await personStoppedAfterDirection(db, { companyId, issueId, agentId, comment: direction.comment }))
      return blocked("message_predates_stop", "A person has stopped the task since. Send a message to continue.");
    if (direction && run.id !== direction.runId && !(run.errorCode === "execution_reconciliation_required" && !run.startedAt))
      return blocked("message_predates_stop", "Another run of this task has to settle first.");
    const stoppedAt = direction && run.id === direction.runId ? direction.stoppedAt : userStopBoundaryAt(run)!;
    const authorizedAt = pauseSaved && isRunCutByPause(run) ? new Date() : requestedAt;
    // Drizzle's Date loses microseconds. Let the database break ties on the actual comment.
    const press = stopPress(run.resultJson, false);
    const afterBoundary = press && comment && authorizedAt.getTime() === stoppedAt.getTime()
      && Date.parse(press) === stoppedAt.getTime() && comment.createdAt.getTime() === authorizedAt.getTime()
      ? (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, companyId),
        eq(issueComments.issueId, issueId), eq(issueComments.id, comment.id), sql`${issueComments.createdAt} > ${press}::timestamptz`))).length > 0
      : authorizedAt > stoppedAt;
    if (!queuedInterrupt && !queuedRequest && !(input.answerCameBack && decided && !recordedUserStop(run)) && !afterBoundary &&
        !(await isSavedGitHubReviewReplacement(db, run, issueId, commentId, savedGitHubConversationId))) {
      // Fork: a Retry of this failed opening may precede the same run's
      // final recovery write. It can never predate a person's Stop.
      const failed = taskRetry?.sourceRunId === run.id && run.status === "failed" && !recordedUserStop(run)
        ? await (await import("./native-runtime/pre-turn-session.js")).preTurnFailure(db, { companyId, agentId, issueId, runId }) : null;
      if (!failed || failed.person !== actorId || !("retiredLeases" in failed)) return blocked("message_predates_stop",
        "This message arrived before the previous run stopped. Send a new message to continue.");
    }
    const failedPreparation = await isFailedNativePreparation(db, run, coordinator)
      || taskRetry?.sourceRunId === run.id && run.errorCode === "adapter_failed"
        && await isFailedNativePreparationRetryAncestor(db, run, coordinator);
    const unusedAdmission = run.status === "cancelled" && !run.startedAt &&
      run.errorCode === "execution_reconciliation_required" &&
      !run.processPid && !run.processGroupId && !run.nativeSessionId &&
      (!taskRetry || await isPreDispatchExecutionWaitVerified(db, run));
    const sourceRunId = run.id;
    const strategyRequestId = input.taskRetryRequestId ?? input.queuedCommentRequestId ?? savedChatRequestId;
    const strategyEvidence = strategyRequestId && !Object.hasOwn(action.evidence, "systemRecovery")
      ? actions.find(candidate => {
          const recovery = readSystemRecovery(candidate.evidence);
          return candidate.evidence.runId === sourceRunId && recovery?.sourceRunId === sourceRunId &&
            (input.taskRetryRequestId ? recovery.intentId === input.taskRetryRequestId : true);
        })?.evidence ?? action.evidence
      : action.evidence;
    const freshIntent = await canSelectFreshWorkspace({ db, companyId, issueId, agentId, actorId,
      sourceRunId: run.id, evidence: strategyEvidence, taskRetryRequestId: input.taskRetryRequestId,
      queuedRequestId: input.queuedCommentRequestId ?? savedChatRequestId });
    const legacyUserTurn = failedPreparation || run.runtimeMode === "legacy" &&
      action.cause === "legacy_execution_requires_reconciliation" &&
      (isConversationAdapter(agent.adapterType) ||
        // Fork: a start that a person stopped while its folder was being set up changed nothing there. Its own proof below decides.
        (agent.adapterType === "paperclip_runner" && (await hasVerifiedWorkspaceRepair(db, run)
          ? !await isCancelledNativeStartup(db, run, coordinator) : Boolean(freshIntent))));
    // Saved input is a request for a new turn, never permission to undo an
    // operator Stop or redeliver a message already consumed by this run.
    // Fork: a start that fell before its turn began gave its messages back (native-runtime/crash-start-returned.fork.ts).
    if (queuedRequest && !queuedInterrupt && run.resultJson?.crashInputReturned !== true && (run.contextSnapshot?.wakeCommentId === commentId ||
        (Array.isArray(run.contextSnapshot?.wakeCommentIds) && run.contextSnapshot.wakeCommentIds.includes(commentId)))) return null;
    let historicalAdapter: string | null = null;
    if (legacyUserTurn && !failedPreparation) {
      historicalAdapter = await historicalAdapterType(db, run);
      // A settings change never converts a known process/webhook execution into
      // a conversation. Those adapters retain their reconciliation contract.
      if (historicalAdapter && !isConversationAdapter(historicalAdapter)) {
        if (!(taskRetry && run.id !== taskRetry.sourceRunId && freshIntent && agentIsNative &&
              historicalAdapter === "paperclip_runner" && run.status === "failed"))
          return refused("previous_execution_unverified", PREVIOUS_EXECUTION_UNVERIFIED);
        if (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date())
          return refused("execution_settling", "Waiting for the previous run to stop. Your message will start automatically.");
        if (await hasPendingRunCleanup(db, companyId, run.id))
          return refused("cleanup_pending", "Waiting for the previous run to finish cleanup. Your message is saved.");
        if (!await isFailedNativePreparationRetryAncestor(db, run, coordinator))
          return refused("previous_execution_unverified", PREVIOUS_EXECUTION_UNVERIFIED);
      }
      if (!historicalAdapter && agent.adapterType === "paperclip_runner") return refused("previous_execution_unverified", PREVIOUS_EXECUTION_UNVERIFIED);
    }
    const interruptedByThisClick = queuedInterrupt &&
      interruptIntent?.targetRunId === run.id && run.resultJson?.operatorInterrupted === true &&
      run.resultJson?.interruptionSource === "issue_comment_interrupt" && run.resultJson?.interruptedIssueId === issueId &&
      run.resultJson?.interruptedByActorType === "user" && run.resultJson?.interruptedByActorId === actorId &&
      run.resultJson?.queuedCommentInterruptQueueId === input.queuedCommentInterruptId;
    if (nativeQueuedSend && authorizedAt <= run.finishedAt! && !interruptedByThisClick)
      return blocked("send_predates_stop", "Send the saved message again now that the previous run has stopped.");
    if (coordinator && coordinator.phase !== "committed" && coordinator.resultId &&
        readSystemRecovery(action.evidence)) {
      const [completedResult] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
        eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId),
        eq(nativeRunResults.runId, run.id), eq(nativeRunResults.id, coordinator.resultId),
        eq(nativeRunResults.schemaStatus, "accepted"),
        sql`${nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson)} = 'succeeded'`,
      )).limit(1);
      const recovery = readSystemRecovery(action.evidence);
      // Fork: only the old writer's own completed save can retire its hold.
      // The newer run is a reason not to apply the result, never a save receipt.
      const newer = completedResult && coordinator.phase === "terminal_failure" && run.runnerProfileJson?.remoteWorkspace != null &&
        ["native_workspace_sync_out_unrecoverable", "native_workspace_sync_out_retry_exhausted"].includes(action.cause)
        ? await newerResultAttempt(db, companyId, issueId, run) : null;
      if (newer && coordinator.failureCode === action.cause && run.runtimeMode === "native" && run.status === "failed") {
        const proof = await savedResultRetirementProof(db, issueId, run, action, newer, coordinator.resultId);
        if (proof) superseded.set(run.id, proof);
      }
      const snapshotSettled = completedResult && freshIntent && action.id && recovery?.state === "complete"
        && await verifiedWorkspaceSnapshotReceipt(db, { companyId, issueId, runId: run.id,
          actionId: action.id, operationIds: recovery.preservationOperationIds });
      const repairedTerminal = completedResult && coordinator.phase === "terminal_failure"
        && await hasVerifiedWorkspaceRepair(db, run);
      // A Retry of this run whose files are saved applies the accepted result
      // it already has, never a new agent turn. Saved files can be verified
      // before their recovery attempt settles, so wait for that attempt too.
      // The wait ends when preserved-result finalization coalesces this intent
      // (resumeTaskRetry or the recovery sweep). Records that do not prove an
      // applicable result (Stop, newer run, other owner) keep today's turn.
      if (completedResult && !newer && taskRetry?.sourceRunId === run.id && taskRetry.strategy === "evaluate"
        && await canResumePreservedResultFinalization(db, companyId, run.id,
          ["scheduled", "running", "awaiting_evidence"].includes(recovery?.state ?? "") ? "pending" : "ready"))
        return blocked("finalizing_saved_result", "Paperclip is finishing the saved result.");
      if (completedResult && !superseded.has(run.id) && !repairedTerminal && !(freshIntent && snapshotSettled)) {
        // Nothing finishes the saved result while a stopped copyback owner is
        // unverified. The run's live retained recovery records that hold; name
        // its board action instead of an endless finalizing wait (RC-50).
        const live = await db.select({
          ownerHold: sql<boolean>`${issueRecoveryActions.evidence}#>>'{workspaceOwnerRecovery,state}' = 'operator_required'
            and ${issueRecoveryActions.evidence}->'workspaceOwnerStop' is null`,
          recoveryState: sql<string | null>`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}'`,
          retryClass: sql<string | null>`${issueRecoveryActions.evidence}#>>'{systemRecovery,failure,retryClass}'`,
          evidence: issueRecoveryActions.evidence,
        }).from(issueRecoveryActions).where(and(
          eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
          inArray(issueRecoveryActions.status, ["active", "escalated"]),
          sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
          sql`${issueRecoveryActions.evidence} ? 'systemRecovery'`));
        if (live.some(row => row.ownerHold))
          return blocked("workspace_owner_stop_required", "Paperclip is waiting to confirm that the previous server stopped saving files. Your Retry is saved.");
        // A spent recovery budget finishes nothing by itself. Another Retry
        // starts one new recovery generation (task-retry), so name that action
        // instead of an endless finalizing wait (RC-50b, s14).
        if (!live.length || !live.every(row => row.recoveryState === "exhausted"))
          return newer ? blocked("workspace_repair_required",
            "Your last run's files are not saved yet. Your request is saved and will continue when file recovery is verified.")
            : blocked("finalizing_saved_result", "Paperclip is finishing the saved result.");
        // A save the workspace's Git state refuses cannot succeed again, and a
        // person cannot repair that state inside the sandbox (R53). Only a
        // person's authorized Retry clears it: its own recovery generation saves
        // once more, and when that save is refused the same way, the
        // fresh-continuation fallback continues the task from its last committed
        // snapshot in the same workspace at a new epoch (the unsaved root is kept
        // aside), and this saved input is delivered there. A message asks for that
        // Retry for its author (queue); it never admits a turn by itself.
        const gitRests = live.map(row => readSystemRecovery(row.evidence)).filter(state => gitStateSaveRest(state));
        if (gitRests.length === live.length)
          return blocked("saved_work_user_action_required",
            `${gitStateSaveRestCauseText(gitRests[0]!)} ${CONTINUE_FROM_SAVED_STATE_TEXT} Your message is saved.`);
        if (!freshIntent || !live.every(row => savedFilesUnrecoverable(readSystemRecovery(row.evidence))))
          return live.some(row => row.retryClass === "service_required")
            ? blocked("saved_work_recovery_refused", "Paperclip refused to recover the saved files because a safety check on them cannot pass. Your Retry is saved.")
            : blocked("saved_work_recovery_failed", "Saving the agent's files failed. Retry to try again.");
      }
    }
    // A repaired export no longer blocks execution. Its machine receipt still
    // binds the saved user turn; finalized file state alone is insufficient.
    if (["native_workspace_sync_out_unrecoverable", "native_workspace_sync_out_retry_exhausted"].includes(action.cause)
      && !superseded.has(run.id) && !freshIntent && !await hasVerifiedWorkspaceRepair(db, run)) return blocked("workspace_repair_required",
      "Paperclip is recovering saved work before continuing. Your message is saved.");
    if ((run.resultJson?.workspaceRestoreFailure === "restore_unsafe_archive" || hasRequiredWorkspaceRecovery(run.resultJson))
      && !freshIntent && !await hasVerifiedWorkspaceRepair(db, run)) {
      return blocked("workspace_repair_required", "Paperclip is recovering saved work before continuing. Your message is saved.");
    }
    const cancelledStartup = await isCancelledNativeStartup(db, run, coordinator);
    if (partiallyDeliveredQueue && run.runtimeMode !== "native" && !unusedAdmission && !cancelledStartup && !failedPreparation) return null;
    // Fork: somebody else stopped this start before it gave the message to anybody, and the message came back. That Stop is not its author's.
    // So it is for what somebody else wrote behind a stopped turn that never ended (native-runtime/native-session-executor.ts, confirmedStop),
    // and for a message that this run's end had let start behind somebody else's Stop, before a hold for the run's files refused it.
    const cameBack = queuedRequest && (savedQueue!.payload?.crashStartReturned === run.id
      ? await (await import("./native-runtime/crash-start-returned.fork.js")).returnedMessageMayStart(db, run, issueId, savedQueue!)
      : (typeof run.resultJson?.turnStoppedAt === "string" || savedQueue!.payload?.promotedAfterPersonStopRunId === run.id) && commentId !== null
        && await ownStopOnMessage(db, run, issueId, actorId, commentId, queuedCommentIdsFromWakePayload(savedQueue!.payload)) === "free");
    if ((queuedInterrupt || queuedRequest) && !legacyUserTurn && !unusedAdmission &&
        !(queuedRequest && run.runtimeMode === "native" &&
          (run.status !== "cancelled" || afterBoundary || cameBack)) &&
        !(queuedRequest && cancelledStartup && authorizedAt > run.finishedAt!) &&
        !(nativeQueuedSend && (run.runtimeMode === "native" || cancelledStartup) &&
          (authorizedAt > run.finishedAt! || interruptedByThisClick)) &&
        !(queuedInterrupt && response?.source.requiresFreshSession && run.runtimeMode === "native")) return null;
    // A saved native message sent after Stop is a new user direction. Older
    // input cannot restart a cancelled run merely because it is still queued.
    if (queuedRequest && !queuedInterrupt && run.status === "cancelled" && !unusedAdmission &&
        !canContinueCancelledRun(run) && !(run.runtimeMode === "native" && (afterBoundary || cameBack)) &&
        !(cancelledStartup && authorizedAt > run.finishedAt!)) return null;
    const committedCancelledNativeRun = run.runtimeMode === "native" && run.status === "cancelled"
      && coordinator?.phase === "committed" && Boolean(coordinator.resultId)
      && !coordinator.leaseOwner && !coordinator.failureDetail?.successorRunId
      && (!coordinator.leaseExpiresAt || coordinator.leaseExpiresAt <= new Date())
      && (!run.controllerLeaseExpiresAt || run.controllerLeaseExpiresAt <= new Date());
    const saidAfterStop = !queuedInterrupt && authorizedAt > stoppedAt && (comment ? comment.authorUserId === actorId : Boolean(decided));
    const cancelledConversationTurn = committedCancelledNativeRun
      && task.conversationAgentId === agentId && task.conversationUserId === actorId
      && (retry && input.failedRunId === run.id || taskRetry?.sourceRunId === run.id || saidAfterStop);
    // A run cut without anyone's Stop (the runner lost its provider session) can still commit the accepted result
    // that records the cancellation. Its board hold never settles by itself, so a person's Retry of this run, or their
    // own message written after it ended, starts a new turn under the stop proofs below, as after a failed run.
    // A Stop someone asked for keeps its own rules above, and a chat task continues only for its own person.
    const unrequestedCancelledTurn = committedCancelledNativeRun && isUnrequestedNativeCancellation(run, coordinator)
      && canActorRetryConversation(task, actorId)
      && (taskRetry?.sourceRunId === run.id || saidAfterStop);
    // Fork: the system stopped this review for the newer version that this saved request asks for. Its committed
    // cancellation is history too; no later step would ever change it, so waiting for one would park the request for good.
    const supersededReviewTurn = committedCancelledNativeRun
      && await isSavedGitHubReviewReplacement(db, run, issueId, commentId, savedGitHubConversationId);
    const boundAcceptedInteractionId = readBoundAcceptedInteractionId(run.contextSnapshot);
    const cancelledAcceptedConfirmationRetry = Boolean(
      committedCancelledNativeRun
      && taskRetry?.sourceRunId === run.id
      && boundAcceptedInteractionId
      && taskRetry.acceptedConfirmationOrigin?.interactionId === boundAcceptedInteractionId
      && (await taskRetryMutationAllowed(db, {
        companyId,
        issueId,
        actorId,
        actorSource: taskRetry.actorSource,
      }))
      && (await readStrandedAcceptedConfirmation(db, {
        companyId,
        issueId,
        interactionId: boundAcceptedInteractionId,
        requiredResolvedByUserId: taskRetry.acceptedConfirmationOrigin.resolvedByUserId,
      })),
    );
    if (retry && run.status === "cancelled" && !canContinueCancelledRun(run) && !cancelledStartup && !cancelledConversationTurn)
      return blocked("cancelled_by_operator", "Inspect the stopped run and send a new message to continue.");
    if (cancelledStartup) cancelledStartupIds.add(run.id);
    // Fork: a run that only waited for the turn before it, in whatever mode it was then, started nothing that could still run.
    const onlyWaited = await nativeRunOnlyWaitedForPredecessor(db, { companyId, runId: run.id });
    if (run.runtimeMode !== "native" && !unusedAdmission && !legacyUserTurn && !cancelledStartup && !onlyWaited) return refused("previous_execution_unverified", PREVIOUS_EXECUTION_UNVERIFIED);
    // A provider failure can finish the normal result/assessment commit path.
    // Its accepted failed, owner-continued or unrequested cancelled result is immutable history, not a live controller.
    // Only a new user turn may pass this gate; the process/lease stop proofs
    // below remain mandatory and no previous action is automatically replayed.
    const [committedTerminal] = coordinator?.phase === "committed" && coordinator.resultId
      && (run.status === "failed" || cancelledConversationTurn || cancelledAcceptedConfirmationRetry || unrequestedCancelledTurn
        || supersededReviewTurn)
      ? await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
          eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId),
          eq(nativeRunResults.runId, run.id), eq(nativeRunResults.id, coordinator.resultId),
          eq(nativeRunResults.schemaStatus, "accepted"),
          sql`${nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson)} = ${run.status}`,
        )).limit(1)
      : [];
    // A terminal failure may retain a result accepted before checkpoint or
    // cleanup failed. That immutable result is history, not an active commit.
    // Keep it intact and require the same controller/process/lease stop proofs
    // before admitting new user input; never apply or replay the old result.
    const legacyReference = readNativeWorkspaceSyncReference(run.runnerProfileJson?.nativeWorkspaceSync);
    const migratedSource = coordinator && !coordinator.resultId && !coordinator.leaseOwner
      && ["observed", "retryable_failure"].includes(coordinator.phase)
      && await hasVerifiedWorkspaceRepair(db, run)
      ? await readMigratedLegacyWorkspaceSource(db, { companyId, runId: run.id, reference: legacyReference }) : null;
    // Offline migration fenced this exact unfinished turn and preserved its
    // coordinator. A verified attachment permits new user input without
    // inventing a terminal result or replaying the old session. All stop and
    // ownership checks below still apply.
    const preservedFailure = migratedSource?.issueId === issueId
      && migratedSource.unresolvedFinalization?.phase === coordinator?.phase;
    const previewClose = stalled && input.dryRun && coordinator && !coordinator.resultId
      && !coordinator.failureDetail?.successorRunId && !["committed", "terminal_failure"].includes(coordinator.phase);
    if (!cancelledStartup && coordinator && !previewClose && (
        (coordinator.phase !== "terminal_failure" && !committedTerminal && !preservedFailure) || coordinator.leaseOwner ||
        coordinator.failureDetail?.successorRunId)) return blocked("controller_settling",
          run.status === "cancelled" && !coordinator.leaseOwner
            ? "The cancelled run still needs verified cleanup. Your message is saved. Inspect the run and its environment for details."
            : "Waiting for the previous run to finish recovery. Your message will start automatically.");
    const preserved = hasRequiredWorkspaceRecovery(run.resultJson) ? null
      : await preserveNativeFailedWorkspace(db, run);
    if (preserved && hasRequiredWorkspaceRecovery(preserved.resultJson)) return blocked("workspace_repair_required",
      "Paperclip is recovering saved work before continuing. Your message is saved.");
    const leases = await db.select()
      .from(environmentLeases).where(and(
        eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, run.id),
      ));
    const remote = leases.some(lease => lease.provider !== "local");
    if (remote) {
      // Never interpret remote PIDs using the control-plane host's process table.
      const stopped = (lease: (typeof leases)[number]) => hasRemoteTerminationReceipt(lease) || hasRecoveredCleanupStopReceipt(lease);
      // Fork: a run that only waited for the turn before it, and gave its box back, never ran anything there. The next run
      // meets that turn's own Runner itself, and closes it before it starts one.
      const gaveBoxBack = !leases.every(stopped) && leases.every(lease => stopped(lease) || lease.releasedAt
        && ["released", "expired", "failed"].includes(lease.status) && lease.cleanupStatus !== "failed" && lease.metadata?.pendingCleanupInFlight !== true)
        && await nativeRunNeverLaunched(db, run);
      if (!gaveBoxBack && !leases.every(stopped)) return blocked("remote_cleanup", "Waiting for the previous environment to stop. Your message will start automatically.");
      if (run.runtimeMode === "native" && !input.dryRun && !leases.filter(stopped).every(lease => completeTerminatedRemoteNativeSessionCleanup({
        companyId, runId: run.id, remoteCleanupScope: remoteLeaseCleanupScope(lease)!,
      }))) return refused("remote_cleanup", "Waiting for the previous environment to stop. Your message will start automatically.");
    } else {
      if (leases.some(lease => !lease.releasedAt || lease.cleanupStatus === "failed")) return blocked("local_cleanup", "Waiting for the previous environment to finish cleanup. Your message will start automatically.");
      // Fork: a run that only waited for the turn before it has no process of its own to ask for: a recorded one is that turn's,
      // which can still live, and which the next run closes itself.
      if (!unusedAdmission && !cancelledStartup && !failedPreparation && !onlyWaited) {
        if (freshIntent && (run.processPid || run.processGroupId) && !await recordedLocalExecutionStopped(db, run))
          return blocked("process_identity_missing", "Paperclip is verifying that the previous session stopped.");
        // A missing process identity is not evidence that a provider exited.
        // Remote HTTP gateway adapters (hermes_gateway) never spawn a local OS child process;
        // require a saved terminal response from the gateway before clearing the hold so an
        // unconfirmed timeout cannot overlap with a still-running remote run.
        const remoteGatewayStopped = legacyUserTurn
          && historicalAdapter === "hermes_gateway"
          && hasHermesGatewayTerminalStopProof(run.resultJson);
        if (!run.processPid && !run.processGroupId &&
            !remoteGatewayStopped &&
            !await hasNativeLocalProcessStop(db, companyId, run.id) &&
            !await hasHistoricalSuspendedNativeSession(db, run) &&
            !await nativeRunNeverLaunched(db, run) &&
            !(run.runtimeMode === "native" &&
              await recordUnidentifiedLocalRunnerStop(db, run, { record: !input.dryRun }))) return blocked("process_identity_missing", "The previous run has no verified stop record. Paperclip cannot start this message yet.");
        if (run.processPid && !processStopped(run.processPid)) return blocked("process_running", "Waiting for the previous process to stop. Your message will start automatically.");
        if (run.processGroupId && !processStopped(-run.processGroupId)) return blocked("process_running", "Waiting for the previous process to stop. Your message will start automatically.");
      }
    }
    // The runner keeps a closing or quarantined provider session in process
    // memory, keyed by this task. Its admission gate would refuse a successor
    // at once, so hold the input here with the matching reason instead of
    // dispatching a run that can only fail. A pending close settles by itself
    // and its release wakes deferred execution; the held input then starts.
    const retainedCleanup = !remote && run.runtimeMode === "native"
      ? nativeSessionCleanupBlock({ companyId, issueId }) : null;
    if (retainedCleanup === "pending" && run.errorCode !== "native_session_cleanup_quarantined")
      return blocked("local_cleanup", "Waiting for the previous provider session to finish cleanup. Your message will start automatically.");
    if (!remote && run.runtimeMode === "native" &&
        (run.errorCode === "native_session_cleanup_quarantined" || retainedCleanup === "operator_required")) {
      // Never permission to resume the interrupted turn: new input and a
      // native Retry both start a fresh provider conversation, and only after
      // the old runner, provider and tools are proven stopped.
      const { verifyStoppedNativeSessionForContinuation, provenStoppedOwnNativeSession, retireStoppedSessionCleanupGates } =
        await import("./native-runtime/native-session-executor.js");
      let stopped = await verifyStoppedNativeSessionForContinuation(db, run);
      // The run's own session (s9107 t04): its saved state may be past the
      // states the inventory proof reads, but its exact runner and every
      // provider process it recorded are durably proven stopped.
      const ownStop = stopped || retainedCleanup === "pending" ? null : await provenStoppedOwnNativeSession(db, run);
      if (ownStop && run.runnerInstanceId) {
        const runnerInstanceId = run.runnerInstanceId;
        stopped = { evidence: { schema: "paperclip.stopped_own_native_session.v1", runId: run.id,
          runnerInstanceId, ...ownStop },
          retire: () => { try { return completeTerminatedLocalNativeSessionCleanup({ companyId, runId: run.id, runnerInstanceId }); }
            catch { return false; } } };
      }
      // A source the gate refused before it launched (s9107 rerun t05: a
      // follow-up run after its predecessor's failed close) owns no process.
      // Once the task's gate is retired from its stopped owner, nothing holds
      // the old session any more.
      if (!stopped && retainedCleanup === "operator_required" && await nativeGatedRunNeverLaunched(db, run)
          // A preview stays read-only; the committing call retires the gate.
          && await retireStoppedSessionCleanupGates(db, { companyId, issueId, preview: input.dryRun === true })) {
        stopped = { evidence: { schema: "paperclip.unlaunched_gated_source.v1", runId: run.id },
          retire: () => nativeSessionCleanupBlock({ companyId, issueId }) !== "operator_required" };
      }
      if (!stopped) return retry
        ? blocked("cleanup_quarantined", "Send a new message after the previous provider has stopped.")
        : blocked("local_cleanup", "Waiting for the previous provider and its tools to stop. Your message is saved.");
      stoppedSessions.push(stopped);
    }
    if (nativeQueuedSend && await hasPendingRunCleanup(db, companyId, run.id))
      return blocked("cleanup_pending", "Waiting for the previous run to finish cleanup. Your message is saved.");
    // Ours (fork): a failed native writer still holds the task's dirty epoch, and the save recorded for its files
    // (often by this Retry) is still being captured. A fresh workspace now would leave those files behind, never
    // captured: the Retry waits for the capture and continues from it, or starts fresh once the capture is exhausted.
    if (freshIntent && await pendingFailedWriterCapture(db, run)) return blocked("workspace_repair_required",
      "Paperclip is recovering saved work before continuing. Your message is saved.");
    if (freshIntent && !superseded.has(run.id) && !await hasVerifiedWorkspaceRepair(db, run)) {
      freshSources.set(run.id, freshIntent);
      freshCandidates.push({ run, intent: freshIntent, cause: action.cause, evidence: strategyEvidence, remote,
        leaseIds: leases.map(lease => lease.id) });
    }
    sources.push(run);
  }
  if (input.resumingSavedResultAnswer && (!response || !superseded.size)) return null;
  if (superseded.size && !await savedInputFollowsStops(db, task, agentId, requestedAt, null, input.actorId, queuedCommentIdsFromWakePayload(savedQueue?.payload)))
    return blocked("message_predates_stop", "This message arrived before the previous run stopped. Send a new message to continue.");
  if (freshCandidates.length) {
    // R2: keep the task's own workspace when its single prior writer is
    // contained and the directory is safe to reuse. Otherwise start the fresh
    // isolated attempt and leave every source directory untouched. Several
    // holds can describe the same failed run; each hold must permit the reuse.
    const sourceRunIds = new Set(freshCandidates.map(candidate => candidate.run.id));
    const only = sourceRunIds.size === 1 && freshCandidates.every(candidate => !candidate.remote) ? freshCandidates[0]! : null;
    let retained: { id: string; cwd: string | null } | null = null;
    const gitProbes = new Map<string, Promise<boolean>>();
    for (const candidate of only ? freshCandidates : []) {
      const checked = await retainedIssueWorkspaceForRetry(db, { companyId, issueId, agentId,
        successorRunId: input.successorRunId, cause: candidate.cause, source: candidate.run, evidence: candidate.evidence, gitProbes });
      if (!checked || (retained && (retained.id !== checked.id || retained.cwd !== checked.cwd))) { retained = null; break; }
      retained = checked;
    }
    const last = freshCandidates.at(-1)!;
    readiness = retained && only ? { mode: "reuse_issue_workspace", retryIntentId: only.intent, sourceRunId: only.run.id,
      workspaceId: retained.id, cwd: retained.cwd }
      : { mode: "fresh_isolated_workspace", retryIntentId: last.intent, sourceRunId: last.run.id,
        retainedSourceIds: [...new Set(freshCandidates.flatMap(candidate => candidate.leaseIds))] };
  }
  for (const { isolatedWriterId } of superseded.values()) {
    if (isolatedWriterId && !(taskRetry?.sourceRunId === isolatedWriterId && readiness?.mode === "fresh_isolated_workspace"
      && readiness.sourceRunId === isolatedWriterId && actions.some(action => {
        const recovery = readSystemRecovery(action.evidence);
        return recovery?.sourceRunId === isolatedWriterId && recovery.state === "exhausted";
      }))) return blocked("workspace_repair_required", "The later run's files are not saved yet. Your request is saved.");
  }
  const nativeSources = sources.filter(run => run.runtimeMode === "native");
  const executedSources = sources.filter(run => run.runtimeMode === "native" || run.errorCode !== "execution_reconciliation_required" || run.startedAt);
  if (!executedSources.length || (retry && !sources.some(run => run.id === input.failedRunId)) ||
      (taskRetry && !sources.some(run => run.id === taskRetry.sourceRunId))) return refused("previous_execution_unverified", PREVIOUS_EXECUTION_UNVERIFIED);
  const [active] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    or(eq(heartbeatRuns.nativeIssueId, issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`),
    inArray(heartbeatRuns.status, ["running", "queued", "scheduled_retry"]),
    ne(heartbeatRuns.id, input.successorRunId),
  )).limit(1);
  if (active) return blocked("execution_active", "Waiting for the current run. Your message is saved.");
  const previous = taskRetry ? sources.find(run => run.id === taskRetry.sourceRunId)!
    : executedSources.sort((a, b) => b.createdAt.getTime() - a.createdAt.getTime())[0]!;
  // Prove required task history is available before retiring any hold.
  await buildExecutionContinuation({ db, companyId, issueId, agentId,
    context: { previousRunId: previous.id, wakeCommentId: commentId },
    ...(nativeQueuedSend && task.status === "done" ? { prospectiveTaskStatus: "todo" as const } : {}),
    summary: null, exposeLowTrustRaw: false });
  const continuation = { previousRunId: previous.id, commentId, ...(retry ? { failedRunId: input.failedRunId! } : {}),
    ...(queuedInterrupt ? { queuedCommentInterruptId: input.queuedCommentInterruptId! } : {}),
    ...(taskRetry ? { taskRetryRequestId: input.taskRetryRequestId! } : {}), ...(readiness ? { readiness } : {}) };
  if (input.dryRun) return continuation;
  for (const stopped of stoppedSessions) {
    if (!stopped.retire()) return blocked("local_cleanup", "The previous provider cleanup changed. Your message is saved.");
    await appendHeartbeatRunEvent(db, {
      companyId, runId: String(stopped.evidence.runId), agentId,
      eventType: "native.stopped_conversation_verified", stream: "system", level: "info",
      message: "The old runner and provider stopped. New user input will use a fresh session; prior action outcomes remain recorded.",
      payload: { ...stopped.evidence, successorRunId: input.successorRunId,
        ...(input.taskRetryRequestId ? { taskRetryRequestId: input.taskRetryRequestId } : {}) },
    });
  }
  const authorization = { ...continuation, actorId, commentId, ...(direction ? { actorType: "agent" } : {}), ...(response ? { interactionId: response.source.interactionId } : {}), ...(retry ? { failedRunId: input.failedRunId } : {}),
    ...(comment ? { commentUpdatedAt: comment.updatedAt.toISOString(),
      commentBodyHash: createHash("sha256").update(comment.body).digest("hex") } : {}),
    ...(queuedInterrupt ? { queuedCommentInterruptId: input.queuedCommentInterruptId } : {}),
    ...(queuedRequest ? { queuedCommentRequestId: input.queuedCommentRequestId } : {}), runId: input.successorRunId,
    previousRunId: previous.id, recordedAt: new Date().toISOString() };
  if (input.queuedCommentInterruptId) await db.update(agentWakeupRequests).set({
    payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{queuedCommentInterrupt,continuation}', ${JSON.stringify(authorization)}::jsonb)`,
  }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, input.queuedCommentInterruptId),
    eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
  if (cancelledStartupIds.size) await db.transaction(async tx => {
    await notifyExecutionRunWork(tx, { companyId, agentId });
    for (const runId of cancelledStartupIds) {
      await tx.update(nativeRunFinalizations).set({
        phase: "terminal_failure", failureCode: "native_startup_cancelled", nextAttemptAt: null,
        controlDeadlineAt: null, updatedAt: new Date(),
      }).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
      await tx.update(heartbeatRuns).set({
        ...(nativeSources.some(run => run.id === runId) ? { nativePhase: "terminal_failure", nativePhaseUpdatedAt: new Date() } : {}),
        executionControlDeadlineAt: null,
      }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    }
  });
  for (const proof of superseded.values()) await retireSavedResult(db, task, proof);
  if (nativeSources.length) await db.update(nativeRunFinalizations).set({
    failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify({ replacementDenied: "explicit_user_continuation" })}::jsonb`,
    updatedAt: new Date(),
  }).where(and(eq(nativeRunFinalizations.companyId, companyId), inArray(nativeRunFinalizations.runId, nativeSources.map(run => run.id))));
  // Fork: a spent save of an answered turn leaves its files behind too, and the person reads that.
  const filesLeftBehind = (action: (typeof actions)[number]) => {
    const state = readSystemRecovery(action.evidence);
    return unrecoverableSavedFilesFailure(state) ?? (action.cause === "native_workspace_sync_out_retry_exhausted"
      && spentProviderSave(state) ? state?.failure ?? null : null);
  };
  const unrecoverableSource = actions.find(action => freshSources.has(String(action.evidence.runId)) && filesLeftBehind(action) !== null);
  const unrecoverable = unrecoverableSource ? filesLeftBehind(unrecoverableSource) : null;
  // Every hold that this message settles, for the task's history.
  const settledHolds = new Set(actions.map(action => action.id));
  if (actions.length) await db.transaction(async tx => {
    await notifyUnsafeWorkspaceExportRecovery(tx, { companyId, issueId });
  // Fork: the stall's own hold can have ended before this message, when a person set the task going. What it promised still holds.
  const stalledSource = nativeSources.find(run => run.id === previous.id && stoppedAsStalled(run));
  const endedHold = stalledSource && !actions.some(action => action.cause.startsWith("stalled_"))
    ? await stallHoldEndedBefore(tx as unknown as Db, { companyId, issueId, agentId, runId: stalledSource.id }) : undefined;
  for (const action of endedHold ? [...actions, endedHold] : actions) {
    // Fork: the message goes on in a stalled run's own conversation, from the point that its hold pinned.
    const stalled = comment?.authorUserId === actorId && action.cause.startsWith("stalled_") && typeof action.evidence.runId === "string"
      ? await keepStalledConversation(tx as unknown as Db, { companyId, issueId, agentId, runId: action.evidence.runId, hold: action.evidence,
        author: actorId, commentId: comment.id }) : null;
    if (stalled) {
      await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", ownerType: "system", ownerAgentId: null, ownerUserId: null,
        resolvedAt: new Date(), updatedAt: new Date(), wakePolicy: null, monitorPolicy: null,
        nextAction: "The conversation goes on from its saved point.", resolutionNote: "person_message_continues_stalled_conversation",
        evidence: { ...action.evidence, explicitUserContinuation: authorization, ...stalled } })
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, action.id)));
      settledHolds.add(action.id);
      continue;
    }
    if (action === endedHold) continue;
    await tx.update(issueRecoveryActions).set({
      status: "resolved", outcome: "cancelled", resolvedAt: new Date(), updatedAt: new Date(),
      nextAction: unrecoverable ? unrecoverableSavedFilesNotice(unrecoverable)
        : "The user started a fresh conversation turn. Prior action outcomes remain recorded.",
      resolutionNote: "The user continued after the prior execution stopped. No action outcomes were inferred.",
      wakePolicy: null, monitorPolicy: null,
      evidence: { ...action.evidence, explicitUserContinuation: authorization,
        ...(freshSources.has(String(action.evidence.runId)) && readSystemRecovery(action.evidence) ? {
          systemRecovery: { ...readSystemRecovery(action.evidence)!,
            revision: readSystemRecovery(action.evidence)!.revision + 1, freshAttemptRunId: input.successorRunId },
        } : {}),
        ...(action.evidence.automaticRecovery ? { automaticRecovery: {
          ...(action.evidence.automaticRecovery as Record<string, unknown>), replay: "explicit_user_continuation",
        } } : {}),
      },
    }).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, action.id)));
  }
  // Fork: another person's start can still prove the task's folder and keep it. It says at its start what it had to leave.
  const saidAtTheStart = !input.taskRetryRequestId && !retry && readiness?.mode === "fresh_isolated_workspace"
    && sources.some(run => run.id === readiness.sourceRunId && run.responsibleUserId !== actorId);
  if (unrecoverable && !saidAtTheStart) {
    const { issueService } = await import("./issues.js");
    await issueService(db).addComment(issueId, unrecoverableSavedFilesNotice(unrecoverable), {}, {
      authorType: "system",
      presentation: { ...systemNoticePresentation({ tone: "warning", title: "Some files were not recovered" }),
        detailsDefaultOpen: true },
      metadata: { version: 1, kind: UNRECOVERED_FILES_NOTICE_KIND,
        sourceRunId: String(unrecoverableSource!.evidence.runId), successorRunId: input.successorRunId,
        sections: [{ title: "Recovery", rows: [
          { type: "run_link", label: "Stopped run", runId: String(unrecoverableSource!.evidence.runId), title: "Earlier work" },
          { type: "run_link", label: "Continuing run", runId: input.successorRunId, title: "New workspace" },
          { type: "key_value", label: "Recovery reason", value: unrecoverable.code },
        ] }] },
    }, tx);
  }
  });
  await persistActivity(db, { companyId, actorType: direction ? "agent" : "user", actorId,
    action: "issue.execution_recovery_settled", entityType: "issue", entityId: issueId,
    details: { continuation: retry ? "explicit_user_retry" : "explicit_user_message", ...authorization,
      recoveryActionIds: [...settledHolds], previousRunIds: sources.map(run => run.id) },
  });
  if (!input.taskRetryRequestId) await retireTaskRetriesContinuedBy(db, { companyId, issueId, agentId,
    sourceRunIds: sources.map(run => run.id) });
  if (readiness) await persistActivity(db, { companyId, actorType: "system", actorId: "task-recovery",
    action: readiness.mode === "reuse_issue_workspace" ? "issue.retry_workspace_reused" : "issue.fresh_workspace_selected",
    entityType: "issue", entityId: issueId, details: { ...readiness, runId: input.successorRunId } });
  if (input.taskRetryRequestId) {
    const payload = sql`jsonb_set(${agentWakeupRequests.payload} #- '{taskRetry,continuation}', '{taskRetry,strategy}',
      ${JSON.stringify(readiness?.mode === "fresh_isolated_workspace" ? "fresh_isolated_workspace" : "continue")}::jsonb)`;
    // Preserve the action ledger as the authority when it exists. Preparation
    // can fail before that ledger exists, so only that path needs a fallback.
    const hasActionAuthorization = actions.some(action => (action.evidence.runId ?? action.evidence.sourceRunId) === previous.id);
    await db.update(agentWakeupRequests).set({ payload: hasActionAuthorization ? payload
      : sql`jsonb_set(${payload}, '{taskRetry,continuation}', ${JSON.stringify(authorization)}::jsonb)`,
    }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, input.taskRetryRequestId)));
  }
  await liftInterruptionBlock(db, task, actions, sources, input.successorRunId);
  // Fork: a saved answer needs the hold we actually settled, not an id
  // supplied by a wake. The worker uses it to return an unstarted receipt.
  if (decided?.source.interactionKind === "ask_user_questions" && superseded.size && (input.resumingSavedResultAnswer || task.status === "blocked"))
    return { ...continuation, savedAnswerActionId: superseded.values().next().value?.actionId };
  return continuation;
}

type ContinuationRetryAuthority = {
  continuation: { commentId: string } | { commentId: null; taskRetryRequestId: string } | { commentId: string | null; failedRunId?: string };
  actorId: string; sourceAuthorizationId: string; evidence: Record<string, unknown>;
  /** The workspace a fresh-workspace Retry selected, carried to the successor. */
  readiness?: CarriedRetryReadiness;
  /** Fork: taken over from a start that could not read the saved conversation. */
  unreadStart?: true;
};

type CarriedRetryReadiness = z.infer<typeof freshReadinessSchema>;

async function readCommentRetryAuthority(db: Db, input: {
  companyId: string; issueId: string; parentRunId: string; explicit: Record<string, unknown>;
}): Promise<ContinuationRetryAuthority | null> {
  const { companyId, issueId, explicit } = input;
  if (!z.string().guid().safeParse(explicit.commentId).success) return null;
  const commentId = explicit.commentId as string;
  const [comment] = await db.select().from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    eq(issueComments.id, commentId), eq(issueComments.authorType, "user"),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt),
  ));
  if (!comment?.authorUserId || !comment.body.trim()) return null;
  const commentBodyHash = createHash("sha256").update(comment.body).digest("hex");
  const receipts = await db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.status, "resolved"),
    sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'runId' = ${input.parentRunId}`,
  ));
  const receipt = receipts.find(row => {
    const auth = row.evidence.explicitUserContinuation as Record<string, unknown> | undefined;
    return auth && auth.previousRunId === explicit.previousRunId && auth.commentId === commentId &&
      auth.actorId === comment.authorUserId && !auth.failedRunId && !auth.queuedCommentInterruptId &&
      auth.commentUpdatedAt === comment.updatedAt.toISOString() && auth.commentBodyHash === commentBodyHash;
  });
  return receipt ? { continuation: { commentId }, actorId: comment.authorUserId, sourceAuthorizationId: receipt.id,
    evidence: { commentUpdatedAt: comment.updatedAt.toISOString(), commentBodyHash } } : null;
}

/** Fork: every other request of a person, for the next try of a start that could not read the saved conversation (admitExplicitContinuationRetry): the
 * Retry of a run, a message sent into a running turn, the answer to a card. That start did nothing with it. The request is the one that dispatch proves
 * for that start; the next try takes its record over, and dispatch holds it to the same message (execution-continuation.ts). */
async function readUnreadStartAuthority(db: Db, input: {
  companyId: string; issueId: string; agentId: string; parentRunId: string; explicit: Record<string, unknown>;
}): Promise<ContinuationRetryAuthority | null> {
  const { companyId, issueId, explicit, parentRunId } = input;
  const receipts = await db.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "resolved"),
    sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'runId' = ${parentRunId}`));
  // A message sent into a running turn has its record in its own request.
  const queued = await db.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.runId, parentRunId),
    eq(agentWakeupRequests.status, "coalesced"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}#>>'{queuedCommentInterrupt,continuation,runId}' = ${parentRunId}`));
  const found = [...receipts.map(({ id, evidence }) => ({ id, auth: readObject(evidence.explicitUserContinuation) ?? {} })),
    ...queued.map(({ id, payload }) => ({ id, auth: readObject(readObject(payload?.queuedCommentInterrupt)?.continuation) ?? {} }))]
    .find(({ auth }) => typeof auth.actorId === "string" && ["previousRunId", "commentId", "failedRunId", "queuedCommentInterruptId", "taskRetryRequestId"]
      .every(key => (auth[key] ?? null) === (explicit[key] ?? null)));
  if (!found || found.auth.taskRetryRequestId) return null;
  const { actorId, actorType, commentId, commentUpdatedAt, commentBodyHash, failedRunId, interactionId } = found.auth;
  return { continuation: { commentId: typeof commentId === "string" ? commentId : null, ...(typeof failedRunId === "string" ? { failedRunId } : {}) },
    actorId: actorId as string, sourceAuthorizationId: found.id, unreadStart: true, evidence: { actorType, interactionId, commentUpdatedAt, commentBodyHash } };
}

async function readCoalescedTaskRetryWake(db: Db, input: {
  companyId: string; issueId: string; agentId: string; requestId: string;
}) {
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.id, input.requestId),
    eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.reason, "task_retry"),
    eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
  ));
  return wake;
}

function readOriginalContinueIntent(wake: Awaited<ReturnType<typeof readCoalescedTaskRetryWake>> | undefined,
  parentRunId: string, predecessorRunId: unknown) {
  const intent = readTaskRetryIntent(wake?.payload);
  return wake?.requestedByActorId && wake.runId === parentRunId && wake.source === "on_demand" &&
    wake.triggerDetail === "manual" && wake.idempotencyKey?.startsWith("task-retry:") &&
    intent?.strategy === "continue" && intent.sourceRunId === predecessorRunId &&
    intent.generationId === wake.id && intent.actorId === wake.requestedByActorId && !intent.initiatedBy &&
    !intent.boardMessageOrigin && !intent.chatActionId && !intent.queuedChatRequestId && !intent.canonicalIntentId
    ? intent : null;
}

/** Select the exact failure path to defer. Admission rereads this wake, and
 * proves its full authority, after the executor has settled. */
export async function isNativeRetirementRetryCandidate(db: Db, run: typeof heartbeatRuns.$inferSelect,
  fallback: PredecessorRetirementFallback | null | undefined): Promise<boolean> {
  if (run.status !== "failed" || run.runtimeMode !== "native" || run.scopeKind !== "issue" || !run.issueId ||
      run.nativeIssueId !== run.issueId || run.contextSnapshot?.issueId !== run.issueId ||
      fallback?.cause !== NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE) return false;
  const explicit = run.contextSnapshot.explicitUserContinuation as Record<string, unknown> | undefined;
  const requestId = z.string().guid().safeParse(explicit?.taskRetryRequestId);
  if (!requestId.success || explicit?.commentId !== null || explicit.failedRunId || explicit.queuedCommentInterruptId ||
      explicit.queuedCommentRequestId || explicit.previousRunId !== fallback.predecessorRunId) return false;
  const wake = await readCoalescedTaskRetryWake(db, { companyId: run.companyId, issueId: run.issueId,
    agentId: run.agentId, requestId: requestId.data });
  return Boolean(readOriginalContinueIntent(wake, run.id, fallback.predecessorRunId));
}

/** A task Retry admits one plain continuation in the saved workspace. When that
 * run fails transiently, its bounded retry keeps the same actor and receipt;
 * chat and queued-message Retries keep their own contracts.
 *
 * A fresh-workspace Retry (selected at admission, or when its preparation found
 * the saved files unrestorable) is renewable only when admission has proven
 * that this attempt never reached provider work. The successor prepares the
 * same selection rather than the workspace the Retry left. */
async function readTaskRetryRetryAuthority(db: Db, input: {
  companyId: string; issueId: string; agentId: string; parentRunId: string; explicit: Record<string, unknown>;
  workspaceSelectionRenewable: boolean;
  nativeRetirementTask?: typeof issues.$inferSelect;
}): Promise<ContinuationRetryAuthority | null> {
  const { companyId, issueId, explicit } = input;
  const requestId = z.string().guid().safeParse(explicit.taskRetryRequestId);
  if (explicit.commentId !== null || !requestId.success || explicit.queuedCommentInterruptId) return null;
  const admittedReadiness = explicit.readiness === undefined ? null : freshReadinessSchema.safeParse(explicit.readiness);
  if (admittedReadiness && (!input.workspaceSelectionRenewable || !admittedReadiness.success
      || admittedReadiness.data.retryIntentId !== requestId.data
      || admittedReadiness.data.sourceRunId !== explicit.previousRunId)) return null;
  const wake = await readCoalescedTaskRetryWake(db, { companyId, issueId, agentId: input.agentId, requestId: requestId.data });
  // Use the locked issue's transition into its current Block, not the fallback's
  // unlocked status snapshot. Only a Block strictly older than the original Retry wake can pass.
  const task = input.nativeRetirementTask;
  if (task?.status === "blocked" && !(task.blockedTransitionAt && wake?.createdAt && task.blockedTransitionAt < wake.createdAt)) return null;
  const intent = input.nativeRetirementTask
    ? readOriginalContinueIntent(wake, input.parentRunId, explicit.previousRunId) : readTaskRetryIntent(wake?.payload);
  const freshAttempt = intent?.strategy === "fresh_isolated_workspace";
  if (!wake?.requestedByActorId || !wake.runId || !intent || intent.generationId !== wake.id ||
      intent.actorId !== wake.requestedByActorId ||
      !(intent.strategy === "continue" || (freshAttempt && input.workspaceSelectionRenewable)) ||
      intent.chatActionId || intent.queuedChatRequestId || intent.canonicalIntentId) return null;
  if (input.nativeRetirementTask && (explicit.queuedCommentRequestId ||
      !canActorRetryConversation(input.nativeRetirementTask, intent.actorId) ||
      !await taskRetryMutationAllowed(db, { companyId, issueId, actorId: intent.actorId, actorSource: intent.actorSource }) ||
      await hasPendingContinuationDecision(db, { companyId, issueId, actorId: intent.actorId,
        taskRetrySourceRunId: intent.sourceRunId }))) return null;
  // The admitted run's authority may be its action ledger, an earlier
  // automatic-retry receipt, or the Retry receipt itself. Dispatch validation
  // of the parent below proves which one applies.
  const receipts = await db.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence })
    .from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "resolved"),
      sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'runId' = ${input.parentRunId}`,
      sql`${issueRecoveryActions.evidence}->'explicitUserContinuation'->>'taskRetryRequestId' = ${wake.id}`,
    ));
  let sourceAuthorizationId = receipts[0]?.id ?? wake.id;
  let readiness: CarriedRetryReadiness | undefined = admittedReadiness?.success ? admittedReadiness.data : undefined;
  if (input.nativeRetirementTask) {
    const isOriginal = (auth: Record<string, unknown> | undefined): auth is Record<string, unknown> =>
      auth?.runId === input.parentRunId && auth.previousRunId === intent.sourceRunId &&
        auth.taskRetryRequestId === wake.id && auth.actorId === intent.actorId && auth.commentId === null &&
        !auth.automaticRetry && !auth.failedRunId && !auth.interactionId && !auth.queuedCommentInterruptId && !auth.queuedCommentRequestId;
    const original = receipts.find(receipt => isOriginal(receipt.evidence.explicitUserContinuation as Record<string, unknown> | undefined));
    const authorization = (original?.evidence.explicitUserContinuation ??
      (wake.payload?.taskRetry as Record<string, unknown> | undefined)?.continuation) as Record<string, unknown> | undefined;
    if (!isOriginal(authorization)) return null;
    sourceAuthorizationId = original?.id ?? wake.id;
    // A continue intent can carry a fresh-isolated selection from its original
    // admission. Preserve that selection without admitting fresh Retry intents.
    if (authorization.readiness !== undefined) {
      const originalReadiness = freshReadinessSchema.safeParse(authorization.readiness);
      if (!originalReadiness.success || originalReadiness.data.retryIntentId !== wake.id ||
          originalReadiness.data.sourceRunId !== intent.sourceRunId) return null;
      readiness = originalReadiness.data;
    }
  }
  if (freshAttempt && readiness?.mode !== "fresh_isolated_workspace") {
    if (readiness) return null;
    // An automatic retry of the fresh attempt carries the selection on its receipt.
    const inherited = receipts.map(row => freshReadinessSchema.safeParse(
      ((row.evidence.explicitUserContinuation as Record<string, unknown> | undefined)?.automaticRetry as
        Record<string, unknown> | undefined)?.readiness)).find(parsed => parsed.success)?.data;
    if (inherited) {
      if (inherited.mode !== "fresh_isolated_workspace" || inherited.retryIntentId !== wake.id
        || inherited.sourceRunId !== intent.sourceRunId) return null;
      readiness = inherited;
    } else {
      // Preparation selected the fresh attempt after admission. Rebuild the
      // selection it recorded: this Retry, its source and that source's leases.
      if (intent.sourceRunId !== explicit.previousRunId) return null;
      const leases = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
        eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, intent.sourceRunId)));
      readiness = { mode: "fresh_isolated_workspace", retryIntentId: wake.id, sourceRunId: intent.sourceRunId,
        retainedSourceIds: leases.map(lease => lease.id) };
    }
  }
  return { continuation: { commentId: null, taskRetryRequestId: wake.id }, actorId: wake.requestedByActorId,
    sourceAuthorizationId, evidence: {}, ...(readiness ? { readiness } : {}) };
}

/** A graceful server shutdown (an upgrade or restart) stopped this legacy run
 * while it was still preparing: the bootstrap evidence proves that no provider
 * work started. The interruption is not a failed attempt, so the user's
 * original authorization still covers the work it admitted.
 */
function isShutdownInterruptedPreparation(run: typeof heartbeatRuns.$inferSelect): boolean {
  const recovery = run.resultJson?.executionRecovery;
  const evidence = recovery && typeof recovery === "object" && !Array.isArray(recovery)
    ? recovery as Record<string, unknown> : null;
  return run.status === "interrupted" && isServerReplacementInterruption(run)
    && evidence?.kind === "bootstrap" && evidence.providerWorkStarted === false;
}

/** Only the settled, exact warm-predecessor refusal is renewable. The task
 * and failed run are already locked; take the coordinator without waiting on
 * a native owner that may have taken that lock before the run lock. */
async function canRenewNativeRetirementFallback(db: Db, parent: typeof heartbeatRuns.$inferSelect,
  issueId: string, previousRunId: unknown): Promise<boolean> {
  const fallback = readPredecessorRetirementFallback(parent.resultJson);
  const leaseIds = fallback?.replacedProviderLeaseIds;
  const result = parent.resultJson;
  if (parent.status !== "failed" || parent.scopeKind !== "issue" || parent.issueId !== issueId ||
      parent.nativeIssueId !== issueId || fallback?.cause !== NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE ||
      fallback.predecessorRunId !== previousRunId || previousRunId === parent.id ||
      !Array.isArray(leaseIds) || !leaseIds.length || new Set(leaseIds).size !== leaseIds.length ||
      !leaseIds.every(id => typeof id === "string" && id.length > 0) ||
      parent.runnerProfileJson?.nativeWorkspaceSync != null || result?.firstTurnDispatchCommitted ||
      personStopOutcome(result) || result?.personStopHeld != null || result?.startupCancellation != null ||
      result?.retirementRetryStop != null || result?.executionCancellation != null ||
      result?.cancelledByActorType === "user" || recordedUserStop(parent)) return false;
  const { busy, coordinator } = await lockSourceCoordinator(db, parent.companyId, parent.id);
  if (busy || !coordinator || coordinator.issueId !== issueId || coordinator.phase !== "terminal_failure" ||
      coordinator.failureCode !== NATIVE_PRE_DISPATCH_FAILURE_CODE || coordinator.leaseOwner !== null ||
      coordinator.leaseExpiresAt !== null || coordinator.resultId !== null || coordinator.nextAttemptAt !== null ||
      coordinator.failureDetail?.successorRunId || await hasNativeExecutionStartEvidence(db, parent)) return false;
  const [nativeResult] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, parent.companyId), eq(nativeRunResults.runId, parent.id),
  )).limit(1);
  if (nativeResult) return false;
  const leases = await db.select({ providerLeaseId: environmentLeases.providerLeaseId, metadata: environmentLeases.metadata })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, parent.companyId),
      eq(environmentLeases.heartbeatRunId, parent.id), eq(environmentLeases.issueId, issueId),
      eq(environmentLeases.leasePolicy, "reuse_by_environment"), inArray(environmentLeases.providerLeaseId, leaseIds),
    )).for("update", { skipLocked: true });
  return leases.length === leaseIds.length && new Set(leases.map(lease => lease.providerLeaseId)).size === leaseIds.length &&
    leases.every(lease => {
      const marker = readReplaceBeforeReuseMarker(lease.metadata);
      return marker?.runId === parent.id && marker.predecessorRunId === previousRunId;
    }) && !await hasPendingRunCleanup(db, parent.companyId, parent.id);
}

async function nativeRetirementDependenciesReady(db: Db, companyId: string, issueId: string): Promise<boolean> {
  const { listIssueDependencyReadinessMap } = await import("./issues.js");
  try {
    return await db.transaction(async savepoint =>
      (await listIssueDependencyReadinessMap(savepoint, companyId, [issueId], true)).get(issueId)?.isDependencyReady === true);
  } catch (error) {
    if (postgresErrorCode(error) === "55P03") return false;
    throw error;
  }
}

/** Re-admit a bounded automatic retry without lending it its parent's receipt.
 * The caller holds the task lock and creates the successor in this transaction.
 * Unchanged user messages and plain task Retries are renewable; Interrupt and
 * failed-run retry intents keep their separate one-run contracts. The native
 * exception renews only the original Task Retry after settled retirement
 * refusal, in the interrupted-preparation lane. The scheduler still owns
 * retry and cleanup policy.
 *
 * A failed or timed-out parent must still hold the task's claim. A parent that
 * a graceful shutdown stopped before provider work may also find the claim
 * released: releases without this rule refused its continuation and released
 * the claim, leaving the task in progress with no run. Admission then restores
 * the claim to the parent, as the shutdown path leaves it, and every other
 * check below still applies.
 */
export async function admitExplicitContinuationRetry(input: {
  db: Db; companyId: string; issueId: string; agentId: string;
  parentRunId: string; successorRunId: string; now: Date;
  allowNativeRetirementRenewal?: true;
}): Promise<{ previousRunId: string; commentId: string | null; taskRetryRequestId?: string; failedRunId?: string } | null> {
  const { db, companyId, issueId, agentId } = input;
  const [task] = await db.select().from(issues).where(and(
    eq(issues.companyId, companyId), eq(issues.id, issueId),
  )).for("update");
  const [parent] = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, input.parentRunId),
    eq(heartbeatRuns.agentId, agentId),
  )).for("update");
  const shutdownInterrupted = Boolean(parent && isShutdownInterruptedPreparation(parent));
  const nativeRetirementRenewal = parent?.runtimeMode === "native" && input.allowNativeRetirementRenewal;
  // Fork: a start that could not read the saved conversation ended before any provider work (unread-saved-conversation.fork.ts). What the person
  // asked for still stands, whether they wrote or pressed Retry. Without its next try nobody would ever answer them.
  const unreadStart = parent?.runtimeMode === "native" && await (await import("./native-runtime/unread-saved-conversation.fork.js")).unreadSaveOf(db, parent) !== null;
  const releasedClaim = Boolean(task && task.executionRunId === null && shutdownInterrupted);
  if (!task || task.assigneeAgentId !== agentId || (task.executionRunId !== input.parentRunId && !releasedClaim) ||
      ["done", "cancelled"].includes(task.status) || !parent ||
      (!["failed", "timed_out"].includes(parent.status) && !isAgentDirectoryPreparationWait(parent) && !isWorkspacePreparationWait(parent) && !shutdownInterrupted) ||
      !parent.finishedAt ||
      (parent.runtimeMode !== "legacy" && !nativeRetirementRenewal && !unreadStart) || parent.contextSnapshot?.issueId !== issueId ||
      (parent.nativeIssueId !== null && parent.nativeIssueId !== issueId) ||
      adapterExecutionControls.has(parent.id) ||
      // Fork: what holds the folder can be the save of the run before, and that has a hold of its own. The next try waits for it. When it is
      // due, dispatch asks for every hold again, and gives the message back to its wait if one still stands.
      !isWorkspacePreparationWait(parent) && await getExecutionBlocker(db, companyId, issueId)) return null;
  const context = parent.contextSnapshot;
  const explicit = context.explicitUserContinuation as Record<string, unknown> | undefined;
  if (!explicit || !z.string().guid().safeParse(explicit.previousRunId).success || explicit.failedRunId && !unreadStart) return null;
  if (nativeRetirementRenewal && (task.assigneeUserId || explicit.commentId !== null ||
      !await canRenewNativeRetirementFallback(db, parent, issueId, explicit.previousRunId) ||
      !await nativeRetirementDependenciesReady(db, companyId, issueId))) return null;
  const authority = (explicit.failedRunId ? null : explicit.commentId === null
    ? await readTaskRetryRetryAuthority(db, { companyId, issueId, agentId, parentRunId: parent.id, explicit,
      workspaceSelectionRenewable: shutdownInterrupted || nativeRetirementRenewal === true || unreadStart,
      ...(nativeRetirementRenewal ? { nativeRetirementTask: task } : {}) })
    : await readCommentRetryAuthority(db, { companyId, issueId, parentRunId: parent.id, explicit }))
    ?? (unreadStart ? await readUnreadStartAuthority(db, { companyId, issueId, agentId, parentRunId: parent.id, explicit }) : null);
  if (!authority) return null;
  const [superseding] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    or(eq(heartbeatRuns.nativeIssueId, issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`),
    ne(heartbeatRuns.id, parent.id), ne(heartbeatRuns.id, input.successorRunId),
    or(eq(heartbeatRuns.retryOfRunId, parent.id),
      // Keep PostgreSQL's timestamp precision: Date would round the parent
      // down and mistake an older run in the same millisecond for a successor.
      sql`${heartbeatRuns.createdAt} > (select source.created_at from heartbeat_runs source
        where source.company_id = ${companyId} and source.id = ${parent.id})`,
      inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])),
  )).limit(1);
  if (superseding) return null;
  const [{ name: agentName } = { name: null }] = releasedClaim
    ? await db.select({ name: agents.name }).from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)))
    : [];
  const claim = (executionRunId: string | null) => db.update(issues).set(executionRunId
    ? { executionRunId, executionAgentNameKey: normalizeAgentNameKey(agentName), executionLockedAt: input.now }
    : { executionRunId: null, executionAgentNameKey: null, executionLockedAt: null })
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (releasedClaim) await claim(parent.id);
  // Reuse dispatch's complete source/actor/receipt validation on the parent.
  // It proves only the parent; the new receipt below authorizes the successor.
  try {
    await buildExecutionContinuation({ db, companyId, issueId, agentId, runId: parent.id,
      context, summary: null, exposeLowTrustRaw: false });
  } catch (error) {
    if (error instanceof Error && ["continuation_user_authorization_missing",
      "continuation_source_context_missing", "continuation_task_ownership_changed"].includes(error.message)) {
      if (releasedClaim) await claim(null);
      return null;
    }
    throw error;
  }
  const continuation = { previousRunId: parent.id, ...authority.continuation };
  await db.insert(issueRecoveryActions).values({
    companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
    cause: "explicit_user_continuation_retry", fingerprint: input.successorRunId,
    status: "resolved", outcome: "retry_authorized", resolvedAt: input.now,
    nextAction: authority.continuation.commentId
      ? "The bounded retry has its own authorization for the unchanged user message."
      : "The bounded retry has its own authorization for the same task Retry.",
    evidence: { explicitUserContinuation: {
      ...continuation, actorId: authority.actorId, runId: input.successorRunId, ...authority.evidence,
      recordedAt: input.now.toISOString(), automaticRetry: {
        sourceRunId: parent.id, sourceAuthorizationId: authority.sourceAuthorizationId,
        ...(authority.readiness ? { readiness: authority.readiness } : {}), ...(authority.unreadStart ? { unreadStart: true } : {}),
      },
    } },
  });
  return continuation;
}

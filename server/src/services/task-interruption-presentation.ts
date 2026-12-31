import { lookedForSaveAgain, savedFilesMissing } from "./remote-workspace-missing-save-reason.fork.js";
import { refusedRetryWarning, retryConversationBeforePress, retryWarning } from "./native-runtime/retry-conversation.fork.js";
import { setupWaitCards } from "./setup-wait.fork.js";
import { notStopHeldAnswer } from "../lib/person-stop-answer-hold.js";
import { crashStartWaitShown } from "./native-runtime/crash-start-owed.fork.js";
import { CAP_START_REFUSED, NATIVE_TOOL_CALL_LIMIT_CODE } from "./native-runtime/native-tool-call-limit.js";
import { isPiPolicyRefusal, PROVIDER_POLICY_REFUSAL } from "./native-runtime/native-provider-failure.js";
import { NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND } from "./native-runtime/native-turn-budget.js";
import { isPiChatStartupModelRejection, type PiChatTerminalAttempt } from "./native-runtime/pi-chat-model-retry.js";
import { ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON, environmentProviderWaitMessage } from "./environment-provider-wait.js";
import { ANTIGRAVITY_SWARM_UNAVAILABLE } from "./antigravity-swarm-refusal.js";
import { STORAGE_UNAVAILABLE_WAIT_RETRY_REASON } from "../storage/storage-unavailable.js";
import { AGENT_DIRECTORY_WAIT_RETRY_REASON, INTERRUPTED_PREPARATION_RETRY_REASON } from "./execution-recovery-attempt.js";
import { boundSetupCommandFailure, readSetupCommandFailure } from "./workspace-setup-command-failure.js";
import { and, desc, eq, gte, inArray, isNull, not, notInArray, or, sql, type SQL } from "drizzle-orm";
import { TASK_RETRY_HELD_CODE, taskRetryHoldMessage, treeHoldPlacers, visibleTaskRetryHold, type TaskRetryHold } from "./task-retry-hold.js";
import { GIT_STATE_RESTORED_KEY, GIT_STATE_RESTORED_TEXT } from "./git-state-restore.js";
import { unidentifiedLocalLaunchRefusals } from "./native-local-process-stop.js";
import { nativeSessionCleanupBlock } from "../vendor/paperclip-runner/index.js";
import { agents, agentWakeupRequests, chatActions, companies, environmentLeases, heartbeatRuns, issueRecoveryActions,
  issues, nativeRunFinalizations, projects, type Db } from "@paperclipai/db";
import { HEARTBEAT_RUN_STATUSES, readProviderFailure, type TaskInterruptionPresentation } from "@paperclipai/shared";
import { captureTaskInterruptionFailure } from "../sentry.js";
import { isAiAuthenticationActionRequired, isAiAuthenticationBlocked, isAiAuthenticationRepairable } from "./ai-auth-failure.js";
import { isConversationAdapter } from "./conversation-continuation.js";
import { isHeartbeatWakeOnDemandEnabled } from "./heartbeat-policy.js";
import { CLAUDE_CODE_VERSION_FAILURE, claudeCodeRetryBlocks, describeClaudeCodeVersionFailure } from "./claude-code-version-failure.js";
import { isProviderQuotaActionRequired } from "./provider-quota-reset.js";
import { conversationOwedInputs } from "./conversation-owed-input.js";
import { classifiedRunFailure, describeUnavailableCompanySecret } from "./recovery/stranded-notice.js";
import { failedRunStage, previousSessionUnconfirmed } from "./run-failure-stage.js";
import { taskAttemptCondition } from "./task-retry-eligibility.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";
import { PROJECT_ACCESS_DENIED } from "./project-access-denial.js";
import { MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL } from "./trust-preset-resolver.js";
import { activeIssueInteractionCondition } from "./issue-question-context.js";
import { hasAcknowledgedNativeRunStopRequest, isAcknowledgedNativeStop } from "./acknowledged-native-stop.js";
import { createRunSecretRedactionRegistry } from "./run-secret-redaction.js";
import { instanceSettingsService } from "./instance-settings.js";
import { redactCurrentUserText } from "../log-redaction.js";
import { logger } from "../middleware/logger.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { chatActionDeadline } from "./chat-action-work.js";
import { NATIVE_CLEANUP_SETTLING_MESSAGE, NATIVE_SESSION_CLEANUP_QUARANTINED } from "./native-runtime/completed-turn-cleanup.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE } from "./native-runtime/predecessor-retirement.js";
import { isVerifiedPreDispatchTaskWaitRun } from "./heartbeat/run-failure-cause.js";
import {
  NATIVE_RUN_PAYLOAD_TOO_LARGE,
  describeNativeRunConfigurationLimit,
  isNativeRunPayloadTooLarge,
} from "./native-runtime/native-run-payload-too-large.js";
import { isAcknowledgedLegacyUserStop, isQueuedDependencyWait } from "./run-cancellation.js";
import { isCompanyEmergencyStop, isRunCutByPause } from "./governance-pause-stop.js";
import {
  GITHUB_REVIEW_REQUESTER_MISMATCH,
  GITHUB_REVIEW_SOURCE_UNAVAILABLE,
  heldRetryOffersRetry,
  isSuppressedDispositionRepairRun,
} from "./task-retry-eligibility.js";
import { AI_CONNECTION_BUSY_RETRY_REASON, AI_CONNECTION_POOL_WAIT_RETRY_REASON, PROVIDER_LIMIT_WAIT_RETRY_REASON, RUNNER_REVISION_WAIT_RETRY_REASON,
  RUNTIME_UPDATE_WAIT_RETRY_REASON, WORKSPACE_BUSY_RETRY_REASON } from "../modules/run-dispatch/index.js";
import type {
  IssueListInterruptionSubphase,
  ObservedPhaseAttributes,
  ObservedSubphaseRunner,
} from "./issue-list-timing.js";
import {
  loadActiveInterruptionContextAndGates,
  loadAdmissionWaits,
  loadInterruptWaits,
  loadPersonRequestedRunIds,
  loadWaitingOnOpenSubtasks,
} from "./task-interruption-context-loader.js";
import {
  boundedJsonString,
  clearUnheldDecisionWaits,
  deriveRecoveryActionViews,
  filterAdmittedNativeResumes,
  hasUnfinishedRepairedAiRecovery,
  loadBatchedRecoveryActions,
  loadDeniedProjectAccess,
  loadLatestInterruptionRuns,
  sandboxResumeDiagnostic,
  loadRepairedAiAuthRunKeys,
  loadRetryDependencyMap,
  loadWaitingOnBlockers,
  type RetryDependencies,
} from "./task-interruption-loaders.js";

// These scheduled runs wait for a shared resource; none records a failed
// attempt. Their dispatcher re-checks the resource, so the run can stay
// scheduled past its retry time. Retry cannot free the resource either.
// Fork: built when asked, not while the files load: opened in some orders, these reasons are not there yet.
const resourceWaitRetryReasons = () => new Set<string>([WORKSPACE_BUSY_RETRY_REASON, AI_CONNECTION_BUSY_RETRY_REASON,
  AI_CONNECTION_POOL_WAIT_RETRY_REASON, PROVIDER_LIMIT_WAIT_RETRY_REASON, RUNNER_REVISION_WAIT_RETRY_REASON, STORAGE_UNAVAILABLE_WAIT_RETRY_REASON,
  AGENT_DIRECTORY_WAIT_RETRY_REASON, RUNTIME_UPDATE_WAIT_RETRY_REASON]);

// A due same-run resume dispatches within seconds; past this, offer Retry.
const NATIVE_RESUME_DISPATCH_GRACE_MS = 2 * 60_000;
// A planned continuation can wait for a free place for hours. Its hour has passed then, but nothing is broken.
const CONTINUATION_REASONS = new Set<string>([NATIVE_TOOL_CALL_LIMIT_CODE, "max_turns_continuation"]), CONTINUATION_GRACE_MS = 12 * 60 * 60_000;
// A queued-message Interrupt waits for the stopped run's cleanup before its
// successor starts. Past this, a hand-off that never started offers Retry.
const QUEUED_INTERRUPT_HANDOFF_GRACE_MS = 5 * 60_000;
const QUEUED_INPUT_DISPATCH_GRACE_MS = 2 * 60_000;
const AUTOMATIC_DISPOSITION_GRACE_MS = 2 * 60_000;
const WAITING_CONTINUATION_MOVE_FORWARD_MS = 15 * 60_000;
const NO_WORK_CONTINUATION_HANDOFF_GRACE_MS = 30_000;
const NO_WORK_CONTINUATION_CAUSES = new Set([NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, "native_failed_before_provider_turn"]);
export const STOPPED_ACCEPTED_CONFIRMATION_RETRY_REASON = "stopped_accepted_confirmation";
export const STOPPED_ACCEPTED_CONFIRMATION_RETRY_MESSAGE =
  "Your accepted confirmation was not applied because the run was stopped.";
export const LIVE_STOPPED_ACCEPTED_CONFIRMATION_RETRY_MESSAGE =
  "Your accepted confirmation may not have been fully applied because the run was stopped. Review what happened, then press Retry to continue.";
export const STOPPED_WITH_COMMENT_RETRY_MESSAGE =
  "The stopped run posted a comment, so your accepted confirmation may already have been applied. Review the comment, then press Retry if it still needs to run.";
export const STOPPED_WITH_TOOL_ACTION_RETRY_MESSAGE =
  "The stopped run ran a tool action, so your accepted confirmation may already have been applied. Review what happened, then press Retry if it still needs to run.";
export const STOPPED_WITH_COMMENT_AND_TOOL_RETRY_MESSAGE =
  "The stopped run posted a comment and ran a tool action, so your accepted confirmation may already have been applied. Review what happened, then press Retry if it still needs to run.";

function awaitsExactRemoteResume(issue: Pick<typeof issues.$inferSelect, "status" | "executionRunId">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "processPid" | "processGroupId">,
  coordinator: Pick<typeof nativeRunFinalizations.$inferSelect, "failureDetail">): boolean {
  const detail = coordinator.failureDetail as Record<string, unknown> | null;
  return issue.status === "blocked" && issue.executionRunId === run.id
    && (run.processPid !== null || run.processGroupId !== null) && detail?.recoveryMode === "exact_checkpoint_resume";
}

type ProjectionIssue = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "assigneeAgentId" | "projectId"> &
  Partial<Pick<typeof issues.$inferSelect, "unblockDescriptor" | "conversationAgentId">>;
type ProjectionRun = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "status" | "scheduledRetryAt" | "errorCode" | "livenessState" | "resultJson"> & {
  agentId?: string | null;
  error?: string | null;
  companyId?: string | null;
  nativeIssueId?: string | null;
  runtimeMode?: string;
  startedAt?: Date | null;
  scheduledRetryReason?: string | null;
  /** Fork: a person's Stop on this failed start, or on the try after one, before that try's first turn. */
  stoppedNextTry?: { userId: string | null } | null;
  createdAt?: Date | null;
  finishedAt?: Date | null;
  processPid?: number | null;
  processGroupId?: number | null;
  failedStage?: string | null;
  previousSessionUnconfirmed?: boolean;
  environmentProviderWaitName?: string | null;
  savedConversationWait?: string | null;
  /** Due time of the native coordinator's own same-run resume, if one is pending. */
  nativeResumeAt?: Date | null;
  /** When the native coordinator saved this run's terminal failure, if it did. */
  nativeFailedAt?: Date | null;
  /** When native recovery of this run's provider failure last moved, while that recovery is still undecided. */
  providerRecoveryAt?: Date | null;
  /** A succeeded native run whose accepted result ran out of finalization retries; Retry applies it again. */
  nativeFinalizationRetry?: boolean;
  /** A saved-result Retry of this succeeded run is still being applied. */
  nativeFinalizationRetryPending?: boolean;
  /** The configured model id the provider rejected (native_provider_model_rejected only). */
  rejectedModel?: string | null;
  piChatModelRetrySource?: boolean;
  /** The coordinator's record of this model-refused run's terminal attempt. */
  piChatTerminalAttempt?: PiChatTerminalAttempt | null;
  /** A cleanup-gate refusal after this run's own provider turn completed; its work is saved. */
  completedTurnCleanup?: boolean;
  /** A person-accepted confirmation card has no succeeded run applying it after this stopped run. */
  strandedAcceptedConfirmation?: boolean;
  /** A succeeded native run ended by a confirmed live in-turn person Stop. */
  confirmedPersonStop?: boolean;
  /** The stopped confirmation run posted a non-marker agent comment before stopping. */
  stoppedRunPostedComment?: boolean;
  /** The stopped confirmation run committed a runner tool receipt before stopping. */
  stoppedRunCommittedToolAction?: boolean;
  /** An acknowledged native cancellation settled before the provider turn started. */
  nativeStopBeforeProviderTurn?: boolean;
};
type ProjectionWait = { id: string; requestedAt: Date; sourceRunId?: string | null; executionWaitReason?: string | null;
  preparationStatus?: string | null; preparationRetryAt?: number | string | null; preparationUpdatedAt?: Date | null;
  /** When the user pressed Interrupt to deliver this queued message now. */
  queuedInterruptRequestedAt?: string | null;
  queuedComment?: boolean;
  otherTaskWait?: "busy" | "dispatch" | null };
type ProjectionState = {
  run?: ProjectionRun;
  claudeCodeRetryBlock?: string;
  action?: Pick<typeof issueRecoveryActions.$inferSelect, "updatedAt" | "evidence">;
  wait?: ProjectionWait;
  retryWait?: ProjectionWait;
  /** The pending queued message this run was interrupted for, if any. */
  interruptWait?: ProjectionWait;
  agent?: Pick<typeof agents.$inferSelect, "status" | "pauseReason">;
  projectAccessAllowed?: boolean;
  projectAccessProjectId?: string | null;
  workspaceSelectionAvailable?: boolean;
  project?: Pick<typeof projects.$inferSelect, "pausedAt" | "pauseReason">;
  company?: Pick<typeof companies.$inferSelect, "status" | "pauseReason"> & { lastResumedAt?: Date | null };
  paused: boolean;
  /** The paused subtree's hold on this task, named for a Retry refusal. */
  treeHold?: TaskRetryHold;
  approval: boolean;
  question?: boolean;
  /** A board-owned workspace-owner fence on this run that no automatic proof has released. */
  ownerStopRequired?: boolean;
  unidentifiedLaunchConfirmable?: boolean;
  /** The latest wake for a task with no run yet, when admission refused it. */
  admissionWait?: { id: string; status: string; reason: string | null; agentId: string };
  retryDependencies?: RetryDependencies;
  /** The task waits on unresolved blocker tasks, a wait that does not depend on its last run. */
  waitingOnBlockers?: boolean;
  waitingOnOpenSubtasks?: boolean;
  /** A live owner is settling this run's session cleanup gate: an unreleased
   * remote environment, or a scheduled close in this process. Without one,
   * nothing settles the gate by itself, so Retry is the way forward. */
  cleanupSettling?: boolean;
  /** A queued run is held because the previous run's in-process session
   * cleanup requires operator attention (`nativeSessionCleanupBlock === "operator_required"`). */
  predecessorCleanupRequired?: boolean;
  /** The fresh-continuation fallback is continuing this run's task (recorded,
   * not yet started) or will check it again at `nextCheckAt`. */
  freshContinuation?: { state: "continuing"; pendingSince?: number } | { state: "scheduled"; nextCheckAt: number; backoff?: boolean };
  automaticDispositionAt?: number;
  waitingContinuation?: { queuedAt: number; personRequested: boolean };
  recoveryHandedToPerson?: boolean;
  agentBlockerNeedsPerson?: boolean;
  owedInput?: { commentId: string; createdAt: Date; deliveryOwner: boolean };
  /** A model-refused run's own handed messages (its receipts, as Retry admission reads them) are still unanswered and
   * no saved wake carries them: a later message queued behind it does not change that. */
  modelRetryOwed?: boolean;
  /** Latest failed attempt in this input's current session, even if a later
   * successful resource-only attempt still left the person unanswered. */
  failureRun?: Pick<ProjectionRun, "id" | "errorCode" | "error" | "failedStage" | "previousSessionUnconfirmed"> | null;
  aiAuthenticationRepaired?: boolean;
  restoreHoldCandidate?: boolean;
  hasUnreconciledExecutionHold?: boolean;
  settledDeliveryLeftTaskBlocked?: boolean;
};

// A task read reports the change that made a task fail, not every later read of
// retained history. The delivery cache is process-local, so a restart or another
// replica would otherwise resend each old failure whenever a list shows it.
const TASK_INTERRUPTION_REPORT_WINDOW_MS = 60 * 60_000;

/** Latest saved fact that can move a task into the failed state, if known. The
 * recovery row's update time covers recovery that newly fails on an old run:
 * each saved recovery transition stamps it, while activity heartbeats do not.
 * The native resume due time and terminal finalization cover a same-run resume
 * that lapses or is exhausted on an old run. */
/** The issues whose model-refused latest run still owes its own handed messages, read exactly as the model Retry's
 * admission and dispatch read them (personRetryOwedQuestionIds), with no queued or saved wake carrying them. */
async function modelRefusedRunsStillOwed(db: Db, companyId: string, candidates: { issueId: string; run: { id: string; agentId: string } }[]) {
  const owed = new Set<string>();
  if (!candidates.length) return owed;
  const people = new Map((await db.select({ id: issues.id, userId: issues.conversationUserId }).from(issues).where(and(
    eq(issues.companyId, companyId), inArray(issues.id, candidates.map(candidate => candidate.issueId))))).map(row => [row.id, row.userId]));
  const { personRetryOwedQuestionIds } = await import("./fresh-continuation-retry-fold.js");
  for (const { issueId, run } of candidates) {
    const userId = people.get(issueId);
    if (!userId) continue;
    const ids = await personRetryOwedQuestionIds(db, { companyId, issueId, agentId: run.agentId, sourceRunId: run.id, userId, unstopped: true });
    if (!ids?.length) continue;
    const [carried] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
      inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
      sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`,
      sql`(${agentWakeupRequests.payload}->>'commentId' in (${sql.join(ids.map(id => sql`${id}`), sql`, `)})
        or coalesce(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ?| array[${sql.join(ids.map(id => sql`${id}`), sql`, `)}]::text[], false))`)).limit(1);
    if (!carried) owed.add(issueId);
  }
  return owed;
}

export function taskInterruptionChangedAt(input: Pick<ProjectionState, "run" | "action" | "wait" | "retryWait">): number | null {
  const { run, wait, action } = input;
  const retryWait = input.retryWait ?? wait;
  const preparationFailedAt = retryWait?.preparationStatus === "failed" || retryWait?.preparationStatus === "cancelled"
    ? retryWait.preparationUpdatedAt : null;
  const times: unknown[] = [run?.finishedAt ?? run?.createdAt, run?.scheduledRetryAt, run?.nativeResumeAt, run?.nativeFailedAt,
    wait?.requestedAt, retryWait?.requestedAt, action?.updatedAt, preparationFailedAt].map(value => value?.getTime());
  times.push(readSystemRecovery(action?.evidence)?.nextAttemptAt,
    retryWait?.preparationRetryAt == null ? null : Number(retryWait.preparationRetryAt));
  const known = times.filter((time): time is number => typeof time === "number" && Number.isFinite(time));
  return known.length ? Math.max(...known) : null;
}

/** Projected reason for a budget.blocked refusal caused by unpriced usage. */
export const UNPRICED_USAGE_WAIT = "accounting.unpriced_usage";
/** Admission's unpriced-usage refusal text (budgets.ts). Only this fixed
 * phrase is matched; the stored message itself is never displayed. */
const unpricedUsageWait = (reason: SQL, message: SQL) =>
  sql<string | null>`case when ${reason} = 'budget.blocked' and ${message} like '%recorded usage has no reliable price%'
    then ${UNPRICED_USAGE_WAIT} else ${reason} end`;

// Persisted wait messages can contain diagnostics. Ordinary task views expose
// only these stable categories, never arbitrary payloads or source identifiers.
const retryWaitMessages: Record<string, string> = {
  workspace_repair_required: "Retry is waiting for Paperclip to recover the saved files. Your message is saved.",
  remote_cleanup: "Retry is waiting for the previous environment to stop. Your message is saved.",
  local_cleanup: "Retry is waiting for the previous execution to finish cleanup. Your message is saved.",
  cleanup_pending: "Retry is waiting for the previous execution to finish cleanup. Your message is saved.",
  execution_settling: "Retry is waiting for the previous execution to stop. Your message is saved.",
  controller_settling: "Retry is waiting for the previous execution to finish recovery. Your message is saved.",
  process_identity_missing: "Retry is waiting for Paperclip to verify that the previous execution stopped. Your message is saved.",
  process_running: "Retry is waiting for the previous execution to stop. Your message is saved.",
  execution_active: "Retry is waiting for the current run to finish. Your message is saved.",
  decision_pending: "Retry is waiting for a pending approval or question to be resolved. Your message is saved.",
  "budget.blocked": "Retry is waiting for the budget to allow new work. Check Costs for unrecorded or unpriced usage.",
  // Admission records an unpriced-usage refusal as budget.blocked; the
  // projection shows it as the accounting matter it is.
  [UNPRICED_USAGE_WAIT]: "Retry is waiting because recorded usage has no price. Check Costs, or allow unpriced usage in the budget policy. Your message is saved.",
  finalizing_saved_result: "Paperclip is finishing the saved result before Retry can continue.",
  // Another click cannot release a copyback owner that stopped without reporting.
  // Retry starts a new recovery generation; the agent does not repeat its work.
  saved_work_recovery_failed: "Saving the agent's files failed. Retry to try again; the agent will not repeat its work.",
  saved_work_recovery_refused: "Paperclip refused to recover the saved files because a safety check on them cannot pass. "
    + "Retry checks the saved files again. The agent's result is saved, and the agent will not repeat its work.",
  workspace_owner_stop_required: "Retry is waiting until Paperclip confirms that the previous server stopped saving files. The agent's result and your Retry are saved.",
  cleanup_quarantined: NATIVE_CLEANUP_SETTLING_MESSAGE,
  cancelled_by_operator: "This attempt was stopped. Send a new message to continue from saved work.",
  // A new click replaces a Retry declined for its requester's access with a
  // fresh attempt under the clicker's access, so Retry stays available.
  retry_authority_denied: "Retry could not start with the requesting user's access. Press Retry to start it with yours.",
  previous_execution_unverified: "Retry can't continue because Paperclip can't confirm that the previous attempt stopped before it started work. Your message is saved.",
  github_review_requester_mismatch: GITHUB_REVIEW_REQUESTER_MISMATCH,
  github_review_source_unavailable: GITHUB_REVIEW_SOURCE_UNAVAILABLE,
  // An edited saved message can never be replayed; only new input continues.
  retry_source_changed: "Retry cannot continue because its saved message changed. Send a new message to continue from saved work.",
};

/** The stable text for a Retry admission refusal, as the task view shows it. */
export function taskRetryWaitMessage(reason: string): string {
  return retryWaitMessages[reason] ?? "Retry is waiting for execution checks. Your message is saved.";
}

const UNIDENTIFIED_RUNNER_STOP_MESSAGE = "Paperclip can't confirm that the previous run stopped. The server restarted after it started the agent but before it recorded the agent's process. "
  + "If no agent is still working on this task, a user can confirm that it stopped, and your Retry starts right away. Your message is saved.";

function dependencyRetryWaitMessage(dependencies: RetryDependencies): string {
  if (dependencies.cancelled) return "Retry is waiting on a cancelled task this one depends on. Remove or replace that dependency to continue. Your Retry is saved.";
  if (dependencies.blocked) return "Retry is waiting on a blocked task this one depends on. Retry or unblock it; this task continues when it is done. Your Retry is saved.";
  if (dependencies.savingFilesOnly) return "Retry is waiting for a finished task this one depends on to save its files. Your Retry is saved.";
  return "Retry is waiting for the tasks this one depends on to finish. Your Retry is saved.";
}

// A task that never started can wait for a temporary admission hold. The
// assigned-task liveness sweep admits it once the hold clears; no Retry needed.
const admissionWaitMessages: Record<string, string> = {
  "budget.blocked": "Waiting for the budget to allow new work. The task starts automatically when it does.",
  [UNPRICED_USAGE_WAIT]: "Waiting because recorded usage has no price. Check Costs, or allow unpriced usage in the budget policy.",
};

const SAVED_COMMITS_NOT_RESTORED_MESSAGE = "Paperclip could not restore the saved commits of this task, so the agent did not start. Paperclip keeps the save.";

/** Recognize old persisted failures without displaying arbitrary run error text. */
function deniedProjectId(issue: ProjectionIssue, run?: ProjectionRun): string | null | undefined {
  const historical = run?.errorCode === "setup_failed" && run.error === "Project is outside this low-trust boundary.";
  if (!run || run.status !== "failed" || run.agentId !== issue.assigneeAgentId
      || (run.errorCode !== PROJECT_ACCESS_DENIED && !historical)) return undefined;
  const detail = run.resultJson?.projectAccessDenied;
  if (detail && typeof detail === "object" && "reason" in detail && detail.reason === "private_project") {
    return undefined;
  }
  return detail && typeof detail === "object" && "projectId" in detail && typeof detail.projectId === "string"
    ? detail.projectId : null;
}

/** Presentation never grants authority. Dispatch repeats all gates under its
 * locks. The same projection is used in detail, lists and attention surfaces.
 * A native run refused by the cleanup gate offers no Retry only while a live
 * owner settles that gate. Without one, the task Retry (explicit continuation)
 * proves the old session stopped and continues in a fresh session. */
export function projectTaskInterruption(issue: ProjectionIssue, input: ProjectionState, now = Date.now()): TaskInterruptionPresentation | null {
  let presentation = projectTaskInterruptionState(issue, input, now);
  const owed = input.owedInput;
  const stopped = input.run && input.run.finishedAt && input.run.finishedAt >= (owed?.createdAt ?? new Date(0))
    && (isAcknowledgedLegacyUserStop(input.run) || (input.run.runtimeMode === "native"
      && input.run.companyId === issue.companyId && input.run.nativeIssueId === issue.id
      && isAcknowledgedNativeStop({ ...input.run, companyId: issue.companyId, nativeIssueId: issue.id })));
  if (owed && !stopped && !["done", "cancelled"].includes(issue.status)
      && presentation?.responsibility !== "user" && !input.paused && !input.approval && !input.question
      && input.agent?.status !== "paused" && !input.project?.pausedAt && input.company?.status !== "paused") {
    const owner = owed.deliveryOwner || Boolean(input.run?.nativeResumeAt) || input.run?.nativeFinalizationRetryPending === true;
    if (owner) {
      // The saved input already has a delivery receipt: never invite a duplicate Retry.
      presentation = { ...(presentation ?? { intentId: null, responsibility: "system", userAction: null,
        sourceRunIds: input.run ? [input.run.id] : [], observedRunId: input.run?.id ?? null, nextRetryAt: null }),
        state: presentation?.state === "retry_scheduled" ? "retry_scheduled" : "working", canRetry: false };
    }
  }
  // R53: the restored wait (a message continues; Retry is refused) comes before any other wait.
  if (input.action?.evidence?.[GIT_STATE_RESTORED_KEY] && !["done", "cancelled"].includes(issue.status))
    return { ...(presentation ?? { intentId: null, nextRetryAt: null, userAction: null,
      sourceRunIds: input.run ? [input.run.id] : [], observedRunId: input.run?.id ?? null }),
      responsibility: "user", state: "waiting_for_user", canRetry: false,
      retryRefusal: { code: "task_retry_saved_files_restored", message: GIT_STATE_RESTORED_TEXT } };
  if (input.question && !["done", "cancelled"].includes(issue.status) && !["running", "queued"].includes(input.run?.status ?? "")
      && presentation?.responsibility !== "user")
    return { intentId: input.wait?.id ?? null, responsibility: "user", state: "waiting_for_user", userAction: "question",
      canRetry: presentation?.canRetry === true && presentation.retryAction !== "move_forward" && !input.wait && !input.retryWait && !input.paused,
      nextRetryAt: null, sourceRunIds: input.run ? [input.run.id] : [], observedRunId: input.run?.id ?? null };
  if (presentation?.canRetry && input.run?.errorCode === "low_trust_boundary_mismatch" && input.run.agentId === issue.assigneeAgentId &&
      (!input.projectAccessAllowed || !input.workspaceSelectionAvailable))
    presentation = { ...presentation, canRetry: false };
  if (presentation?.canRetry && input.run?.errorCode === NATIVE_SESSION_CLEANUP_QUARANTINED && input.cleanupSettling)
    presentation = { ...presentation, canRetry: false };
  // An unchanged retry cannot make the same known input smaller. Carry a
  // classified, safe reason even though ordinary failures attach it only when
  // retryable; never offer Retry for this code.
  if (presentation?.state === "failed" && input.run?.errorCode === NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND)
    return { ...presentation, canRetry: false, failure: classifiedRunFailure(input.run) };
  if (presentation?.state === "failed" && presentation.canRetry) {
    const failed = input.failureRun === undefined ? (input.run?.status === "failed"
      && (!owed || (input.run.createdAt ?? input.run.finishedAt ?? new Date(0)) >= owed.createdAt) ? input.run : undefined)
      : input.failureRun;
    if (failed) presentation = { ...presentation, failure: classifiedRunFailure(failed),
      ...(failed.errorCode === NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND ? { canRetry: false } : {}) };
  }
  // Fork: its saved files are missing. The task says so, and what each way on costs.
  const missing = presentation?.state === "failed" && input.run?.status === "failed" ? savedFilesMissing(input.run.error) : null;
  if (missing) presentation = { ...presentation!, savedFilesMissing: { ...missing,
    ...(lookedForSaveAgain(input.run!.error) && input.run!.finishedAt ? { lookedAgainAt: input.run!.finishedAt.toISOString() } : {}) } };
  // A board hold refuses Retry by code (task-retry): never offer it, and say why in the 409's words.
  const hold: TaskRetryHold | null = input.treeHold ?? null;
  if (hold && presentation && presentation.state !== "resolved")
    presentation = { ...presentation, canRetry: false, retryRefusal: { code: TASK_RETRY_HELD_CODE, message: taskRetryHoldMessage(hold) } };
  // The assigned-work sweep can take time to pick up a cut task. Keep its Retry capability intact.
  const { run, company, freshContinuation } = input;
  if (!issue.conversationAgentId && company?.status === "active" && run && run.agentId === issue.assigneeAgentId
      && presentation?.observedRunId === run.id && presentation.responsibility === "system" && presentation.state !== "resolved"
      && !presentation.retryRefusal && !presentation.retryWait && !run.resultJson?.personStopped
      && isCompanyEmergencyStop(run) && isRunCutByPause(run)) {
    if (freshContinuation?.state === "continuing" || (freshContinuation?.state === "scheduled" && freshContinuation.nextCheckAt > now)) {
      presentation.companyStopContinuation = "planned";
    } else if (company.lastResumedAt && (presentation.state !== "failed" || presentation.canRetry)) {
      const resumed = company.lastResumedAt.getTime();
      const until = resumed + 120_000;
      if (resumed <= now && now < until) presentation.companyStopContinuation = { until: new Date(until).toISOString() };
    }
  }
  return presentation;
}

function projectTaskInterruptionState(issue: ProjectionIssue, input: ProjectionState, now: number): TaskInterruptionPresentation | null {
  const { run, wait, action, agent, project, company } = input;
  const retryWait = input.retryWait ?? wait;
  if (!run) {
    const admission = input.admissionWait;
    if (!admission || admission.status !== "skipped" || !Object.hasOwn(admissionWaitMessages, admission.reason ?? "")
        || issue.status !== "todo" || admission.agentId !== issue.assigneeAgentId) return null;
    const waiting: TaskInterruptionPresentation = { intentId: admission.id, responsibility: "system", state: "working",
      nextRetryAt: null, canRetry: false, userAction: null, sourceRunIds: [], observedRunId: null };
    // Budget pauses, ordinary pauses and approvals wait on a person; only an
    // accounting hold settles by itself. Admission records all of them as budget.blocked.
    const userAction = !issue.assigneeAgentId ? "assign_agent" : input.approval ? "approval"
      : [agent?.pauseReason, project?.pauseReason, company?.pauseReason].some(reason => reason === "budget" || reason === "budget_exceeded")
        ? "budget" : input.paused || project?.pausedAt || agent?.status === "paused" || company?.status === "paused" ? "resume" : null;
    if (userAction) return { ...waiting, responsibility: "user", state: "waiting_for_user", userAction };
    return { ...waiting, retryWait: { reason: admission.reason!, message: admissionWaitMessages[admission.reason!] } };
  }
  const system = readSystemRecovery(action?.evidence);
  const base: TaskInterruptionPresentation = { intentId: wait?.id ?? null, responsibility: "system",
    state: "resolved", nextRetryAt: null, canRetry: false, userAction: null,
    sourceRunIds: [run.id], observedRunId: run.id, observedRunStatus: run.status };
  if (["done", "cancelled"].includes(issue.status)) return base;
  // Retry took effect: the saved result is being applied again.
  if (run.status === "succeeded" && run.nativeFinalizationRetryPending)
    return { ...base, state: "working", recoveryStep: "finishing_recovery" };
  const unrelatedParkedWait = Boolean(
    wait &&
    wait.sourceRunId !== run.id &&
    !(wait.queuedComment && wait.requestedAt.getTime() > now - 10_000),
  );
  const hasOwnRetryWait = Boolean(retryWait && retryWait.sourceRunId === run.id);
  const noBlockingWaitForAcceptedCard = !hasOwnRetryWait && (!wait || unrelatedParkedWait);
  const livePiStoppedAcceptedCard = Boolean(
    run.status === "succeeded" &&
    run.confirmedPersonStop === true &&
    run.strandedAcceptedConfirmation &&
    run.agentId === issue.assigneeAgentId &&
    noBlockingWaitForAcceptedCard,
  );
  if (run.status === "cancelled" && run.errorCode === CAP_START_REFUSED && issue.status === "blocked" &&
      run.agentId === issue.assigneeAgentId && !hasOwnRetryWait)
    return { ...base, responsibility: "user", state: "waiting_for_user", canRetry: true, userAction: "unblock" };
  if (run.status === "succeeded" && !wait && !run.nativeFinalizationRetry && !livePiStoppedAcceptedCard)
    return issue.status === "blocked" && input.agentBlockerNeedsPerson
      ? { ...base, responsibility: "user", state: "waiting_for_user", canRetry: true, userAction: "unblock" } : base;
  const aiAuthRepaired = Boolean(input.aiAuthenticationRepaired && run.status === "failed" && isAiAuthenticationRepairable(run));
  const providerFailure = !aiAuthRepaired && (run.status === "failed" || run.status === "scheduled_retry")
    ? readProviderFailure(run.resultJson?.providerFailure) : null;
  if (providerFailure) base.providerFailure = providerFailure;
  if (["failed", "scheduled_retry"].includes(run.status) && run.errorCode === "workspace_validation_failed"
      && typeof run.error === "string" && run.error.trim()) base.workspaceFailure = { message: run.error };
  if (run.status === "failed" && run.resultJson?.savedCommitsNotRestored === true) base.workspaceFailure = { message: SAVED_COMMITS_NOT_RESTORED_MESSAGE };
  if (!aiAuthRepaired && run.status === "failed" && run.errorCode === "configuration_incomplete") {
    const unavailable = describeUnavailableCompanySecret(run.resultJson?.configurationIncomplete);
    if (unavailable) base.runtimeSecretFailure = unavailable;
  }
  if (run.status === "failed" && (run.errorCode === NATIVE_RUN_PAYLOAD_TOO_LARGE || isNativeRunPayloadTooLarge(run.error))) {
    base.configurationLimitFailure = describeNativeRunConfigurationLimit(run.error);
  }
  // A scheduled retry carries its setup_failed predecessor's cause; it has no error code of its own.
  const setupFailure = run.status === "failed" && run.errorCode === "setup_failed" ? readSetupCommandFailure(run.resultJson, run.error)
    : run.status === "scheduled_retry" ? readSetupCommandFailure(run.resultJson, null) : null;
  if (setupFailure) base.setupFailure = setupFailure;
  const userAction = !issue.assigneeAgentId ? "assign_agent" : input.approval || run.errorCode === "native_provider_approval_required" ? "approval"
    : !aiAuthRepaired && isAiAuthenticationBlocked(run) ? "reconnect"
      : run.errorCode === "native_provider_model_rejected" ? "choose_model"
      : [agent?.pauseReason, project?.pauseReason, company?.pauseReason].some(reason => reason === "budget" || reason === "budget_exceeded")
        ? "budget" : input.paused || project?.pausedAt || agent?.status === "paused" || company?.status === "paused" ? "resume" : null;
  if (userAction === "choose_model" && run.rejectedModel) {
    const correctable = issue.conversationAgentId === run.agentId && run.agentId === issue.assigneeAgentId &&
      run.nativeIssueId === issue.id && run.piChatModelRetrySource && isPiChatStartupModelRejection(run, "pi_rpc", run.piChatTerminalAttempt);
    const pending = correctable && retryWait?.sourceRunId === run.id && retryWait.executionWaitReason;
    // A person's message queued after the refusal waits its turn behind this Retry; it does not withdraw it.
    const holdsTurn = (candidate: ProjectionWait | undefined) => Boolean(candidate && !(candidate.queuedComment && !candidate.sourceRunId));
    if (pending) return { ...base, state: "working", retryWait: { reason: pending, message: taskRetryWaitMessage(pending) } };
    // This run's own recovery that completed has saved its work; any other recovery still holds the turn.
    // A restore hold that remains withdraws the offer in the restore-hold pass below.
    const recoveryHolds = Boolean(system) && !(system!.state === "complete" && system!.sourceRunId === run.id);
    const canRetryWithModel = correctable && !input.paused && !project?.pausedAt && agent?.status !== "paused" &&
      company?.status !== "paused" && !input.ownerStopRequired && !input.cleanupSettling && !input.question &&
      !input.freshContinuation && !run.nativeResumeAt && !recoveryHolds && !holdsTurn(wait) && !holdsTurn(retryWait)
      && input.modelRetryOwed === true;
    return { ...base, responsibility: "user", state: "waiting_for_user", userAction, rejectedModel: run.rejectedModel,
      ...(canRetryWithModel ? { canRetryWithModel: true } : {}) };
  }
  if (userAction) return { ...base, responsibility: "user", state: "waiting_for_user", userAction };
  // The previous controller cannot confirm its own stop. Name the one board
  // action instead of showing the fenced run as working (RC-47).
  if (input.ownerStopRequired) return { ...base, responsibility: "user", state: "waiting_for_user", userAction: "confirm_owner_stop" };
  if (run.status === "failed" && run.errorCode === CLAUDE_CODE_VERSION_FAILURE && run.agentId === issue.assigneeAgentId && !run.stoppedNextTry) {
    const blocked = input.claudeCodeRetryBlock;
    return { ...base, state: "failed", canRetry: !blocked,
      retryWait: { reason: CLAUDE_CODE_VERSION_FAILURE, message: blocked ?? describeClaudeCodeVersionFailure(run) } };
  }
  // The task's existing dependency UI owns this wait. Keep actual recovery and
  // Retry preparation failures authoritative; this does not change admission.
  if (!action && !retryWait?.preparationStatus && (isQueuedDependencyWait(run) || isSuppressedDispositionRepairRun(run))) return base;
  if (!action && !retryWait && isVerifiedPreDispatchTaskWaitRun(run)) return base;
  // A Stop holds the failed start or its automatic replacement. Only the assignee's task offers Retry.
  const stoppedContinuation = run.stoppedNextTry != null
    && run.agentId === issue.assigneeAgentId && (issue.status === "in_progress" || issue.status === "todo")
    && !wait && !retryWait && !action;
  // Intentional Stop is not an unsuccessful attempt unless it stranded a
  // person-accepted confirmation card (which has no draft to re-send). This is
  // presentation only; physical containment and pending cleanup keep their
  // execution-side gates, and no automatic replay runs. Legacy runs only qualify
  // when preparation settled without starting a process (`legacyUserStop`); a
  // started legacy process keeps its existing reconciliation presentation.
  const canOfferStoppedAcceptedCard = Boolean(run.strandedAcceptedConfirmation && run.agentId === issue.assigneeAgentId);
  // Fork: a reviewer's start waits as silently as a reviewer's stopped run does. The task's Retry is for its assignee.
  const stoppedReviewStart = !wait && !action && run.stoppedNextTry != null && run.agentId !== issue.assigneeAgentId;
  const legacyUserStop = !wait && !action && isAcknowledgedLegacyUserStop(run);
  const nativeUserStop = !wait && run.runtimeMode === "native" && run.companyId === issue.companyId && run.nativeIssueId === issue.id
      && isAcknowledgedNativeStop({ ...run, companyId: run.companyId, nativeIssueId: run.nativeIssueId });
  const legacyAcceptedCardStop = noBlockingWaitForAcceptedCard && !action && isAcknowledgedLegacyUserStop(run);
  const nativeAcceptedCardStop = noBlockingWaitForAcceptedCard && run.runtimeMode === "native"
      && run.companyId === issue.companyId && run.nativeIssueId === issue.id
      && isAcknowledgedNativeStop({ ...run, companyId: run.companyId, nativeIssueId: run.nativeIssueId });
  const nativeBeforeTurnUserStop = noBlockingWaitForAcceptedCard && run.runtimeMode === "native" && run.status === "cancelled"
      && run.companyId === issue.companyId && run.nativeIssueId === issue.id
      && run.resultJson?.cancelledByActorType === "user"
      && typeof run.resultJson?.cancelledByUserId === "string" && Boolean(run.resultJson.cancelledByUserId)
      && (run.nativeStopBeforeProviderTurn === true
        || (run.resultJson?.nativeCancellation as Record<string, unknown> | undefined)?.beforeProviderTurn === true)
      && hasAcknowledgedNativeRunStopRequest({ ...run, companyId: run.companyId, nativeIssueId: run.nativeIssueId });
  const livePiUserStop = livePiStoppedAcceptedCard;
  if (
    stoppedContinuation || stoppedReviewStart ||
    legacyUserStop ||
    nativeUserStop ||
    (canOfferStoppedAcceptedCard && (legacyAcceptedCardStop || nativeAcceptedCardStop || nativeBeforeTurnUserStop || livePiUserStop))
  ) {
    if (canOfferStoppedAcceptedCard) {
      const recoveryActive = Boolean(
        action && (system?.state === "running" || (system?.nextAttemptAt && system.nextAttemptAt > now)),
      );
      if (input.cleanupSettling || recoveryActive) return { ...base, state: "working", canRetry: false };
      const postedComment = run.stoppedRunPostedComment === true;
      const committedTool = run.stoppedRunCommittedToolAction === true;
      const mayHaveActed = livePiUserStop || (nativeAcceptedCardStop && run.startedAt != null);
      const message = postedComment && committedTool
        ? STOPPED_WITH_COMMENT_AND_TOOL_RETRY_MESSAGE
        : postedComment
          ? STOPPED_WITH_COMMENT_RETRY_MESSAGE
          : committedTool
            ? STOPPED_WITH_TOOL_ACTION_RETRY_MESSAGE
            : mayHaveActed
              ? LIVE_STOPPED_ACCEPTED_CONFIRMATION_RETRY_MESSAGE
              : STOPPED_ACCEPTED_CONFIRMATION_RETRY_MESSAGE;
      return {
        ...base,
        state: "failed",
        canRetry: true,
        retryWait: {
          reason: STOPPED_ACCEPTED_CONFIRMATION_RETRY_REASON,
          message,
        },
      };
    }
    if (stoppedContinuation) {
      const userId = run.stoppedNextTry?.userId;
      // What went wrong with the failed start is over with the Stop.
      const { providerFailure: _provider, workspaceFailure: _workspace, runtimeSecretFailure: _secret, configurationLimitFailure: _limit,
        setupFailure: _setup, ...quiet } = base;
      return { ...quiet, responsibility: "user", state: "waiting_for_user", canRetry: true,
        stoppedContinuation: { userId: typeof userId === "string" ? userId : null } };
    }
    return base;
  }
  // A queued-message Interrupt stops this run to deliver that exact message.
  // The stop is the user's intent and the message starts next, so show the
  // hand-off as working, not as a failed attempt.
  // Newer queued input can follow it, so match the recorded queue, not the latest wait.
  const interruptWait = input.interruptWait ?? wait;
  const interruptAt = Date.parse(interruptWait?.queuedInterruptRequestedAt ?? "");
  if (interruptWait && run.status === "cancelled" && run.resultJson?.queuedCommentInterruptQueueId === interruptWait.id
      && Number.isFinite(interruptAt) && now - interruptAt < QUEUED_INTERRUPT_HANDOFF_GRACE_MS
      && !(retryWait?.sourceRunId === run.id && retryWait.preparationStatus) && system?.state !== "exhausted")
    return { ...base, intentId: interruptWait.id, state: "working" };
  if (run.status === "queued" && input.predecessorCleanupRequired) {
    return {
      ...base,
      state: "failed",
      canRetry: false,
      retryWait: {
        reason: "previous_run_cleanup_required",
        message: "The previous run's cleanup did not finish automatically. Inspect or reconcile the previous run before this turn can start.",
      },
    };
  }
  // Fork: a message or Retry waits for the start the server owes after a crash.
  if (crashStartWaitShown(issue, run, [wait, retryWait], now)) return { ...base, state: "working", canRetry: false, observedRunStartOwed: true };
  const waiting = input.waitingContinuation;
  if (run.status === "queued" && waiting && !waiting.personRequested && run.agentId === issue.assigneeAgentId
      && now - waiting.queuedAt >= WAITING_CONTINUATION_MOVE_FORWARD_MS)
    return { ...base, state: "working", canRetry: true, retryAction: "move_forward" };
  if (["running", "queued"].includes(run.status)) return { ...base, state: "working" };
  // Paperclip is continuing the task by itself: no failed attempt and no Retry.
  if (retryWait?.sourceRunId === run.id && retryWait.executionWaitReason === "setup_workspace_settling")
    return { ...base, intentId: retryWait.id, state: "working", retryWait: { reason: retryWait.executionWaitReason,
      message: "Retry will start automatically when the previous setup finishes releasing the workspace." } };
  if (input.freshContinuation?.state === "continuing") {
    const pendingSince = input.freshContinuation.pendingSince;
    if (pendingSince !== undefined && !input.retryWait && run.agentId === issue.assigneeAgentId
        && now - pendingSince >= WAITING_CONTINUATION_MOVE_FORWARD_MS)
      return { ...base, state: "working", canRetry: true, retryAction: "move_forward" };
    return { ...base, state: "working", canRetry: false };
  }
  if (input.freshContinuation?.state === "scheduled" && input.freshContinuation.nextCheckAt > now)
    return { ...base, state: "retry_scheduled", nextRetryAt: new Date(input.freshContinuation.nextCheckAt).toISOString(), canRetry: false,
      ...(input.freshContinuation.backoff ? { retryScheduledReason: "hourly_backoff" } : {}) };
  if (!aiAuthRepaired && input.automaticDispositionAt !== undefined && ["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)
      && now - Math.max(input.automaticDispositionAt, run.finishedAt?.getTime() ?? 0) < AUTOMATIC_DISPOSITION_GRACE_MS)
    return { ...base, state: "working", canRetry: false };
  // The handoff grace is not a delivery owner for an unanswered chat message.
  if (run.status === "failed" && input.owedInput?.deliveryOwner !== false
      && (run.errorCode === NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE
        || NO_WORK_CONTINUATION_CAUSES.has(String(run.resultJson?.failureCause)))
      && run.resultJson?.continuationScheduling !== "refused" && run.finishedAt
      && now - run.finishedAt.getTime() < NO_WORK_CONTINUATION_HANDOFF_GRACE_MS)
    return { ...base, state: "working", canRetry: false };
  const deniedProject = deniedProjectId(issue, run);
  let projectAccess: TaskInterruptionPresentation["projectAccess"];
  if (deniedProject !== undefined) {
    // Permissions cannot repair a stale or unavailable workspace selection.
    if (input.workspaceSelectionAvailable === false) return { ...base, state: "failed" };
    const ready = input.projectAccessAllowed === true;
    const projectId = input.projectAccessProjectId === undefined ? deniedProject : input.projectAccessProjectId;
    projectAccess = { agentId: run.agentId!, projectId: projectId === issue.projectId ? projectId : null, ready };
    if (!ready) return { ...base, responsibility: "user", state: "waiting_for_user",
      userAction: "project_access", projectAccess };
  }
  const recoveryStep: TaskInterruptionPresentation["recoveryStep"] = !system ? undefined
    : system.phase === "verify_execution" ? "checking_previous_run"
      : system.phase === "preserve_files" ? "saving_previous_files" : "finishing_recovery";
  const activeObservation = action?.evidence.systemRecoveryActiveAt;
  const recoveryRunning = system?.state === "running" && typeof activeObservation === "number"
    && activeObservation > now - 45_000;
  const recoveryScheduled = Boolean(system?.nextAttemptAt && system.nextAttemptAt > now);
  const preparationDeadline = retryWait?.preparationRetryAt == null ? NaN : Number(retryWait.preparationRetryAt);
  // A pending Retry preparation is already a Retry; never offer another one.
  const preparationPending = retryWait?.sourceRunId === run.id && Boolean(retryWait.preparationStatus)
    && ["issued", "processing"].includes(retryWait.preparationStatus!) && Number.isFinite(preparationDeadline);
  if (retryWait?.sourceRunId === run.id && retryWait.preparationStatus) {
    const deadline = preparationDeadline;
    const pending = preparationPending;
    // Saved-work recovery gates a pending preparation, so it names the wait.
    // Failed or cancelled preparation stays authoritative.
    if (pending && !recoveryRunning && !recoveryScheduled)
      return { ...base, state: "retry_scheduled", nextRetryAt: new Date(deadline).toISOString() };
    if (!pending) return { ...base, state: "failed", canRetry: retryWait.preparationStatus !== "cancelled" };
  }
  // Fork: this wait can take hours, so the page says why, and when the next try is. A Retry or a message is a try at once.
  if (run.status === "scheduled_retry" && run.savedConversationWait && run.scheduledRetryAt && !system)
    return { ...base, state: "retry_scheduled", nextRetryAt: run.scheduledRetryAt.toISOString(), canRetry: true,
      retryWait: { reason: STORAGE_UNAVAILABLE_WAIT_RETRY_REASON, message: run.savedConversationWait } };
  if (run.status === "scheduled_retry" && run.scheduledRetryReason === ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON && !system)
    return { ...base, state: "working", canRetry: false, retryWait: { reason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
      message: environmentProviderWaitMessage(run.environmentProviderWaitName ?? null) } };
  if (run.status === "scheduled_retry" && resourceWaitRetryReasons().has(run.scheduledRetryReason ?? "") && !system)
    return { ...base, state: "working" };
  if (run.status === "scheduled_retry" && run.scheduledRetryReason === INTERRUPTED_PREPARATION_RETRY_REASON && !system
      && (!run.scheduledRetryAt || now - run.scheduledRetryAt.getTime() < NATIVE_RESUME_DISPATCH_GRACE_MS))
    return { ...base, state: "working" };
  // The native coordinator resumes this same run by itself. A manual Retry
  // would race it, so show the resume until it is due and briefly while its
  // dispatch runs. A resume that never ran falls through to one Retry.
  const nativeResumeAt = run.nativeResumeAt?.getTime();
  const retryAt = system?.nextAttemptAt ?? nativeResumeAt ?? run.scheduledRetryAt?.getTime();
  if (run.runtimeMode === "native" && run.errorCode === "native_governed_wait_settlement_pending") {
    const settling = recoveryRunning || Boolean(retryAt && now - retryAt < NATIVE_RESUME_DISPATCH_GRACE_MS);
    return { ...base, state: settling ? "working" : "failed", canRetry: false,
      retryWait: { reason: "governed_wait_settlement", message: settling
        ? "Your work is saved. Paperclip is finishing shutdown."
        : "Paperclip couldn’t confirm shutdown. Your work is saved; continuation is paused." } };
  }
  if (retryAt && retryAt > now) return { ...base, state: "retry_scheduled",
    nextRetryAt: new Date(retryAt).toISOString(), canRetry: !preparationPending && !nativeResumeAt && run.status !== "scheduled_retry",
    ...(system?.nextAttemptAt && recoveryStep ? { recoveryStep } : {}) };
  const dispatchDueAt = nativeResumeAt ?? (run.status === "scheduled_retry" ? run.scheduledRetryAt?.getTime() : undefined);
  if (dispatchDueAt && !system && now - dispatchDueAt < (!nativeResumeAt && CONTINUATION_REASONS.has(run.scheduledRetryReason ?? "")
    ? CONTINUATION_GRACE_MS : NATIVE_RESUME_DISPATCH_GRACE_MS))
    return { ...base, state: "working" };
  if (recoveryRunning) return { ...base, state: "working", ...(recoveryStep ? { recoveryStep } : {}) };
  const providerRecoveryAt = run.providerRecoveryAt?.getTime();
  if (!aiAuthRepaired && providerRecoveryAt !== undefined && run.status === "failed" && !input.recoveryHandedToPerson && system?.state !== "exhausted"
      && now - Math.max(providerRecoveryAt, run.finishedAt?.getTime() ?? 0, action?.updatedAt.getTime() ?? 0) < AUTOMATIC_DISPOSITION_GRACE_MS)
    return { ...base, state: "working", ...(recoveryStep ? { recoveryStep } : {}) };
  const dependencies = input.retryDependencies;
  if (retryWait?.sourceRunId === run.id && !retryWait.executionWaitReason && !retryWait.preparationStatus && dependencies?.count)
    return { ...base, intentId: retryWait.id, state: "working",
      retryWait: { reason: "dependency_blocked", message: dependencyRetryWaitMessage(dependencies) } };
  if (retryWait?.sourceRunId === run.id && retryWait.executionWaitReason === "process_identity_missing"
      && input.unidentifiedLaunchConfirmable)
    return { ...base, responsibility: "user", state: "waiting_for_user", canRetry: false, userAction: "confirm_run_stopped",
      retryWait: { reason: "process_identity_missing", message: UNIDENTIFIED_RUNNER_STOP_MESSAGE } };
  if (retryWait?.sourceRunId === run.id && retryWait.executionWaitReason) {
    const reason = Object.hasOwn(retryWaitMessages, retryWait.executionWaitReason) ? retryWait.executionWaitReason : "execution_recovery";
    // Keep the latest input receipt so message submission can settle independently.
    return { ...base, state: "failed",
      canRetry: heldRetryOffersRetry(reason, input.cleanupSettling), retryWait: { reason,
      message: retryWaitMessages[reason] ?? "Retry is waiting for execution checks. Your message is saved." } };
  }
  // An edit from another task can take this task's lock without starting a run
  // here. A comment deferred after our last success is waiting, not a failed turn.
  if (wait?.queuedComment && wait.otherTaskWait && !wait.executionWaitReason && !input.retryWait
      && run.status === "succeeded" && !run.nativeFinalizationRetry && system?.state !== "exhausted"
      && run.finishedAt && wait.requestedAt > run.finishedAt)
    return { ...base, state: "working", retryWait: wait.otherTaskWait === "busy"
      ? { reason: "another_task_running", message: "Your message is waiting for your agent to finish another task." }
      : { reason: "message_dispatch", message: "Your message is waiting to be delivered." } };
  const queuedDuringRun = Boolean(wait && run.status === "succeeded" && (["todo", "in_progress", "in_review"].includes(issue.status)
      || (issue.status === "blocked" && input.waitingOnOpenSubtasks && !wait.sourceRunId && wait.queuedComment)) && run.finishedAt && wait.requestedAt.getTime() <= run.finishedAt.getTime()
    && now - run.finishedAt.getTime() < QUEUED_INPUT_DISPATCH_GRACE_MS);
  if (wait && (wait.requestedAt.getTime() > now - 10_000 || queuedDuringRun) && system?.state !== "exhausted")
    return { ...base, state: "working" };
  if (run.errorCode === NATIVE_SESSION_CLEANUP_QUARANTINED) {
    // The provider turn completed and its work is saved; only shutdown of the
    // old session is unproven, and that settles by itself. A task that waits on
    // its blockers shows that wait, not a failed attempt. Without such a wait a
    // missing task disposition stays visible.
    if (run.completedTurnCleanup && input.waitingOnBlockers) return base;
    // Waiting is honest only while something settles the gate. Otherwise
    // Retry proves the old session stopped and continues from saved work.
    if (!input.cleanupSettling) return { ...base, state: "failed", canRetry: true };
    return { ...base, state: "failed", canRetry: false,
      retryWait: { reason: "cleanup_quarantined", message: NATIVE_CLEANUP_SETTLING_MESSAGE } };
  }
  if (run.status === "failed" && isProviderQuotaActionRequired(run, new Date(now)))
    return { ...base, responsibility: "user", state: "waiting_for_user", userAction: "provider_billing", canRetry: true };
  if (!aiAuthRepaired && run.status === "failed" && isAiAuthenticationActionRequired(run))
    return { ...base, responsibility: "user", state: "waiting_for_user", userAction: "reconnect", canRetry: true };
  // A /swarm the swarm route refused for a reason the person must change (the
  // model, a planning run, extra tool servers): Retry would meet the same
  // refusal, so the plain message says what to do and no Retry is offered.
  if (run.status === "failed" && run.errorCode === ANTIGRAVITY_SWARM_UNAVAILABLE
      && providerFailure?.provider === "antigravity" && providerFailure.retryability === "requires_action")
    return { ...base, state: "failed", canRetry: false };
  if (run.status === "failed" && run.agentId === issue.assigneeAgentId
      && (run.errorCode === "missing_low_trust_boundary_scope"
        || (run.errorCode === "setup_failed" && run.error === MISSING_LOW_TRUST_BOUNDARY_SCOPE_DETAIL))) {
    return {
      ...base, state: "failed", canRetry: true,
      retryWait: {
        reason: "missing_low_trust_boundary_scope",
        message: "This agent uses low-trust review without a project or task boundary. Set a boundary or switch it to Standard in agent settings, then retry.",
      },
    };
  }
  if (aiAuthRepaired && !hasUnfinishedRepairedAiRecovery({
    runResultJson: run.resultJson,
    systemState: system?.state,
    restoreHoldCandidate: input.restoreHoldCandidate,
    hasUnreconciledExecutionHold: input.hasUnreconciledExecutionHold,
    settledDeliveryLeftTaskBlocked:
      Boolean(input.settledDeliveryLeftTaskBlocked)
      || (issue.status === "blocked" && Boolean(issue.unblockDescriptor)),
    actionEvidence: action?.evidence,
  })) return base;
  if (issue.status === "blocked" && !issue.conversationAgentId && run.status === "failed" && run.runtimeMode === "native" &&
      run.nativeIssueId === issue.id && run.agentId === issue.assigneeAgentId &&
      run.resultJson?.finalizationReasonCode === PROVIDER_POLICY_REFUSAL && isPiPolicyRefusal(providerFailure)) {
    return { ...base, state: "failed", canRetry: false };
  }
  return { ...base, state: "failed", canRetry: true, ...(projectAccess ? { projectAccess } : {}) };
}

/** Tasks whose cleanup-gated run still has a live owner settling the gate: a
 * remote environment not yet released (its termination receipt retires the
 * gate), or a scheduled close in this process. An operator-required gate or a
 * gate lost with a restarted process has no owner. */
async function quarantineCleanupSettling(db: Db, companyId: string,
  entries: Array<{ issueId: string; run: { id: string; nativeIssueId?: string | null } }>): Promise<Set<string>> {
  const settling = new Set<string>();
  if (!entries.length) return settling;
  const unreleased = new Set((await db.select({ runId: environmentLeases.heartbeatRunId }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, companyId), inArray(environmentLeases.heartbeatRunId, entries.map(entry => entry.run.id)),
    isNull(environmentLeases.releasedAt), sql`${environmentLeases.provider} is distinct from 'local'`,
  ))).map(row => row.runId));
  for (const { issueId, run } of entries) {
    if (unreleased.has(run.id) || nativeSessionCleanupBlock({ companyId, issueId: run.nativeIssueId ?? issueId }) === "pending")
      settling.add(issueId);
  }
  return settling;
}

async function loadInterruptionWave2(params: {
  db: Db;
  companyId: string;
  recoveryRunPairs: ReadonlyArray<{ issueId: string; runId: string }>;
  restoreHoldIssueIds: readonly string[];
  unfinishedPairs: ReadonlyArray<{ issueId: string; runId: string }>;
  queuedContinuationPairs: ReadonlyArray<{ issueId: string; runId: string }>;
  startingIssueIdsWithoutRun: readonly string[];
  admissionReasonSql: SQL<string | null>;
  resumeCandidates: Array<{ id: string; nativeResumeAt: Date | null }>;
  interruptQueueIds: readonly string[];
  wakeIssue: SQL<string>;
  queuedInterruptRequestedAt: SQL<string | null>;
  queuedContinuationIds: readonly string[];
  decisionWaits: Array<{
    id: string;
    issueId: string;
    requestedByActorId: string | null;
    sourceRunId: string | null;
    answeredCardId: string | null;
    executionWaitReason: string | null;
  }>;
  retryIssueIds: readonly string[];
  settledIssueIds: readonly string[];
  parentIds: readonly string[];
  deniedIssues: ReadonlyArray<{ id: string; assigneeAgentId: string | null }>;
  cleanupEntries: Array<{ issueId: string; run: { id: string; nativeIssueId?: string | null } }>;
  launchWaits: Array<{
    issueId: string;
    run: Pick<typeof heartbeatRuns.$inferSelect,
      "id" | "companyId" | "runtimeMode" | "status" | "finishedAt" | "processPid" | "processGroupId">;
  }>;
  aiAuthFailedCandidates: ReadonlyArray<{ issueId: string; runId: string }>;
  claudeVersionCandidates: ReadonlyArray<{
    issueId: string;
    run: {
      status: string;
      errorCode: string | null;
      error: string | null;
      resultJson: unknown;
      agentId: string | null;
      claudeExecutionPolicy: unknown;
    };
  }>;
}) {
  const { db, companyId } = params;
  const recoveryRowsPromise =
    params.recoveryRunPairs.length
    || params.restoreHoldIssueIds.length
    || params.unfinishedPairs.length
    || params.queuedContinuationPairs.length
      ? loadBatchedRecoveryActions(db, companyId, {
          runPairs: params.recoveryRunPairs,
          restoreHoldIssueIds: params.restoreHoldIssueIds,
          unfinishedPairs: params.unfinishedPairs,
          queuedContinuationPairs: params.queuedContinuationPairs,
        })
      : Promise.resolve([]);
  const admissionWaitsPromise = loadAdmissionWaits(
    db,
    companyId,
    params.startingIssueIdsWithoutRun,
    params.wakeIssue,
    params.admissionReasonSql,
  );
  const resumeAdmissionPromise = filterAdmittedNativeResumes({
    db,
    companyId,
    resumeCandidates: params.resumeCandidates,
    awaitsExactRemoteResume,
  });
  const interruptWaitsPromise = loadInterruptWaits(
    db,
    companyId,
    params.interruptQueueIds,
    params.wakeIssue,
    params.queuedInterruptRequestedAt,
  );
  const personRequestedRunIdsPromise = loadPersonRequestedRunIds(db, companyId, params.queuedContinuationIds);
  const decisionWaitsPromise = clearUnheldDecisionWaits(db, companyId, params.decisionWaits);
  const retryDependencyMapPromise = loadRetryDependencyMap(db, companyId, params.retryIssueIds);
  const waitingOnBlockersPromise = loadWaitingOnBlockers(db, companyId, params.settledIssueIds);
  const waitingOnOpenSubtasksPromise = loadWaitingOnOpenSubtasks(db, companyId, params.parentIds);
  const deniedAccessPromise = loadDeniedProjectAccess(db, companyId, params.deniedIssues);
  const cleanupSettlingPromise = quarantineCleanupSettling(db, companyId, params.cleanupEntries);
  const launchRefusalsPromise = params.launchWaits.length
    ? unidentifiedLocalLaunchRefusals(db, params.launchWaits.map(entry => entry.run))
    : Promise.resolve(new Map<string, { code: string; message: string } | "already_stopped" | null>());
  const repairedAiAuthRunKeysPromise = loadRepairedAiAuthRunKeys(db, companyId, params.aiAuthFailedCandidates);
  const claudeVersionBlocksPromise = params.claudeVersionCandidates.length
    ? claudeCodeRetryBlocks(db, companyId, params.claudeVersionCandidates)
    : Promise.resolve(new Map<string, string>());

  await Promise.all([
    recoveryRowsPromise,
    admissionWaitsPromise,
    resumeAdmissionPromise,
    interruptWaitsPromise,
    personRequestedRunIdsPromise,
    decisionWaitsPromise,
    retryDependencyMapPromise,
    waitingOnBlockersPromise,
    waitingOnOpenSubtasksPromise,
    deniedAccessPromise,
    cleanupSettlingPromise,
    launchRefusalsPromise,
    repairedAiAuthRunKeysPromise,
    claudeVersionBlocksPromise,
  ]);

  const { requirements, currentAccess } = await deniedAccessPromise;
  return {
    recoveryRows: await recoveryRowsPromise,
    admissionWaits: await admissionWaitsPromise,
    interruptWaits: await interruptWaitsPromise,
    personRequestedRunIds: await personRequestedRunIdsPromise,
    retryDependencyMap: await retryDependencyMapPromise,
    waitingOnBlockers: await waitingOnBlockersPromise,
    waitingOnOpenSubtasks: await waitingOnOpenSubtasksPromise,
    requirements,
    currentAccess,
    cleanupSettling: await cleanupSettlingPromise,
    launchRefusals: await launchRefusalsPromise,
    repairedAiAuth: await repairedAiAuthRunKeysPromise,
    claudeVersionBlocks: await claudeVersionBlocksPromise,
  };
}

/** The pause inputs of one projection; `lift` projects them as not paused. A
 * budget stop keeps its pause reason, so it still waits on a person. */
function pauseInputs(agent: ProjectionState["agent"], company: ProjectionState["company"], paused: boolean, lift: boolean):
  Pick<ProjectionState, "agent" | "company" | "paused"> {
  if (!lift) return { agent, company, paused };
  return { agent: agent?.status === "paused" ? { ...agent, status: "idle" } : agent,
    company: company?.status === "paused" ? { ...company, status: "active" } : company, paused: false };
}

type FailureDisclosure = {
  issueId: string;
  id: string;
  providerFailureRunId: string;
  setupFailureRunId: string;
  providerFailure: TaskInterruptionPresentation["providerFailure"];
  workspaceFailure: TaskInterruptionPresentation["workspaceFailure"];
  setupFailure: TaskInterruptionPresentation["setupFailure"];
};

type RedactionOutcome =
  | {
      ok: true;
      redacted: Array<{
        providerFailure?: TaskInterruptionPresentation["providerFailure"];
        workspaceFailure?: TaskInterruptionPresentation["workspaceFailure"];
        setupFailure?: TaskInterruptionPresentation["setupFailure"];
      }>;
      settings: { censorUsernameInLogs: boolean };
    }
  | { ok: false };

function applyRedactedFailureDisclosures(
  result: Map<string, TaskInterruptionPresentation | null>,
  disclosures: readonly FailureDisclosure[],
  redactionOutcome: RedactionOutcome | null,
) {
  if (!redactionOutcome || !disclosures.length) return;
  if (!redactionOutcome.ok) {
    for (const { issueId } of disclosures) {
      const presentation = result.get(issueId);
      if (!presentation) continue;
      delete presentation.providerFailure;
      delete presentation.workspaceFailure;
      delete presentation.setupFailure;
    }
    return;
  }
  const { redacted, settings } = redactionOutcome;
  const safe = disclosures.map((_, index) => ({
    providerFailure: redacted[3 * index]?.providerFailure,
    workspaceFailure: redacted[3 * index + 1]?.workspaceFailure,
    setupFailure: redacted[3 * index + 2]?.setupFailure,
  }));
  const safeMessage = (value: unknown) => typeof value === "string"
    ? [...redactCurrentUserText(value, { enabled: settings.censorUsernameInLogs })].slice(0, 4000).join("") : "";
  disclosures.forEach(({ issueId }, index) => {
    const presentation = result.get(issueId);
    if (!presentation) return;
    if (presentation.providerFailure) {
      const value = safe[index]?.providerFailure;
      const failure = readProviderFailure({ ...value, message: safeMessage(value?.message) });
      if (failure) presentation.providerFailure = failure;
      else delete presentation.providerFailure;
    }
    if (presentation.workspaceFailure) {
      const message = safeMessage(safe[index]?.workspaceFailure?.message);
      if (message.trim()) presentation.workspaceFailure = { message };
      else delete presentation.workspaceFailure;
    }
    if (presentation.setupFailure) {
      const value = safe[index]?.setupFailure;
      const whole = (text: unknown) => typeof text === "string"
        ? redactCurrentUserText(text, { enabled: settings.censorUsernameInLogs }) : "";
      const command = whole(value?.command), message = whole(value?.message);
      const failure = value && command.trim() && message.trim()
        ? boundSetupCommandFailure({ ...value, command, output: value.output == null ? null : whole(value.output) || null, message })
        : null;
      if (failure) presentation.setupFailure = failure;
      else delete presentation.setupFailure;
    }
  });
}

async function emitTaskInterruptionFailures(params: {
  db: Db;
  companyId: string;
  activeIssues: readonly ProjectionIssue[];
  result: ReadonlyMap<string, TaskInterruptionPresentation | null>;
  runMap: ReadonlyMap<string, ProjectionRun>;
  actionMap: ReadonlyMap<string, Pick<typeof issueRecoveryActions.$inferSelect, "updatedAt" | "evidence">>;
  waitMap: ReadonlyMap<string, ProjectionWait>;
  retryWaitMap: ReadonlyMap<string, ProjectionWait>;
  agentMap: ReadonlyMap<string, { adapterType: string }>;
  now: number;
  liftPause?: boolean;
}) {
  const { db, companyId, activeIssues, result, runMap, actionMap, waitMap, retryWaitMap, agentMap, now } = params;
  // A read-only report of what a pause hides reports no failure.
  if (params.liftPause) return;
  const sentryFailures = activeIssues.flatMap(issue => {
    const presentation = result.get(issue.id);
    const facts = { run: runMap.get(issue.id), action: actionMap.get(issue.id), wait: waitMap.get(issue.id),
      retryWait: retryWaitMap.get(issue.id) };
    const run = facts.run;
    const runStatus = HEARTBEAT_RUN_STATUSES.find(status => status === run?.status);
    const changedAt = taskInterruptionChangedAt(facts);
    if (presentation?.responsibility === "system" && presentation.state === "failed" && run && run.agentId && runStatus
        && presentation.retryWait?.reason !== STOPPED_ACCEPTED_CONFIRMATION_RETRY_REASON
        && (changedAt === null || changedAt > now - TASK_INTERRUPTION_REPORT_WINDOW_MS)) {
      return [{ issueId: issue.id, run, runStatus, intentId: presentation.intentId }];
    }
    return [];
  });
  if (!sentryFailures.length) return;
  const missingAgentIds = [...new Set(sentryFailures.flatMap(({ run }) =>
    run.agentId && !agentMap.has(run.agentId) ? [run.agentId] : []))];
  const extraAdapters = missingAgentIds.length
    ? new Map((await db.select({ id: agents.id, adapterType: agents.adapterType }).from(agents)
        .where(and(eq(agents.companyId, companyId), inArray(agents.id, missingAgentIds)))).map(row => [row.id, row.adapterType]))
    : null;
  for (const { issueId, run, runStatus, intentId } of sentryFailures) {
    captureTaskInterruptionFailure({ companyId, taskId: issueId, agentId: run.agentId!,
      runId: run.id, runStatus, intentId, runErrorCode: run.errorCode ?? null,
      agentAdapter: agentMap.get(run.agentId!)?.adapterType ?? extraAdapters?.get(run.agentId!) ?? "unknown" });
  }
}
/** A scheduled retry has no outcome yet, so its provider failure is read from
 * the predecessor it retries: the countdown keeps its reason.
 * Batch list reads rather than doing seven queries per row. Keep run logs and
 * large result bodies out of this projection. */
export async function taskInterruptionPresentations(
  db: Db,
  companyId: string,
  input: ProjectionIssue[],
  options?: {
    observePhase?: ObservedSubphaseRunner<IssueListInterruptionSubphase>;
    /** Project each task as if its company, its agent and its task tree were
     * not paused (a paused project and a budget stop still count). Only for
     * read-only reports of what a pause hides: it reports no failure. */
    liftPause?: boolean;
    /** Fork: false leaves out the words about a wait. The sweep reads its facts so, because the words ask the sweep. */
    setupWaits?: boolean;
  },
) {
  const selected = input.filter(issue => issue.companyId === companyId);
  const result = new Map<string, TaskInterruptionPresentation | null>();
  if (!selected.length) return result;
  const observe = <T>(
    phase: IssueListInterruptionSubphase,
    read: () => Promise<T>,
    attributes?: ObservedPhaseAttributes,
  ): Promise<T> => (options?.observePhase ? options.observePhase(phase, read, attributes) : read());
  const ids = selected.map(issue => issue.id);
  const selectedById = new Map(selected.map(issue => [issue.id, issue]));
  const isTerminalIssue = (issue: ProjectionIssue) => issue.status === "done" || issue.status === "cancelled";
  const activeIssues = selected.filter(issue => !isTerminalIssue(issue));
  const activeIds = activeIssues.map(issue => issue.id);
  const terminalIssueIds = new Set(selected.filter(isTerminalIssue).map(issue => issue.id));
  const blockedIssueIds = new Set(activeIssues.filter(issue => issue.status === "blocked").map(issue => issue.id));
  const wakeIssue = sql<string>`${agentWakeupRequests.payload}->>'issueId'`;
  const isRetryWait = sql<boolean>`coalesce(jsonb_typeof(${agentWakeupRequests.payload}#>'{taskRetry,sourceRunId}') = 'string', false)`;
  const agentIds = [...new Set(activeIssues.flatMap(issue => issue.assigneeAgentId ? [issue.assigneeAgentId] : []))];
  const projectIds = [...new Set(activeIssues.flatMap(issue => issue.projectId ? [issue.projectId] : []))];
  const [runs, waits, activeContext] = await Promise.all([
    observe(
      "wave1_runs",
      () => loadLatestInterruptionRuns(db, companyId, ids, { terminalIssueIds, blockedIssueIds }),
      { "paperclip.issue_list.issue_count": ids.length },
    ),
    observe("wave1_waits", () => db.selectDistinctOn([wakeIssue, isRetryWait], { issueId: wakeIssue, id: agentWakeupRequests.id, requestedAt: agentWakeupRequests.requestedAt,
      requestedByActorId: agentWakeupRequests.requestedByActorId,
      sourceRunId: boundedJsonString(sql`${agentWakeupRequests.payload}#>'{taskRetry,sourceRunId}'`, 160),
      answeredCardId: canonicalExecutionUuid(sql`case when ${agentWakeupRequests.payload}->>'mutation' = 'interaction'
        and coalesce(${agentWakeupRequests.payload}->>'externalChatContinuation', '') <> 'true' then ${agentWakeupRequests.payload}->>'interactionId' end`),
      executionWaitReason: boundedJsonString(sql`to_jsonb(${unpricedUsageWait(sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}'`,
        sql`${agentWakeupRequests.payload}#>>'{executionWait,message}'`)})`, 80),
      preparationStatus: chatActions.status, preparationRetryAt: chatActionDeadline("failed_run_retry"),
      preparationUpdatedAt: chatActions.updatedAt,
      // Release clears execution_run_id and stamps updated_at before the deferred
      // queue drains. Give that handoff the same grace as input queued during a run.
      otherTaskWait: sql<ProjectionWait["otherTaskWait"]>`(
        select case
          when r.status in ('queued', 'running') then 'busy'
          when coalesce(r.finished_at, i.updated_at) >= ${agentWakeupRequests.requestedAt}
            and coalesce(r.finished_at, i.updated_at) > now() - ${QUEUED_INPUT_DISPATCH_GRACE_MS} * interval '1 millisecond'
            then 'dispatch'
        end
        from ${issues} i left join ${heartbeatRuns} r on r.id = i.execution_run_id and r.company_id = i.company_id
        where ${agentWakeupRequests.reason} = 'issue_execution_deferred' and ${agentWakeupRequests.runId} is null
          and i.company_id = ${agentWakeupRequests.companyId} and i.id = ${canonicalExecutionUuid(wakeIssue)}
          and i.assignee_agent_id = ${agentWakeupRequests.agentId} and i.status = 'in_progress'
          and (i.execution_run_id is null or (r.agent_id = i.assignee_agent_id
            and coalesce(r.native_issue_id, r.issue_id, ${canonicalExecutionUuid(sql`r.context_snapshot->>'issueId'`)}) <> i.id))
      )`,
      queuedComment: sql<boolean>`coalesce(jsonb_typeof(${agentWakeupRequests.payload}->'commentId') = 'string'
        or jsonb_array_length(case when jsonb_typeof(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}') = 'array'
          then ${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' end) > 0, false)` })
      .from(agentWakeupRequests).leftJoin(chatActions, and(eq(chatActions.companyId, agentWakeupRequests.companyId),
        eq(chatActions.id, canonicalExecutionUuid(sql`${agentWakeupRequests.payload}#>>'{taskRetry,chatActionId}'`)),
        sql`${chatActions.kind} = 'failed_run_retry'`, sql`${chatActions.payload}->>'taskRetryIntentId' = ${agentWakeupRequests.id}::text`,
        sql`${chatActions.payload}->>'issueId' = ${wakeIssue}`,
        sql`${chatActions.payload}->>'agentId' = ${agentWakeupRequests.agentId}::text`,
        sql`${chatActions.payload}->>'failedRunId' = ${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}'`,
        sql`${chatActions.status} in ('issued', 'processing', 'failed', 'cancelled')`))
      .where(and(eq(agentWakeupRequests.companyId, companyId), inArray(wakeIssue, ids),
        sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`,
        // Pre-dispatch handback saves input for the next run; it does not request one. Fork: nor does an answer that is held.
        sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`, notStopHeldAnswer,
        sql`${agentWakeupRequests.requestedByActorType} = 'user'`))
      .orderBy(wakeIssue, isRetryWait, desc(agentWakeupRequests.requestedAt), desc(agentWakeupRequests.id))),
    observe("wave1_gates", () => loadActiveInterruptionContextAndGates(db, companyId, { activeIds, agentIds, projectIds })),
  ]);
  const agentRows = activeContext.agentRows;
  const projectRows = activeContext.projectRows;
  const companyRow = activeContext.company ?? undefined;
  const byIssue = <T extends { issueId: string }>(rows: T[]) => new Map(rows.map(row => [row.issueId, row]));
  const runMap = byIssue(runs), waitMap = new Map<string, typeof waits[number]>();
  const activeRuns = runs.filter(run => !terminalIssueIds.has(run.issueId));
  const runIds = activeRuns.map(run => run.id);
  const recoveringRunIds = activeRuns.flatMap(run => run.providerRecoveryAt ? [run.id] : []);
  const queuedContinuationRuns = activeRuns.filter(run => run.status === "queued" && run.createdAt
    && run.createdAt.getTime() <= Date.now() - WAITING_CONTINUATION_MOVE_FORWARD_MS);
  const queuedContinuationIds = queuedContinuationRuns.map(run => run.id);
  const queuedContinuationIdSet = new Set(queuedContinuationIds);
  const unfinished = activeRuns.flatMap(run => {
    const issue = selectedById.get(run.issueId);
    if (!issue || !run.agentId) return [];
    if (!["failed", "timed_out", "interrupted", "cancelled"].includes(run.status)) return [];
    return [{ issueId: run.issueId, id: run.id, agentId: run.agentId, finishedAt: run.finishedAt, assigneeAgentId: issue.assigneeAgentId }];
  });
  const interruptQueueId = (run: typeof runs[number]) => {
    const id = run.status === "cancelled" ? run.resultJson?.queuedCommentInterruptQueueId : null;
    return typeof id === "string" && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id) ? id : null;
  };
  const interruptQueueIds = activeRuns.flatMap(run => interruptQueueId(run) ?? []);
  const agentBlockerHandoffRunIds = new Set(
    activeRuns.flatMap(run => run.agentBlockerHandoff ? [run.id] : []),
  );
  const currentWaits = waits.filter(wait => !wait.sourceRunId || wait.sourceRunId === runMap.get(wait.issueId)?.id);
  const activeCurrentWaits = currentWaits.filter(wait => !terminalIssueIds.has(wait.issueId));
  const currentWaitIssueIds = new Set(activeCurrentWaits.map(wait => wait.issueId));
  const queuedCommentIssueIds = new Set(activeCurrentWaits.filter(wait => wait.queuedComment).map(wait => wait.issueId));
  const decisionWaits = activeCurrentWaits.filter(wait => wait.executionWaitReason === "decision_pending");
  const retryWaitMap = byIssue(activeCurrentWaits.filter(wait => wait.sourceRunId));
  const retryIssueIds = [...retryWaitMap.keys()];
  const settledIssueIds = activeRuns.filter(run => run.completedTurnCleanup).map(run => run.issueId);
  const parentIds = activeIssues.filter(issue => issue.status === "blocked" && runMap.get(issue.id)?.status === "succeeded"
    && queuedCommentIssueIds.has(issue.id)).map(issue => issue.id);
  const deniedIssues = activeIssues.filter(issue => issue.assigneeAgentId &&
    (deniedProjectId(issue, runMap.get(issue.id)) !== undefined || runMap.get(issue.id)?.errorCode === "low_trust_boundary_mismatch"));
  const resumeCandidates = activeRuns.filter(run => run.nativeResumeAt);
  const cleanupEntries = activeRuns.flatMap(run => run.errorCode === NATIVE_SESSION_CLEANUP_QUARANTINED ? [{ issueId: run.issueId, run }] : []);
  const recoveryRuns = activeRuns.filter(run => {
    const issue = selectedById.get(run.issueId);
    if (!issue) return false;
    if (run.status === "running") return false;
    if (run.status === "queued" && !queuedContinuationIdSet.has(run.id)) return false;
    if (run.status === "succeeded" && run.nativeFinalizationRetryPending) return false;
    if (run.status === "succeeded" && !currentWaitIssueIds.has(run.issueId)
        && !run.nativeFinalizationRetry && !(issue.status === "blocked" && run.agentBlockerHandoff)) return false;
    return true;
  });
  const recoveryRunPairs = recoveryRuns.map(run => ({ issueId: run.issueId, runId: run.id }));
  const restoreHoldIssueIds = [...new Set(recoveryRuns.map(run => run.issueId))];
  const unfinishedPairs = unfinished.map(run => ({ issueId: run.issueId, runId: run.id }));
  const queuedContinuationPairs = queuedContinuationRuns.map(run => ({ issueId: run.issueId, runId: run.id }));
  const startingIssueIdsWithoutRun = [...new Set(
    activeIssues.filter(issue => issue.status === "todo" && issue.assigneeAgentId && !runMap.has(issue.id)).map(issue => issue.id),
  )];
  const approvalsSet = new Set(activeContext.approvalIssueIds);
  const questions = new Set(activeContext.questionIssueIds);
  const launchWaits = [...retryWaitMap].flatMap(([issueId, wait]) => {
    const run = runMap.get(issueId);
    return run && run.companyId && run.runtimeMode && wait.sourceRunId === run.id && wait.executionWaitReason === "process_identity_missing"
      ? [{ issueId, run: { id: run.id, companyId: run.companyId, runtimeMode: run.runtimeMode, status: run.status,
          finishedAt: run.finishedAt, processPid: run.processPid, processGroupId: run.processGroupId } }] : [];
  });
  const aiAuthFailedCandidates = activeRuns.flatMap(run =>
    run.status === "failed" && isAiAuthenticationRepairable(run) ? [{ issueId: run.issueId, runId: run.id }] : [],
  );
  const claudeVersionCandidates = activeRuns.flatMap(run => {
    const issue = selectedById.get(run.issueId);
    return run.status === "failed" && run.errorCode === CLAUDE_CODE_VERSION_FAILURE && issue && run.agentId === issue.assigneeAgentId
      ? [{ issueId: run.issueId, run }] : [];
  });

  const {
    recoveryRows,
    admissionWaits,
    interruptWaits,
    personRequestedRunIds,
    retryDependencyMap,
    waitingOnBlockers,
    waitingOnOpenSubtasks,
    requirements,
    currentAccess,
    cleanupSettling,
    launchRefusals,
    repairedAiAuth,
    claudeVersionBlocks,
  } = await observe(
    "wave2",
    () => loadInterruptionWave2({
      db,
      companyId,
      recoveryRunPairs,
      restoreHoldIssueIds,
      unfinishedPairs,
      queuedContinuationPairs,
      startingIssueIdsWithoutRun,
      admissionReasonSql: unpricedUsageWait(sql`${agentWakeupRequests.reason}`, sql`${agentWakeupRequests.error}`),
      resumeCandidates,
      interruptQueueIds,
      wakeIssue,
      queuedInterruptRequestedAt: boundedJsonString(sql`${agentWakeupRequests.payload}#>'{queuedCommentInterrupt,requestedAt}'`, 40),
      queuedContinuationIds,
      decisionWaits,
      retryIssueIds,
      settledIssueIds,
      parentIds,
      deniedIssues,
      cleanupEntries,
      launchWaits,
      aiAuthFailedCandidates,
      claudeVersionCandidates,
    }),
    { "paperclip.issue_list.issue_count": restoreHoldIssueIds.length },
  );

  const retryWaitSourceRunByIssue = new Map(
    [...retryWaitMap].map(([issueId, wait]) => [issueId, wait.sourceRunId]),
  );
  const {
    actionMap,
    freshRows,
    dispositionRows,
    handedToPerson,
    waitingContinuationRunIds,
    ownerStopRequired,
    continuationCandidateRuns,
    restoreHoldCandidateIssueIds,
    unreconciledHoldRunKeys,
  } = deriveRecoveryActionViews({
    recoveryRows,
    runIds,
    recoveringRunIds,
    queuedContinuationIds,
    unfinishedRuns: unfinished,
    approvalsSet,
    questionsSet: questions,
    retryWaitSourceRunByIssue,
  });
  const needsFreshModule = freshRows.some(row => row.delivery === "pending")
    || continuationCandidateRuns.length > 0
    || dispositionRows.length > 0;
  const freshMod = needsFreshModule ? await import("./fresh-continuation-fallback.js") : null;
  const awaitingSystemContinuation = continuationCandidateRuns.length && freshMod
    ? await observe(
        "fresh_continuation",
        () => freshMod.runsAwaitingSystemContinuation(
          db,
          companyId,
          continuationCandidateRuns.map(run => run.issueId),
          continuationCandidateRuns.map(run => run.id),
        ),
        { "paperclip.issue_list.issue_count": continuationCandidateRuns.length },
      )
    : new Set<string>();

  const interruptWaitById = new Map(interruptWaits.map(wait => [wait.id, wait]));
  const pendingSchema = freshRows.some(row => row.delivery === "pending") ? (freshMod?.FRESH_CONTINUATION_SCHEMA ?? null) : null;
  const freshRowsByKey = new Map<string, typeof freshRows>();
  for (const row of freshRows) {
    const key = `${row.issueId}:${row.runId}`;
    const list = freshRowsByKey.get(key);
    if (list) list.push(row);
    else freshRowsByKey.set(key, [row]);
  }
  const freshContinuationFor = (issueId: string, run: ProjectionRun | undefined): ProjectionState["freshContinuation"] => {
    if (!run) return undefined;
    const runId = run.id;
    const rows = freshRowsByKey.get(`${issueId}:${runId}`) ?? [];
    // Only the primary record (it carries `freshContinuation`) says whether a
    // continuation is still on its way; holds coalesced into it never do.
    if (rows.some(row => row.recorded && ["not_requested", "pending"].includes(row.delivery ?? ""))) {
      const pendingSince = Math.max(...rows.filter(row => row.recorded && row.delivery === "pending" && row.status === "resolved"
        && row.schema === pendingSchema && row.reconciledRunId === runId).map(row => Date.parse(row.recordedAt ?? "")));
      return Number.isFinite(pendingSince) ? { state: "continuing", pendingSince } : { state: "continuing" };
    }
    // A sibling can still be checking the restore after its stop wait passed to the board.
    // That check (or eligibility for it) isn't a scheduled turn. Keep real deliveries above
    // and backoff below; let the normal Retry and restore-hold checks decide the offer.
    const action = actionMap.get(issueId);
    if (action?.boardHold && (run.status === "failed" || run.status === "timed_out") && !run.resultJson?.personStopped
        && !run.resultJson?.pauseStop && !rows.some(row => row.checkKind === "backoff")) {
      const recovery = readSystemRecovery(action.evidence);
      if (recovery?.sourceRunId === runId && recovery.state === "exhausted" && !recovery.freshAttemptRunId
          && recovery.failure?.retryClass === "user_action_required" && recovery.failure.cause?.label === "saved_stop_pending")
        return undefined;
    }
    const [next] = rows.filter(row => ["exact_recovery_pending", "backoff"].includes(row.checkKind ?? "") && row.nextCheckAt)
      .sort((a, b) => Number(a.nextCheckAt) - Number(b.nextCheckAt));
    const scheduled = next ? Number(next.nextCheckAt) : undefined;
    if (awaitingSystemContinuation.has(`${issueId}:${runId}`) && retryWaitMap.get(issueId)?.sourceRunId !== runId)
      return { state: "continuing" };
    return scheduled ? { state: "scheduled", nextCheckAt: scheduled, ...(next?.checkKind === "backoff" && !rows.some(row => row.checkKind === "exact_recovery_pending" && row.nextCheckAt) ? { backoff: true } : {}) } : undefined;
  };
  const automaticDispositionAt = new Map<string, number>();
  if (dispositionRows.length && freshMod) {
    for (const row of dispositionRows) {
      const run = runMap.get(row.issueId);
      if (!run || run.id !== row.runId || freshMod.isPersonOwnedFailureCode(run.errorCode)) continue;
      automaticDispositionAt.set(row.issueId, Math.max(automaticDispositionAt.get(row.issueId) ?? 0, row.updatedAt.getTime()));
    }
  }
  const waitingContinuationFor = (run: typeof runs[number] | undefined): ProjectionState["waitingContinuation"] =>
    run?.createdAt && waitingContinuationRunIds.has(run.id)
      ? { queuedAt: run.createdAt.getTime(), personRequested: personRequestedRunIds.has(run.id) } : undefined;
  for (const wait of currentWaits) {
    const current = waitMap.get(wait.issueId);
    if (!current || wait.requestedAt > current.requestedAt ||
        (wait.requestedAt.getTime() === current.requestedAt.getTime() && wait.id > current.id)) waitMap.set(wait.issueId, wait);
  }
  const interruptWaitFor = (issueId: string) => {
    const run = runMap.get(issueId);
    const wait = run ? interruptWaitById.get(interruptQueueId(run) ?? "") : undefined;
    return wait?.issueId === issueId ? wait : undefined;
  };
  const agentMap = new Map(agentRows.map(agent => [agent.id, agent]));
  const projectMap = new Map(projectRows.map(project => [project.id, project]));
  const pauses = new Set(activeContext.pausedIssueIds);
  // The hold that refuses Retry on each task: the nearest pause hold on it or any ancestor, the same
  // one the API's 409 names (a task created under a held parent is held too, though not a member).
  // Done and cancelled tasks present as resolved and never show a hold, and wave 1 already read
  // whether the company has any active pause hold, so the ancestor walk runs only when one can apply.
  const holdGates = activeContext.anyActivePauseHold && activeIds.length
    ? [...(await (await import("./issue-tree-control.js")).issueTreeControlService(db)
        .listActivePauseHoldGates(companyId, activeIds, { anyActivePauseHold: true })).entries()]
        .map(([issueId, gate]) => ({ issueId, ...gate }))
    : [];
  const holdPlacers = await treeHoldPlacers(db, companyId, [...new Set(holdGates.map(row => row.holdId))]);
  const holdRootIds = [...new Set(holdGates.map(row => row.rootIssueId))];
  const holdRoots = holdRootIds.length ? new Map((await db.select({ id: issues.id, identifier: issues.identifier }).from(issues)
    .where(and(eq(issues.companyId, companyId), inArray(issues.id, holdRootIds)))).map(row => [row.id, row.identifier])) : new Map();
  // A parent's hold keeps only its ids: its reason, placer and identifier belong to
  // that task, which this task's reader may not see (visibleTaskRetryHold).
  const treeHoldByIssue = new Map(holdGates.map(row => [row.issueId, visibleTaskRetryHold({ kind: "tree_hold" as const,
    holdId: row.holdId, rootIssueId: row.rootIssueId, rootIdentifier: holdRoots.get(row.rootIssueId) ?? null,
    ownTask: row.rootIssueId === row.issueId, reason: row.reason ?? null, placedBy: holdPlacers.get(row.holdId) ?? null })]));
  const admissionWaitMap = byIssue(admissionWaits);
  const confirmableLaunches = new Set(launchWaits.filter(entry => launchRefusals.get(entry.run.id) === null).map(entry => entry.issueId));
  // A null agent rules out a conversation. Sparse projections still need the lookup.
  const conversationCandidates = selected.filter(issue => issue.conversationAgentId !== null);
  const owedInputs = await conversationOwedInputs(db, companyId, conversationCandidates.map(issue => issue.id));
  const modelRetryOwed = await modelRefusedRunsStillOwed(db, companyId,
    conversationCandidates.flatMap(issue => { const run = runMap.get(issue.id);
      // Upstream's consolidated loader left-joins the run row, so agentId is typed nullable;
      // a row carrying an errorCode has a run row, whose agent_id is NOT NULL.
      return run?.errorCode === "native_provider_model_rejected" && run.agentId
        ? [{ issueId: issue.id, run: { id: run.id, agentId: run.agentId } }] : []; }));
  // Do not borrow a failure from another message/session/assignee. The latest
  // run can be a succeeded resource-only recovery rather than an answer.
  const owedFailures = owedInputs.size ? await db.selectDistinctOn([issues.id], { issueId: issues.id,
    id: heartbeatRuns.id, errorCode: heartbeatRuns.errorCode, error: sandboxResumeDiagnostic,
    failedStage: failedRunStage(), previousSessionUnconfirmed: previousSessionUnconfirmed() })
    .from(issues).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issues.companyId),
      eq(heartbeatRuns.agentId, issues.assigneeAgentId), eq(heartbeatRuns.status, "failed"), taskAttemptCondition(),
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
        ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issues.id}::text`,
      sql`(${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' is null
        or ${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration' = ${issues.conversationSessionGeneration}::text)`,
      or(...[...owedInputs].map(([issueId, owed]) => and(eq(issues.id, issueId),
        gte(heartbeatRuns.createdAt, owed.createdAt)))),
    )).where(and(eq(issues.companyId, companyId), inArray(issues.id, [...owedInputs.keys()])))
    .orderBy(issues.id, desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)) : [];
  const failureRunMap = new Map(owedFailures.map(run => [run.issueId, run]));
  const settledChannelRuns = new Set(recoveryRows.flatMap(row =>
    row.status === "resolved" && row.cause === "native_continuation_requires_reconciliation"
      && row.preservedWithoutReplay && row.hasReplayBlocked && !row.hasExecutionReconciliation
      && !row.hasOwnerGoneOrExplicit && !row.hasSystemRecovery && !row.hasFreshContinuation
      && row.runId === runMap.get(row.sourceIssueId)?.id ? [row.runId] : []));
  // Fork adjustments to a projected presentation. Also applied when a restore hold re-projects a task below.
  const finishPresentation = (issue: ProjectionIssue, presentation: TaskInterruptionPresentation | null) => {
    const run = runMap.get(issue.id);
    // A generic Retry cannot start an on-demand turn if wakes are disabled,
    // or continue an unreconciled run through a process or webhook adapter.
    // Cancellation alone does not rule out an authorized channel continuation.
    const agentAdapter = run?.agentId ? agentMap.get(run.agentId)?.adapterType ?? "" : "";
    if (presentation?.state === "failed" && presentation.canRetry && issue.status === "blocked"
        && run?.cancelledChannelConfig && run.agentId === issue.assigneeAgentId && settledChannelRuns.has(run.id)
        && (!presentation.retryWait || presentation.retryWait.reason === "execution_recovery")
        && (!isHeartbeatWakeOnDemandEnabled({ runtimeConfig: run.cancelledChannelConfig })
          || (agentAdapter !== "paperclip_runner" && !isConversationAdapter(agentAdapter)))) {
      presentation.canRetry = false;
      presentation.retryWait = { reason: "channel_recovery_stopped",
        message: "The run was cancelled. A board member can close this task, or the requester can ask again in the original channel." };
    }
    const runStatus = HEARTBEAT_RUN_STATUSES.find(status => status === run?.status);
    if (run && runStatus && presentation?.observedRunId === run.id) presentation.observedRunStatus = runStatus;
    if (run && presentation?.observedRunId === run.id && run.resultJson?.personStopped === true) presentation.observedRunPersonStopped = true;
    return presentation;
  };
  const now = Date.now();
  const projectionInputs = new Map<string, ProjectionState>();
  for (const issue of selected) {
    const required = requirements.get(issue.id);
    const denied = required?.projectIds.filter(projectId => required.outsideBoundary.includes(projectId) ||
      currentAccess.get(`${issue.assigneeAgentId}:${projectId}`) !== true);
    const facts = { run: runMap.get(issue.id), action: actionMap.get(issue.id), wait: waitMap.get(issue.id),
      retryWait: retryWaitMap.get(issue.id) };
    const projectionInput: ProjectionState = { ...facts,
      owedInput: owedInputs.get(issue.id), modelRetryOwed: modelRetryOwed.has(issue.id), failureRun: owedInputs.has(issue.id) ? failureRunMap.get(issue.id) ?? null : undefined,
      claudeCodeRetryBlock: claudeVersionBlocks.get(issue.id),
      freshContinuation: freshContinuationFor(issue.id, facts.run),
      automaticDispositionAt: automaticDispositionAt.get(issue.id),
      waitingContinuation: waitingContinuationFor(facts.run),
      recoveryHandedToPerson: handedToPerson.has(issue.id),
      agentBlockerNeedsPerson: agentBlockerHandoffRunIds.has(facts.run?.id ?? ""),
      interruptWait: interruptWaitFor(issue.id),
      projectAccessAllowed: denied?.length === 0,
      projectAccessProjectId: denied?.includes(issue.projectId ?? "") ? issue.projectId : null,
      workspaceSelectionAvailable: required?.available ?? false,
      ...pauseInputs(agentMap.get(issue.assigneeAgentId ?? ""), companyRow, pauses.has(issue.id), options?.liftPause === true),
      treeHold: treeHoldByIssue.get(issue.id),
      project: projectMap.get(issue.projectId ?? ""), approval: approvalsSet.has(issue.id), question: questions.has(issue.id),
      ownerStopRequired: Boolean(facts.run?.liveOwnerStopRequired) || ownerStopRequired.has(`${issue.id}:${facts.run?.id}`),
      unidentifiedLaunchConfirmable: confirmableLaunches.has(issue.id),
      admissionWait: admissionWaitMap.get(issue.id),
      retryDependencies: retryDependencyMap.get(issue.id),
      waitingOnBlockers: waitingOnBlockers.has(issue.id),
      waitingOnOpenSubtasks: waitingOnOpenSubtasks.has(issue.id),
      cleanupSettling: cleanupSettling.has(issue.id),
      predecessorCleanupRequired: facts.run?.status === "queued"
        && nativeSessionCleanupBlock({ companyId, issueId: facts.run.nativeIssueId ?? issue.id }) === "operator_required",
      aiAuthenticationRepaired: facts.run ? repairedAiAuth.repairedRunKeys.has(`${issue.id}:${facts.run.id}`) : false,
      restoreHoldCandidate: restoreHoldCandidateIssueIds.has(issue.id),
      hasUnreconciledExecutionHold: facts.run ? unreconciledHoldRunKeys.has(`${issue.id}:${facts.run.id}`) : false,
      settledDeliveryLeftTaskBlocked:
        issue.status === "blocked"
        && Boolean(
          issue.unblockDescriptor
          || (facts.run && repairedAiAuth.settledDeliveredRunKeys.has(`${issue.id}:${facts.run.id}`)),
        ),
    };
    projectionInputs.set(issue.id, projectionInput);
    result.set(issue.id, finishPresentation(issue, projectTaskInterruption(issue, projectionInput, now)));
  }
  // A saved message normally means delivery is under way. After a hard Pause it can instead be parked behind
  // the cancelled turn's no-replay hold. Ask the existing restore check whether the chat owner can continue it.
  const offered = [...result].flatMap(([issueId, presentation]) => {
    const input = projectionInputs.get(issueId);
    const parked = presentation?.state === "working" && !presentation.retryRefusal && input?.run?.status === "cancelled"
      && input.owedInput && input.wait?.queuedComment && !input.retryWait && !input.freshContinuation && !input.run.nativeResumeAt;
    return (presentation?.canRetry || presentation?.canRetryWithModel || parked)
      && (restoreHoldCandidateIssueIds.has(issueId) || hasRequiredWorkspaceRecovery(input?.run?.resultJson)) ? [issueId] : [];
  });
  const disclosures = [...result.entries()].flatMap(([issueId, presentation]) =>
    (presentation?.providerFailure || presentation?.workspaceFailure || presentation?.setupFailure) && presentation.observedRunId
      ? [{ issueId, id: presentation.observedRunId, providerFailureRunId: runMap.get(issueId)?.providerFailureRunId ?? presentation.observedRunId,
        setupFailureRunId: runMap.get(issueId)?.setupFailureRunId ?? presentation.observedRunId,
        providerFailure: presentation.providerFailure, workspaceFailure: presentation.workspaceFailure,
        setupFailure: presentation.setupFailure }] : []);

  const restoreHoldsPromise = offered.length
    ? observe(
        "restore_holds",
        async () => {
          const { listExecutionBlockersForIssues } = await import("./execution-blocker.js");
          const blockers = await listExecutionBlockersForIssues(db, companyId, offered, {
            restoreHoldsOnly: true,
          });
          for (const [issueId, blocker] of blockers) {
            const presentation = result.get(issueId);
            if (!presentation) continue;
            const targetIssue = selectedById.get(issueId);
            if (!blocker) {
              const projectionInput = projectionInputs.get(issueId);
              if (targetIssue && projectionInput?.restoreHoldCandidate) {
                result.set(
                  issueId,
                  finishPresentation(targetIssue, projectTaskInterruption(targetIssue, { ...projectionInput, restoreHoldCandidate: false }, now)),
                );
              }
              continue;
            }
            if (blocker.canRetry) {
              if (!presentation.canRetry && presentation.state === "working" && blocker.runStatus === "cancelled"
                  && blocker.runId === presentation.observedRunId) {
                presentation.state = "failed";
                presentation.canRetry = true;
              }
              continue;
            }
            presentation.canRetry = false;
            delete presentation.canRetryWithModel;
            delete presentation.retryAction;
            delete presentation.unansweredCommentId;
            delete presentation.failure;
            delete presentation.savedFilesMissing;
            if (!presentation.retryWait && blocker.workspaceRecovery && blocker.workspaceRecovery.status !== "recovered")
              presentation.retryWait = { reason: "workspace_repair_required", message: retryWaitMessages.workspace_repair_required! };
          }
        },
        { "paperclip.issue_list.issue_count": offered.length },
      )
    : Promise.resolve();

  const redactionPromise = disclosures.length
    ? observe(
        "redaction",
        async () => {
          try {
            const preloadedRegistries = new Map<string, { contextSnapshot: unknown; credentialConnectionName: null }>();
            for (const disclosure of disclosures) {
              const run = runMap.get(disclosure.issueId);
              if (!run) continue;
              preloadedRegistries.set(disclosure.id, {
                contextSnapshot: run.redactionRegistry != null ? { paperclipSecretRedactions: run.redactionRegistry } : null,
                credentialConnectionName: null,
              });
              if (disclosure.providerFailureRunId !== disclosure.id) {
                preloadedRegistries.set(disclosure.providerFailureRunId, {
                  contextSnapshot: run.predecessorRedactionRegistry != null ? { paperclipSecretRedactions: run.predecessorRedactionRegistry } : null,
                  credentialConnectionName: null,
                });
              }
              if (disclosure.setupFailureRunId !== disclosure.id) {
                preloadedRegistries.set(disclosure.setupFailureRunId, {
                  contextSnapshot: run.predecessorRedactionRegistry != null ? { paperclipSecretRedactions: run.predecessorRedactionRegistry } : null,
                  credentialConnectionName: null,
                });
              }
            }
            const [redacted, settings] = await Promise.all([
              createRunSecretRedactionRegistry(db).redactForRuns(
                companyId,
                disclosures.flatMap(({ id, providerFailureRunId, setupFailureRunId, providerFailure, workspaceFailure, setupFailure }) => [
                  { id: providerFailureRunId, providerFailure, workspaceFailure: undefined, setupFailure: undefined },
                  { id, providerFailure: undefined, workspaceFailure, setupFailure: undefined },
                  { id: setupFailureRunId, providerFailure: undefined, workspaceFailure: undefined, setupFailure },
                ]),
                null,
                { preloadedRegistries },
              ),
              instanceSettingsService(db).getGeneral(),
            ]);
            return { ok: true as const, redacted, settings };
          } catch {
            logger.warn({ companyId, runCount: disclosures.length }, "Could not redact run failure display; explanations omitted");
            return { ok: false as const };
          }
        },
        { "paperclip.issue_list.issue_count": disclosures.length },
      )
    : Promise.resolve(null);

  const [, redactionOutcome] = await Promise.all([restoreHoldsPromise, redactionPromise]);

  applyRedactedFailureDisclosures(result, disclosures, redactionOutcome);
  // Fork: a task that waits for a computer says so. `state` stays what it is, so the sweep reads the same facts.
  const setupWaits = await setupWaitCards(db, companyId, options?.setupWaits === false ? [] : activeIssues.flatMap(issue => {
    const presentation = result.get(issue.id);
    return issue.status === "blocked" && presentation?.state === "failed" && presentation.canRetry && presentation.observedRunId
      ? [{ issueId: issue.id, runId: presentation.observedRunId }] : [];
  }));
  for (const [issueId, setupWait] of setupWaits) result.set(issueId, { ...result.get(issueId)!, setupWait });
  await emitTaskInterruptionFailures({
    db,
    companyId,
    activeIssues,
    result,
    runMap,
    actionMap,
    waitMap,
    retryWaitMap,
    agentMap,
    now,
    liftPause: options?.liftPause === true,
  });
  return result;
}

export async function taskInterruptionPresentation(db: Db, issue: ProjectionIssue, person?: string | null) {
  const presentation = (await taskInterruptionPresentations(db, issue.companyId, [issue])).get(issue.id) ?? null;
  const { observedRunId: runId } = presentation ?? {}, agentId = issue.assigneeAgentId;
  // A policy refusal hides the task control, not the run's independent Retry.
  // Give its reader the same words without making a task offer.
  if (presentation?.state === "failed" && !presentation.canRetry && isPiPolicyRefusal(presentation.providerFailure)) {
    return { ...presentation, retryConversation: refusedRetryWarning() };
  }
  if (!presentation || (!presentation.canRetry && !presentation.canRetryWithModel) || presentation.retryAction) return presentation;
  // The replacement model isn't chosen until the press.
  if (presentation.canRetryWithModel) return { ...presentation, retryConversation: retryWarning() };
  // Never turn a failed prediction into a broken task page or a silent Retry.
  if (!runId || !agentId) return { ...presentation, retryConversation: retryWarning() };
  try {
    const retryConversation = await retryConversationBeforePress(db, { companyId: issue.companyId, issueId: issue.id, agentId, runId, person });
    return retryConversation ? { ...presentation, retryConversation } : presentation;
  } catch (err) {
    logger.warn({ err, companyId: issue.companyId, issueId: issue.id, runId }, "Could not preview Retry conversation");
    return { ...presentation, retryConversation: retryWarning() };
  }
}

/**
 * The refusal that admission recorded on this Retry request, when another
 * click cannot change it. A Retry answer must name it instead of reporting
 * the request as accepted: such a request starts no run by itself. The task
 * view's projection says whether a quarantined session is still cleaning up.
 */
export async function taskRetryRefusal(db: Pick<Db, "select">, companyId: string, requestId: string,
  presentation?: Pick<TaskInterruptionPresentation, "canRetry" | "retryWait"> | null):
  Promise<{ reason: string; message: string } | null> {
  const [wake] = await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
    reason: sql<string | null>`${agentWakeupRequests.payload}#>>'{executionWait,reason}'` })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, requestId)));
  if (!wake || wake.status !== "deferred_issue_execution" || wake.runId || !wake.reason) return null;
  const shown = presentation?.retryWait?.reason === wake.reason ? presentation : null;
  // A quarantined session that is still cleaning up is a refusal only while
  // the task view hides Retry for it; every other reason has a fixed verdict.
  // Decline this person's click without removing Retry for the review owner.
  if (wake.reason !== "github_review_requester_mismatch" &&
      heldRetryOffersRetry(wake.reason, wake.reason === "cleanup_quarantined" && shown?.canRetry === false)) return null;
  return { reason: wake.reason, message: shown?.retryWait?.message ?? taskRetryWaitMessage(wake.reason) };
}

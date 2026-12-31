import { useRef, useState, type ComponentProps, type ReactNode } from "react";
import { retryInstructionText, statusSentences, TaskStatusCopy, unshownStatusText, useContinuationPlacement, useTaskChatStatus } from "./task-chat/TaskChatStatusContext";
import { describeError } from "../api/errors";
import type { IssueChatComment } from "../lib/issue-chat-messages";
import { readProviderFailure, type ExecutionBlocker, type IssueQueuedCommentQueue, type IssueRelationIssueSummary, type TaskInterruptionPresentation, type IssueScheduledRetry } from "@paperclipai/shared";
import { AlertCircle, Clock, LoaderCircle, PauseCircle } from "lucide-react";
import { Link } from "@/lib/router";
import { createIssueDetailPath } from "../lib/issueDetailBreadcrumb";
import { Button } from "./ui/button";
import { cn } from "../lib/utils";
import { TaskProjectAccessNotice } from "./TaskProjectAccessNotice";
import { InlineBanner } from "./InlineBanner";
import { SavedFilesMissingNotice } from "./SavedFilesMissingNotice.fork";
import { localizeResetTime, ProviderFailureNotice, providerFailureTitle, providerRefusalSentence, WRITE_AGAIN } from "./ProviderFailureNotice";
import { LockedIssueChip, isLockedIssueStub } from "./LockedIssueChip";
import { PreviousServerStopConfirmation } from "./WorkspaceExportRecovery";
import { issuesApi } from "../api/issues";
import { formatTaskChatTimestamp } from "./task-chat/task-chat-adapter";
import { RECOVERY_TAKING_LONGER, recoveryWindowEnds, useRecoveryWindowPassed } from "./RecoveryWindow";
import {
  isConversationRecovery,
  isExecutionRetryRefused,
  isObservedPersonStop,
  isObservedRunRefused,
  isStoppedAcceptedConfirmation,
  isStoppedContinuationWait,
  isSupersededChatCompletion,
  isComputerWait,
  retryWaitText,
} from "./execution-blocker-policy";

export { isConversationRecovery, isExecutionRetryRefused, isObservedRunRefused, isPersonStoppedRun } from "./execution-blocker-policy";

const recoveryStepText: Record<NonNullable<TaskInterruptionPresentation["recoveryStep"]>, string> = {
  checking_previous_run: "Checking that the previous attempt stopped",
  saving_previous_files: "Saving files from the previous attempt",
  finishing_recovery: "Finishing recovery of saved work",
};

/** Only the persisted no-result receipt can own this failure's explanation. */
export function nativeFailureNoticeRunId(comment: IssueChatComment) {
  const runId = comment.clientRequestId?.match(/^native-output-without-result:(.+)$/)?.[1];
  return runId && !comment.deletedAt && comment.body.trim() && comment.authorType === "system" &&
    comment.presentation?.kind === "system_notice" && comment.presentation.tone === "danger" &&
    comment.metadata?.recoveryResponsibility !== "system" &&
    [comment.metadata?.sourceRunId, comment.createdByRunId, comment.runId, comment.derivedCreatedByRunId].every(id => !id || id === runId)
    ? runId : null;
}

// Page-side vocabulary at C31 v11 (d21f281a), native-turn-budget.ts:31-57.
// Keep server implementation out of the UI graph. Titles/details are sent by
// the server; readable future kind/measure labels survive version skew.
export type NativePromptRemedy = "edit_task_description" | "edit_message" | "delete_own_message" | "new_followup_task" | "report_defect" | "check_versions";
export type ExecutionRefusalRemedyControls = Partial<Record<NativePromptRemedy, () => void | Promise<void>>>;
// Friday gate: keep every remedy button off until the server supplies BOTH
// helper-derived remedies for unknown kind/measure labels and message id(s) on
// the cause, so edit/delete can bind to that message and its actual author.
// A saved list plus the newest visible message is not that authority.
const C31_REMEDY_BUTTONS = false;
type NativePromptRefusalKind = "task_description" | "newest_message" | "unread_message" | "unread_messages" | "queued_input" | "human_response" | "protected_input" | "protected_inputs" | "command" | "unmeasured_composition" | "stale_copy";
type NativePromptMeasure = "command" | "command_upper_bound" | "prompt" | "envelope" | "handoff_note" | "protected_parts" | "envelope_with_reserve";
type NativePromptRefusalCause = {
  kind: NativePromptRefusalKind | (string & {});
  bytes: number;
  count?: number;
  measure?: NativePromptMeasure | (string & {});
  remedies: NativePromptRemedy[];
};
// A remedy is a route, not a capability grant. Hosts supply only controls they
// already expose to this viewer. No per-kind or prose-derived action list.
const refusalRemedyControls: Record<NativePromptRemedy, string | null> = {
  edit_task_description: "Go to description", edit_message: "Edit queued message",
  delete_own_message: "Delete queued message", new_followup_task: "New follow-up task",
  // This page has no report/version-repair route. The server explains the
  // handover, including run + task title; do not invent a repair button.
  report_defect: null, check_versions: null,
};
const refusalKindMeasurements: Record<NativePromptRefusalKind, readonly NativePromptMeasure[]> = {
  task_description: [], newest_message: [], unread_message: [], unread_messages: [],
  queued_input: [], human_response: [], protected_input: [],
  protected_inputs: ["protected_parts", "envelope_with_reserve"],
  command: ["command", "command_upper_bound", "prompt", "envelope", "handoff_note"],
  unmeasured_composition: [], stale_copy: [],
};
const refusalMeasureLabels: Record<NativePromptMeasure, string | null> = {
  command: "Serialized command", prompt: "Encoded prompt", envelope: "Encoded envelope",
  handoff_note: "Encoded history-omission note", protected_parts: "Located required inputs before command encoding",
  // Reserved room is not an observed size. Preserve the qualified server detail
  // without appending an observed-byte claim for either reserve-bearing measure.
  command_upper_bound: null, envelope_with_reserve: null,
};

function executionFailureCause(failure: NonNullable<TaskInterruptionPresentation["failure"]>, resultJson?: Record<string, unknown> | null): NativePromptRefusalCause | null {
  const value = resultJson?.nativeTurnPromptRefusalCause ?? (failure as typeof failure & { cause?: unknown }).cause;
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const { kind, bytes, count, measure, remedies } = value as Record<string, unknown>;
  if (typeof kind !== "string" || !/^[^\s:\[\]]+$/.test(kind) ||
    (measure !== undefined && (typeof measure !== "string" || !/^[^\s:\[\]]+$/.test(measure))) ||
    Object.keys(value).some(key => !["kind", "bytes", "count", "measure", "remedies"].includes(key)) ||
    (remedies !== undefined && (!Array.isArray(remedies) || !remedies.every(value => typeof value === "string" && /^[a-z_]+$/.test(value)))) ||
    typeof bytes !== "number" || !Number.isSafeInteger(bytes) || bytes < 0 ||
    count !== undefined && (typeof count !== "number" || !Number.isSafeInteger(count) || count <= 0)) return null;
  return { kind, bytes, count, measure,
    // Unknown future action values are ignored, never guessed. A legacy cause
    // with no remedies grants no action, even when this host has all controls.
    remedies: Array.isArray(remedies) ? [...new Set(remedies.filter((value): value is NativePromptRemedy =>
      typeof value === "string" && Object.hasOwn(refusalRemedyControls, value)))] : [],
  } as NativePromptRefusalCause;
}

/** Server copy owns what was refused and the supported way out. Only an explicit
 * observed measure with a recognized meaning for this kind earns a byte line.
 * Legacy unlabelled counts and unknown labels add no size claim. Stale-copy
 * bytes are diagnostic, not evidence of exceeding a limit. */
export function executionFailureDetail(failure: NonNullable<TaskInterruptionPresentation["failure"]>, resultJson?: Record<string, unknown> | null) {
  const cause = executionFailureCause(failure, resultJson);
  const measure = cause?.measure;
  const label = cause && measure && Object.hasOwn(refusalKindMeasurements, cause.kind) &&
    refusalKindMeasurements[cause.kind as NativePromptRefusalKind].includes(measure as NativePromptMeasure) &&
    Object.hasOwn(refusalMeasureLabels, measure) ? refusalMeasureLabels[measure as NativePromptMeasure] : null;
  return label && cause ? `${failure.detail}\n\n${label}: ${cause.bytes.toLocaleString()} bytes.` : failure.detail;
}

function RefusalRemedyActions({ remedies, controls }: { remedies: NativePromptRemedy[]; controls?: ExecutionRefusalRemedyControls }) {
  const [pending, setPending] = useState<NativePromptRemedy | null>(null);
  const [error, setError] = useState<string | null>(null);
  const pendingRef = useRef(false);
  const available = remedies.filter(remedy => refusalRemedyControls[remedy] && controls?.[remedy]);
  if (!available.length) return null;
  return <div className="flex min-w-0 flex-col gap-2 sm:max-w-sm">
    <div className="flex flex-wrap gap-2">
      {available.map(remedy => <Button key={remedy} type="button" variant="outline" size="sm" disabled={pending !== null}
        aria-busy={pending === remedy} data-testid={`task-refusal-remedy-${remedy}`} onClick={() => {
          if (pendingRef.current) return;
          pendingRef.current = true; setPending(remedy); setError(null);
          void Promise.resolve().then(() => controls![remedy]!()).catch(error => setError(describeError(error).body))
            .finally(() => { pendingRef.current = false; setPending(null); });
        }}>{refusalRemedyControls[remedy]}</Button>)}
    </div>
    {error && <span role="alert" className="text-destructive">{error}</span>}
  </div>;
}

/** A budget hard stop holds saved work. Only a task that already ran has an
 * attempt to report; a task refused before its first run just waits. */
function budgetWaitText(presentation: TaskInterruptionPresentation) {
  const wait = "It is waiting for the budget to allow new work. Raise the budget in Costs.";
  return presentation.observedRunId || presentation.sourceRunIds.length
    ? `Couldn’t finish this attempt. Your message is saved. ${wait}`
    : `This task has not started. ${wait}`;
}
const isBudgetWait = (presentation: TaskInterruptionPresentation | null | undefined) =>
  presentation?.state === "waiting_for_user" && presentation.userAction === "budget";

const blockerAction: Record<string, string> = {
  blocked: "Blocked: open it to Retry",
  cancelled: "Cancelled: remove or replace it",
  done: "Saving its files",
};

function signInGuidanceText(preconfiguredHome: boolean | undefined, canRetry: boolean): string {
  if (preconfiguredHome) {
    return canRetry
      ? "This agent uses a preconfigured host CLI home, which ignores managed AI connections. Sign in with the host CLI on the execution machine, or switch the agent to an isolated home in configuration to use an account from Apps, then retry."
      : "This agent uses a preconfigured host CLI home, which ignores managed AI connections. Sign in with the host CLI on the execution machine, or switch the agent to an isolated home in configuration to continue.";
  }
  return canRetry
    ? "Sign in or connect an AI account for this agent, then retry."
    : "Sign in or connect an AI account for this agent to continue.";
}

function SignInActionButton({ preconfiguredHome, agentConfigHref }: { preconfiguredHome?: boolean; agentConfigHref?: string }) {
  if (preconfiguredHome) {
    return agentConfigHref
      ? <Button variant="outline" size="sm" asChild><Link to={agentConfigHref}>Agent configuration</Link></Button>
      : null;
  }
  return <Button variant="outline" size="sm" asChild><Link to="/apps">Sign in to AI account</Link></Button>;
}

function deriveAgentSkillsHref(agentConfigHref: string | undefined): string | undefined {
  if (!agentConfigHref) return undefined;
  const match = agentConfigHref.match(/^((?:\/[^/?#]+)?\/agents\/[^/?#]+)(?:\/[^/?#]+)?(\?.*)?$/);
  if (match) return `${match[1]}/skills${match[2] ?? ""}`;
  return agentConfigHref.includes("?") ? `${agentConfigHref}&tab=skills` : `${agentConfigHref}?tab=skills`;
}

/** One ordinary interruption surface. Technical records remain in diagnostics. */
function hasDecisiveStartupFact(presentation?: TaskInterruptionPresentation | null, blocker?: ExecutionBlocker | null,
  wait?: IssueQueuedCommentQueue["executionWait"]) {
  return Boolean(presentation?.projectAccess || presentation?.setupFailure || presentation?.workspaceFailure || presentation?.runtimeSecretFailure
    || blocker?.workspaceRepairRequired || wait?.reason === "workspace_repair_required"
    || presentation?.retryWait?.reason === "workspace_repair_required");
}

/** Legacy projections can describe a wait without a workspace status. This is
 * presentation only: neither prose nor tone grants a continuation capability. */
function isWaitingCopy(text: string) {
  return /\bwaiting\b|\bis recovering\b|\bautomatically\b|\bis finishing\b|\bis still shutting down\b/i.test(text)
    && !/\bfailed\b|\brefused\b|\bdenied\b|couldn[’']t|could not|can[’']t/i.test(text);
}

function formatRetryIn(nextRetryAt: string | null | undefined) {
  const seconds = Math.ceil((Date.parse(nextRetryAt ?? "") - Date.now()) / 1000);
  return seconds > 0 ? `Trying again in ${seconds > 60 ? `${Math.ceil(seconds / 60)}m` : `${seconds}s`}…` : "Trying again…";
}

const retryAlternative = "Or press Retry to try again now.";
const RECOVERING_SAVED_WORK = "Recovering saved work…";
const sandboxStopUnconfirmedText = "This reply failed. Paperclip can’t confirm that the agent’s sandbox stopped, so it has not continued the work. It keeps checking.";
const hasRetryInstruction = (text: string) => /\bretry\s+to\b|\b(?:press|click|choose|select)\s+retry\b/i.test(text);
const hasOtherContinuation = (text: string) => /\bsend\s+(?:a\s+(?:new\s+)?|your\s+|another\s+|new\s+)(?:chat\s+)?message\b|\/new\b/i.test(text);

function statusCopy(text: string, content: ReactNode) {
  return <TaskStatusCopy text={text}>{content}</TaskStatusCopy>;
}

export function ExecutionBlockerNotice(props: Omit<ComponentProps<typeof ExecutionBlockerNoticeContent>, "heldVisible" | "retainingSlowStatus" | "recoveryStopPassed">) {
  const { heldVisible } = useTaskChatStatus();
  const recoveryStopPassed = useRecoveryWindowPassed(props.blocker?.workspaceRecovery?.waitUntil);
  // Optimism is only a placeholder. Server-owned setup/access/repair facts
  // already have their own branches below, and must remain reachable.
  const computerWait = isComputerWait(props.presentation);
  const optimistic = props.optimistic && !computerWait && !(props.presentation?.projectAccess || props.presentation?.setupFailure || props.presentation?.workspaceFailure || props.presentation?.runtimeSecretFailure);
  // Repair already has a visible branch during Retry. Keep its pending label;
  // only the slow-status placeholder needs to yield to that server fact.
  const takingLonger = props.takingLonger && !computerWait && !hasDecisiveStartupFact(props.presentation, props.blocker, props.queuedMessageWait);
  const repair = props.blocker?.workspaceRepairRequired || props.queuedMessageWait?.reason === "workspace_repair_required"
    || props.presentation?.retryWait?.reason === "workspace_repair_required";
  const stopped = isObservedPersonStop(props.presentation, { resultJson: props.observedResultJson, errorCode: props.observedErrorCode });
  const refused = isExecutionRetryRefused(props.presentation, props.observedErrorCode ?? props.blocker?.cause, props.observedResultJson);
  const retainSlowStatus = props.takingLonger && hasDecisiveStartupFact(props.presentation, props.blocker, props.queuedMessageWait)
    && (!stopped || repair && !(props.blocker?.savedMessageCount))
    && !(refused && props.presentation?.state === "failed" && props.presentation.failure);
  const retainSlowRetry = props.presentation?.projectAccess && props.canRetry && props.presentation?.canRetry !== false && props.blocker?.canRetry !== false && !refused
    && (props.presentation.canRetry || props.blocker?.canRetry);
  const retryError = props.error && !optimistic && !takingLonger ? describeError(props.error).body : null;
  return <><ExecutionBlockerNoticeContent {...props} optimistic={optimistic} takingLonger={takingLonger} heldVisible={heldVisible} retainingSlowStatus={Boolean(retainSlowStatus)} recoveryStopPassed={recoveryStopPassed} />
    {retryError && statusCopy(retryError, <div role="alert" className={cn("text-sm text-destructive", props.className)}>{retryError}</div>)}
    {retainSlowStatus ? <div role="status" className={cn("flex items-center justify-between gap-2 text-sm text-muted-foreground", props.className)}>
      <span>Taking longer than usual…{retainSlowRetry ? ` ${retryAlternative}` : ""}</span>
      {retainSlowRetry && props.presentation?.retryConversation && <span data-testid="retry-conversation">{props.presentation.retryConversation.message}</span>}
      {retainSlowRetry ? <Button variant="outline" size="sm" disabled={props.retryWaiting} onClick={props.onRetry} data-testid="task-execution-retry">Retry</Button> : null}
    </div> : null}</>;
}

function ExecutionBlockerNoticeContent({ heldVisible = false, retainingSlowStatus = false, recoveryStopPassed = false, retryWaiting = false, presentation, scheduledRetry, observedStatus, observedResultJson, observedErrorCode, observedRunPending = false, observedAgentId, assigneeAgentId, observedSandboxStopPending = false, blocker, canRetry, onRetry, onGoOnWithoutSavedFiles, optimistic, takingLonger, error, className, issueId, companyId, agentName, agentConfigHref, canChangeEnvironment = false, preconfiguredHome, projectName, blockers, savedMessageBlocked = false, conversationMode = false, nothingHeld = false, remedyControls, queuedMessageWait, compact = false, stoppedByViewer = false }: {
  presentation: TaskInterruptionPresentation | null | undefined;
  scheduledRetry?: IssueScheduledRetry | null;
  heldVisible?: boolean;
  /** The recovery's stop time has passed (latched by the notice's timer). */
  recoveryStopPassed?: boolean;
  retainingSlowStatus?: boolean;
  /** Answer-footer layout only; server facts and capability gates are unchanged. */
  compact?: boolean;
  observedStatus?: string;
  /** Admission wait for a message still in the server's queue. */
  queuedMessageWait?: IssueQueuedCommentQueue["executionWait"];
  /** Saved, unanswered chat with no live work or actionable interruption projection. */
  savedMessageBlocked?: boolean;
  conversationMode?: boolean;
  /** Fork: the task has no execution hold and no open recovery record, wherever the page shows either. */
  nothingHeld?: boolean;
  observedResultJson?: Record<string, unknown> | null;
  observedErrorCode?: string | null;
  /** The caller reads the observed run's record, and its copy does not yet show the ending the verdict names. */
  observedRunPending?: boolean;
  /** The observed run's agent, from its record, and the task's current assignee. */
  observedAgentId?: string | null;
  assigneeAgentId?: string | null;
  /** The observed run's sandbox was asked to stop and has not confirmed it. */
  observedSandboxStopPending?: boolean;
  stoppedByViewer?: boolean;
  blocker?: ExecutionBlocker | null;
  companyId?: string;
  blockers?: IssueRelationIssueSummary[];
  canRetry: boolean;
  onRetry: () => void;
  /** Fork: Retry that gives the missing saved files up. */
  onGoOnWithoutSavedFiles?: () => void;
  /** Drawn but not enabled: the page waits for the thread to say whether this run's Retry is still current. */
  retryWaiting?: boolean;
  onNewSession?: () => Promise<void>;
  remedyControls?: ExecutionRefusalRemedyControls;
  optimistic?: boolean;
  takingLonger?: boolean;
  error?: Error | null;
  className?: string;
  issueId?: string;
  agentName?: string;
  agentConfigHref?: string;
  /** The reader may change the agent's environment. The server is authoritative. */
  canChangeEnvironment?: boolean;
  preconfiguredHome?: boolean;
  projectName?: string;
}) {
  const continuation = useContinuationPlacement(presentation?.observedRunId, scheduledRetry, presentation);
  const companyResume = presentation?.companyStopContinuation;
  const resumeWindowPassed = useRecoveryWindowPassed(companyResume !== "planned" ? companyResume?.until : undefined);
  const repairWait = queuedMessageWait?.reason === "workspace_repair_required" ? queuedMessageWait
    : presentation?.retryWait?.reason === "workspace_repair_required" ? presentation.retryWait : null;
  const workspaceRepairRequired = blocker?.workspaceRepairRequired || Boolean(repairWait);
  // Structured recovery ownership, not reassuring hold wording, means wait.
  const repairSource = (blocker?.workspaceRepairRequired ? blocker.nextAction : repairWait?.message) ?? "";
  const repairStatus = blocker?.workspaceRecovery?.status;
  // A recovery in progress names when its retry window ends; it promises nothing about what happens then. A time
  // already past is never shown: the recovery is named as taking longer.
  const recoveryInProgress = repairStatus === "queued" || repairStatus === "recovering";
  const recoveryStopAt = recoveryInProgress ? Date.parse(blocker?.workspaceRecovery?.waitUntil ?? "") : Number.NaN;
  const windowEnds = recoveryInProgress ? recoveryWindowEnds(blocker?.workspaceRecovery?.waitUntil, recoveryStopPassed) : undefined;
  const recoveryStopText = Number.isFinite(recoveryStopAt) && !windowEnds ? RECOVERY_TAKING_LONGER : "";
  const withRecoveryWindow = (text: string) => windowEnds && text.startsWith(RECOVERING_SAVED_WORK)
    ? `Recovering saved work; its retry window ends at ${windowEnds}.${text.slice(RECOVERING_SAVED_WORK.length)}` : text;
  const repairStateText = blocker?.workspaceRecovery?.message
    ? [withRecoveryWindow(blocker.workspaceRecovery.message), recoveryStopText].filter(Boolean).join(" ") : undefined;
  // A recovered receipt supersedes the old progress sentence, not the saved
  // input or other facts that accompanied it.
  const recoveredText = repairStatus === "recovered" && repairStateText
    ? [repairStateText, unshownStatusText(statusSentences(repairSource).filter(sentence => !isWaitingCopy(sentence)).join(" "), repairStateText)].filter(Boolean).join(" ")
    : repairStateText ?? repairSource;
  // Fork: nobody is asked for a message that they have sent already and that waits here.
  const repairText = repairStatus === "recovered" && (blocker?.savedMessageCount ?? 0) > 0
    ? statusSentences(recoveredText).filter(sentence => sentence !== "Send a message to continue.").join(" ") : recoveredText;
  // Preserve the existing capability fence. A legacy wait sentence may select
  // the calm presentation, but it cannot remove or authorize a Retry.
  const repairRecoveryOwned = workspaceRepairRequired && (repairStatus === "queued" || repairStatus === "recovering"
    || presentation?.responsibility === "system" && (presentation.state === "working" && Boolean(presentation.recoveryStep)
      || presentation.state === "retry_scheduled" && Boolean(presentation.nextRetryAt)));
  const repairRecovering = workspaceRepairRequired && (repairStatus === "queued" || repairStatus === "recovering"
    || !repairStatus && (isWaitingCopy(repairText)
      || presentation?.responsibility === "system" && (presentation.state === "working" && Boolean(presentation.recoveryStep)
        || presentation.state === "retry_scheduled" && Boolean(presentation.nextRetryAt))));
  // The reply's run failed and a recheck is already scheduled because its sandbox has
  // not confirmed a stop. Saved-work recovery cannot begin until it does: say that.
  const sandboxStopUnconfirmed = observedSandboxStopPending && presentation?.state === "retry_scheduled"
    && (repairStatus === "queued" || repairStatus === "recovering") && blocker?.workspaceRecovery?.stage === "verifying_stop"
    && ["failed", "timed_out"].includes(blocker.runStatus ?? "");
  const observedRun = { agentId: observedAgentId, resultJson: observedResultJson, errorCode: observedErrorCode };
  const personStopped = isObservedPersonStop(presentation, observedRun);
  const stoppedAcceptedConfirmation = isStoppedAcceptedConfirmation(presentation);
  const stoppedContinuation = isStoppedContinuationWait(presentation);
  const heldMessageCount = blocker?.savedMessageCount ?? 0;
  // Stop is not a failure, but it does not resolve any hold on saved messages
  // or a person-accepted confirmation card stranded before it could be applied.
  if (!workspaceRepairRequired && heldMessageCount <= 0 && personStopped && !stoppedAcceptedConfirmation && !stoppedContinuation) return null;
  const retryRefused = isExecutionRetryRefused(presentation, observedErrorCode ?? blocker?.cause, observedResultJson);
  const baseCanRetry = canRetry && !retryRefused && presentation?.canRetry !== false && (!repairRecoveryOwned ||
    (presentation?.canRetry ?? blocker?.workspaceRecovery?.canRetry ?? false) && blocker?.workspaceRecovery?.canRetry !== false);
  // Keep page-authorized legacy recovery actions. Added recovery actions
  // below still require their explicit server capability.
  canRetry = baseCanRetry;
  const retryConversation = (!optimistic || takingLonger) && canRetry && presentation?.canRetry ? presentation.retryConversation?.message : undefined;
  const retryLine = retryConversation && <span className="block" data-testid="retry-conversation">{retryConversation}</span>;
  // A held task refuses Retry by code: name the hold in the server's words, offer no Retry.
  const heldRefusal = presentation?.retryRefusal?.message;
  if (heldRefusal) return statusCopy(heldRefusal, <p role="status" data-testid="task-retry-held"
    className={cn("text-sm text-muted-foreground whitespace-pre-line break-words", className)}>{heldRefusal}</p>);
  // Fork: the server says that the task's saved files are missing, and what each way on costs.
  if (presentation?.savedFilesMissing && presentation.state === "failed" && !personStopped) return <SavedFilesMissingNotice warning={retryConversation} missing={presentation.savedFilesMissing}
    canRetry={canRetry && presentation.canRetry} disabled={retryWaiting || observedRunPending} pending={Boolean(optimistic)} takingLonger={Boolean(takingLonger)}
    onRetry={onRetry} onGoOnWithout={onGoOnWithoutSavedFiles} compact={compact} className={className} />;
  // Fork: a task that waits for a computer goes on by itself: a quiet line, and Retry only tries at once. When Paperclip
  // stopped trying, the person decides.
  const setupWait = presentation?.setupWait;
  if (setupWait && !takingLonger && !personStopped) {
    const waits = setupWait.state === "waiting", quiet = setupWait.state !== "stopped";
    const retryAllowed = canRetry && presentation?.canRetry === true;
    const message = retryAllowed ? setupWait.message : setupWait.readerMessage ?? setupWait.message;
    const environment = !setupWait.checkEnvironment ? null : canChangeEnvironment && agentConfigHref
      ? <>If it fails again, <Link to={agentConfigHref} className="underline underline-offset-2">check the agent’s environment</Link>.</>
      : <>If it fails again, ask an admin to check the agent’s environment.</>;
    return statusCopy(`${setupWait.title}. ${message}${environment ? " If it fails again, check the agent’s environment." : ""}`, <div className={cn(!compact && "pt-4", className)}>
      <div role="status" aria-label="Task status" data-testid={waits ? "task-waiting-for-computer" : quiet ? "task-setup-blocked" : "task-no-computer"} className={quiet
        ? "flex items-center gap-3 text-sm text-muted-foreground"
        : "flex items-center gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground"}>
        {waits ? <Clock className="mt-0.5 size-4 shrink-0 self-start" aria-hidden="true" />
          : quiet ? <PauseCircle className="mt-0.5 size-4 shrink-0 self-start" aria-hidden="true" />
          : <AlertCircle className="size-5 shrink-0 self-start text-destructive" aria-hidden="true" />}
        <span className="min-w-0 flex-1"><span className="block font-medium text-foreground">{setupWait.title}</span>{message}{environment ? <> {environment}</> : null}{retryAllowed && retryLine}</span>
        {retryAllowed && <Button variant="outline" size={compact ? "xs" : "sm"} className="shrink-0 text-foreground max-sm:h-11" disabled={optimistic || retryWaiting || observedRunPending}
          onClick={onRetry} data-testid="task-execution-retry">{optimistic ? "Trying…" : waits ? "Try now" : "Retry"}</Button>}
      </div>
    </div>);
  }
  if (savedMessageBlocked && !presentation?.runtimeSecretFailure && (!retryRefused || presentation?.state !== "failed")) presentation = { state: "failed", responsibility: "system", canRetry,
    intentId: null, nextRetryAt: null, userAction: null, sourceRunIds: [], observedRunId: null };
  // Only C31 owns this new explanation/remedy path, including during optimism.
  // Ordinary server failure projections retain base wording, Retry and /new.
  if (retryRefused && presentation?.state === "failed" && presentation.failure) return statusCopy(`${presentation.failure.title}. ${presentation.observedRunId ? executionFailureDetail(presentation.failure, observedResultJson) : presentation.failure.detail}`, <div role="status" aria-label="Task status"
    className={cn(compact ? "flex min-w-0 flex-wrap items-center gap-2 text-xs text-muted-foreground" : "flex flex-col items-start gap-3 text-sm text-muted-foreground sm:flex-row sm:items-center", className)}>
    <span className={compact ? "min-w-0 flex-auto whitespace-normal break-words" : "min-w-0 flex-1 whitespace-pre-line break-words"}><span className={compact ? "font-medium text-foreground" : "block font-medium text-foreground"}>{presentation.failure.title}</span>{compact ? " " : null}{presentation.observedRunId ? executionFailureDetail(presentation.failure, observedResultJson) : presentation.failure.detail}</span>
    {C31_REMEDY_BUTTONS && <RefusalRemedyActions key={`${presentation.observedRunId}:${JSON.stringify(executionFailureCause(presentation.failure, observedResultJson)?.remedies)}`}
      remedies={executionFailureCause(presentation.failure, observedResultJson)?.remedies ?? []} controls={remedyControls} />}
  </div>);
  if (stoppedAcceptedConfirmation && presentation) {
    const retryAllowed = canRetry && presentation.canRetry === true && !isObservedRunRefused(presentation, observedRun, assigneeAgentId);
    const stoppedCopy = retryInstructionText(
      presentation.retryWait?.message ?? "Your accepted confirmation was not applied because the run was stopped.",
      retryAllowed && !(optimistic && !takingLonger),
    );
    return statusCopy(stoppedCopy, <div className={cn(!compact && retryAllowed && "pt-4", className)}>
      <div role="status" aria-label="Task status" className={retryAllowed
        ? "flex items-center gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground"
        : "flex items-center gap-3 text-sm text-muted-foreground"}>
        {retryAllowed ? <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
          : <PauseCircle className="size-4 shrink-0" aria-hidden="true" />}
        <span className="min-w-0 flex-1">{stoppedCopy}{retryAllowed && retryLine}</span>
        {retryAllowed && <Button variant="outline" size={compact ? "xs" : "sm"} className="shrink-0" disabled={(optimistic && !takingLonger) || retryWaiting || observedRunPending} onClick={onRetry}
          data-testid="task-execution-retry">{optimistic && !takingLonger ? "Retrying…" : "Retry"}</Button>}
      </div>
    </div>);
  }
  // A required file repair names what must happen first; the saved messages stay in its line below.
  if (personStopped && heldMessageCount > 0 && !workspaceRepairRequired) {
    // Do not turn a recovery hold into a promise of automatic progress, or echo
    // advice to send another message while the person's messages are held.
    const retryAllowed = canRetry && blocker?.canRetry === true && presentation?.canRetry !== false;
    const stoppedCopy = `Your ${heldMessageCount} ${heldMessageCount === 1 ? "message is" : "messages are"} saved. ${retryAllowed
      ? optimistic ? "" : "Press Retry to continue from your saved work." : "This task is on hold after the Stop and can't continue from here yet."}`;
    return statusCopy(stoppedCopy, <div className={cn(retryAllowed && "pt-4", className)}>
      <div role="status" aria-label="Task status" className={retryAllowed
        ? "flex items-center gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground"
        : "flex items-center gap-3 text-sm text-muted-foreground"}>
        {retryAllowed ? <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
          : <PauseCircle className="size-4 shrink-0" aria-hidden="true" />}
        <span className="min-w-0 flex-1">{stoppedCopy}{retryAllowed && retryLine}</span>
        {retryAllowed && <Button variant="outline" size="sm" className="shrink-0" disabled={optimistic || retryWaiting} onClick={onRetry}
          data-testid="task-execution-retry">{optimistic ? "Retrying…" : "Retry"}</Button>}
      </div>
    </div>);
  }
  // Capabilities own permission; server prose is displayed, never parsed.
  const messageContinues = blocker?.canContinue === true;
  // The task's verdict decides the recovery Retry; a hold's own canRetry does
  // not veto it. A person's Stop is never a Retry, and only the run's own record
  // carries the Stop mark: a caller that reads that record holds the offer, drawn
  // disabled, until its copy shows the ending the verdict names. The server
  // refuses a Retry of a run whose agent no longer has the task.
  const retryRunAllowed = canRetry && presentation?.canRetry === true && !isObservedRunRefused(presentation, observedRun, assigneeAgentId);
  // Fork: in a chat that nothing holds any more, a message starts an ordinary turn, so the message is the way on. Retry
  // stays, named second, only when the attempt the server names really failed; a turn cancelled before it started has
  // nothing to run again. A failure of the provider keeps its own words: at a limit, another message fails as well.
  const messageStartsTurn = conversationMode && nothingHeld && !queuedMessageWait && retryRunAllowed && presentation?.state === "failed" && !presentation.retryWait &&
    !presentation.providerFailure;
  const attemptFailed = ["failed", "timed_out", "interrupted"].includes(presentation?.observedRunStatus ?? observedStatus ?? "");
  const recoveryRetryAllowed = retryRunAllowed && (!messageStartsTurn || attemptFailed);
  const cannotContinue = blocker?.canContinue === false && blocker.canRetry === false && !messageContinues;
  const newSession = !retryRefused && !messageContinues && !cannotContinue && conversationMode && presentation?.state === "failed" && !(canRetry && presentation.canRetry)
    ? <> Send <code>/new</code> to start a fresh session, then send your message again.</> : null;
  // Recovered files do not prove an unanswered person message is saved.
  const savedPersonInput = heldMessageCount === 1 ? " Your message is saved."
    : heldMessageCount > 1 ? ` Your ${heldMessageCount} messages are saved.` : "";
  // In an hourly back-off Paperclip continues the task by itself, so a hold's next action (written for a person)
  // is not this state's words: the countdown is.
  const hourlyBackoff = presentation?.state === "retry_scheduled" && presentation.retryScheduledReason === "hourly_backoff";
  // Fork: a refusal says what a person can do. Nothing is asked while the server goes on by itself.
  const refusal = presentation?.providerFailure ? providerRefusalSentence(presentation.providerFailure) : null;
  const goesOnByItself = presentation?.state === "retry_scheduled" || Boolean(presentation?.nextRetryAt);
  const refusalLine = refusal && `${refusal}${savedPersonInput}${goesOnByItself ? "" : ` ${WRITE_AGAIN}`}`;
  const refusalIsTheLine = Boolean(refusalLine) && (hourlyBackoff || !blocker?.nextAction?.trim());
  const recoveryFailure = blocker?.nextAction?.trim() && !hourlyBackoff
    ? withRecoveryWindow(blocker.nextAction)
    : presentation?.state === "failed" && presentation.failure?.code === "sandbox_access_denied"
      ? presentation.failure.detail
    : refusalLine ? refusalLine
    : messageStartsTurn
      ? attemptFailed ? "The last reply failed. Send a message to continue, or press Retry to try that reply again." : "Send a message to continue."
    : recoveryRetryAllowed
      ? `This conversation paused after a problem on our side.${savedPersonInput}${error && !optimistic && !takingLonger ? "" : " Press Retry to continue."}`
      : messageContinues
        ? `This conversation paused after a problem on our side.${savedPersonInput} Send a message to continue.`
        : cannotContinue
          ? `Couldn't resume this conversation.${savedPersonInput} This task is on hold and can't continue from here yet.`
          : <>This conversation paused after a problem on our side.{savedPersonInput}{newSession}</>;
  const recovery = !workspaceRepairRequired && !savedMessageBlocked && !isComputerWait(presentation) && isConversationRecovery(presentation,
    observedStatus ?? (blocker?.workspaceRepairRequired ? "failed" : undefined));
  if (presentation?.projectAccess && !optimistic && !takingLonger) return <TaskProjectAccessNotice
    access={presentation.projectAccess} warning={retryConversation} issueId={issueId} agentName={agentName} projectName={projectName}
    canRetry={canRetry && presentation.canRetry && !retainingSlowStatus} onRetry={onRetry} className={className} />;
  const queueRecovery = !presentation?.retryWait && queuedMessageWait && ["saved_work_recovery_failed", "saved_work_recovery_refused", "retry_authority_denied", "remote_cleanup", "process_identity_missing"].includes(queuedMessageWait.reason)
    ? queuedMessageWait.message : undefined;
  // Leave this turn's wait to the chat line or strip, not a second retry clock.
  if (continuation && !blocker && !workspaceRepairRequired && !queueRecovery && !presentation?.providerFailure &&
    !presentation?.recoveryStep && !hourlyBackoff && !savedMessageBlocked &&
    (presentation?.state === "retry_scheduled" || presentation?.state === "working")) return null;
  if (recovery && presentation) {
    if (!conversationMode && companyResume && !resumeWindowPassed && !personStopped && !retryRefused
        && !presentation.retryWait && !blocker?.nextAction && !queueRecovery && !optimistic && !takingLonger) {
      const text = "Work is resuming. Your agent will continue automatically.";
      return statusCopy(text, <p role="status" aria-label="Task status" className={cn("text-sm text-muted-foreground", className)}>{text}</p>);
    }
    // A discarded delivery is not a failed reply. Keep independent recovery instructions and saved input.
    if (conversationMode && isSupersededChatCompletion(observedStatus, observedErrorCode)
      && presentation.state === "failed" && !presentation.retryWait && !presentation.providerFailure
      && !blocker?.nextAction?.trim() && !heldMessageCount && !queuedMessageWait) return null;
    // Keep this branch and all of its existing continuation facts. A named
    // server fact adds detail; it must never replace nextAction or saved input.
    const specificReason = [presentation.retryWait?.message, refusal ? refusalIsTheLine ? undefined : refusal : presentation.providerFailure
      ? `${providerFailureTitle(presentation.providerFailure)}. ${localizeResetTime(presentation.providerFailure)}` : undefined,
      queueRecovery].filter(Boolean).join(" ");
    const decisive = Boolean(specificReason || refusal || presentation.canRetry || blocker?.canRetry || blocker?.nextAction?.trim());
    const scheduled = presentation.state === "retry_scheduled" || Boolean(presentation.nextRetryAt);
    // The current recovery projection outranks the failed attempt. A named
    // admission wait does not become a stop merely because Retry is permitted.
    const stoppedRecovery = ["saved_work_recovery_failed", "saved_work_recovery_refused", "retry_authority_denied"]
      .includes(presentation.retryWait?.reason ?? queuedMessageWait?.reason ?? "");
    const recovering = scheduled || !stoppedRecovery && (presentation.state === "working"
      || blocker?.workspaceRecovery?.status === "queued" || blocker?.workspaceRecovery?.status === "recovering"
      || isWaitingCopy(specificReason) || optimistic && !decisive);
    const retryRequired = recoveryRetryAllowed && (!recovering || decisive);
    // Fork: with nothing held and nothing failed to run again, the line is a pointer, not an alarm.
    const personActionRequired = !recovering && !(messageStartsTurn && !attemptFailed);
    const retryTime = !optimistic ? formatTaskChatTimestamp(presentation.nextRetryAt) : undefined;
    const calmText = retryTime
      ? hourlyBackoff ? formatRetryIn(presentation.nextRetryAt) : `Trying again at ${retryTime}`
      : "Preparing your reply…";
    if (recovering && !decisive && heldVisible && !retryTime) return null;
    const retryEnabled = retryRequired && !(optimistic && !takingLonger) && !observedRunPending && !retryWaiting;
    const failure = typeof recoveryFailure === "string" ? recoveryFailure
      : `This conversation paused after a problem on our side.${savedPersonInput}${newSession ? " Send /new to start a fresh session, then send your message again." : ""}`;
    const failureText = retryInstructionText(failure, retryEnabled);
    // A queued message already supplies the input requested by the older workspace receipt.
    const savedWait = recovering && decisive && !stoppedRecovery && !presentation.userAction
      && queuedMessageWait?.reason === "execution_recovery" ? queuedMessageWait.message.trim() : "";
    // Fork: nor does anybody have to send another one while theirs waits here and Paperclip goes on by itself.
    const messageWaits = Boolean(savedWait) || (recovering && repairStatus === "recovered" && heldMessageCount > 0);
    const failureCopy = recovering || hasRetryInstruction(specificReason) || retryConversation
      ? statusSentences(failureText).filter(sentence => sentence !== "Press Retry to continue."
        && !(messageWaits && sentence === "Send a message to continue.")).join(" ") : failureText;
    // A separate named hold keeps this line; the queue still shows its own wait.
    const reasons = [...new Set(statusSentences(specificReason || savedWait))].join(" ");
    const reasonCopy = unshownStatusText(retryInstructionText(reasons, retryEnabled), failureCopy);
    // Preserve server facts and /new wording. If the newly revealed reason
    // offers a different route, explicitly name it as an alternative.
    const addedReason = hasOtherContinuation(failureCopy) && hasRetryInstruction(reasonCopy)
      ? `Alternatively, ${reasonCopy}` : reasonCopy;
    const shownCopy = recovering && !decisive ? calmText : failureCopy;
    // A saved-work recovery in progress shows its own stop line (or nothing), never the open-ended calm line. Once its
    // window has passed, the overdue line stays beside a scheduled retry's time.
    const stopLine = recovering && recoveryInProgress ? recoveryStopText : "";
    const countdown = recovering && recoveryInProgress && !retryTime ? stopLine
      : [stopLine, recovering && decisive && (retryTime || (!savedWait && !isWaitingCopy(specificReason) && !presentation.observedRunStartOwed)) ? calmText : ""].filter(Boolean).join(" ");
    const alternative = (savedWait && hasRetryInstruction(addedReason))
      || /\bor\s+(?:(?:press|choose|click)\s+retry|retry\b|send\b|wait\b)|\balternatively\b/i.test(`${failureCopy} ${addedReason}`) ? ""
      : retryEnabled && (recovering || hasOtherContinuation(failureCopy)) ? retryAlternative
        : recovering && decisive && (hasOtherContinuation(failureCopy) || hasRetryInstruction(`${failureCopy} ${addedReason}`))
          ? "Or wait for recovery to finish." : "";
    const primaryContent = recovering && !decisive ? calmText
      : recovering || failureCopy !== (typeof recoveryFailure === "string" ? recoveryFailure : failureText) ? failureCopy : recoveryFailure;
    const retryNote = retryRequired ? retryConversation : undefined;
    return statusCopy([shownCopy, addedReason, countdown, alternative, retryNote].filter(Boolean).join(" "), <div className={cn(!compact && personActionRequired && "pt-4", className)}>
      <div role="status" aria-label="Task status" className={compact ? cn("flex min-w-0 flex-wrap items-center gap-2 text-xs", !recovering ? "text-destructive" : "text-muted-foreground") : personActionRequired
        ? "flex items-center gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground"
        : "flex items-center gap-3 text-sm text-muted-foreground"}>
        {compact ? null : personActionRequired ? <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
          : recovering && !decisive && !scheduled && presentation.state !== "failed" && !presentation.failure ? <LoaderCircle className="size-4 shrink-0 motion-safe:animate-spin" aria-hidden="true" />
          : !scheduled ? <PauseCircle className="size-4 shrink-0" aria-hidden="true" /> : null}
        <span className={compact ? "min-w-0 flex-auto whitespace-normal break-words" : "min-w-0 flex-1"}>{compact && !recovering ? <AlertCircle className="mr-1 inline size-3 shrink-0 align-text-bottom text-destructive" aria-hidden="true" /> : null}{primaryContent}
          {addedReason && (!recovering || decisive) ? <span className="block">{addedReason}</span> : null}
          {countdown ? <span className="block">{countdown}</span> : null}
          {alternative ? <span className="block">{alternative}</span> : null}
          {retryNote ? <span className="block" data-testid="retry-conversation">{retryNote}</span> : null}
        </span>
        {retryRequired &&
          <Button variant="outline" size={compact ? "xs" : "sm"} className="shrink-0" disabled={(optimistic && !takingLonger) || retryWaiting || observedRunPending} onClick={onRetry} data-testid="task-execution-retry">{optimistic && !takingLonger ? "Retrying…" : "Retry"}</Button>}
      </div>
    </div>);
  }
  if (takingLonger) {
    const takingLongerCanRetry = canRetry && blocker?.canRetry !== false;
    return statusCopy(`Taking longer than usual…${takingLongerCanRetry ? ` ${retryAlternative}` : ""}`, <div role="status" className={cn("flex items-center justify-between gap-2 text-sm text-muted-foreground", className)}><span>Taking longer than usual…{takingLongerCanRetry ? ` ${retryAlternative}` : ""}</span>{takingLongerCanRetry && retryLine}{takingLongerCanRetry && <Button variant="outline" size="sm" disabled={retryWaiting} onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}</div>);
  }
  const repairCanRetry = canRetry && blocker?.canRetry !== false;
  const visibleRepairText = retryInstructionText(sandboxStopUnconfirmed ? sandboxStopUnconfirmedText : repairText, repairCanRetry);
  const repairInstruction = repairRecovering
    ? repairCanRetry ? ` ${retryAlternative}` : ""
    : repairCanRetry && !hasRetryInstruction(repairText)
      ? hasOtherContinuation(repairText) ? ` ${retryAlternative}` : " Press Retry to continue from your saved work." : "";
  const repairProviderFailure = conversationMode && workspaceRepairRequired && observedStatus === "failed"
    ? readProviderFailure(observedResultJson?.providerFailure) ?? presentation?.providerFailure : null;
  const thinkingRefusal = /^pi_(?:thinking_level_unavailable|probe_thinking_mismatch|set_thinking_level_failed):\s*/;
  const repairSelectionReason = repairProviderFailure?.provider === "pi_rpc" && repairProviderFailure.phase === "startup"
    && (repairProviderFailure.category === "model_unavailable"
      || (repairProviderFailure.category === "invalid_request" && thinkingRefusal.test(repairProviderFailure.message)))
    ? repairProviderFailure.message.replace(thinkingRefusal, "").split("; model set '", 1)[0] : "";
  const stoppedSavedInput = personStopped && heldMessageCount > 0 ? savedPersonInput : "";
  if (workspaceRepairRequired) return statusCopy([`${visibleRepairText}${repairInstruction}${stoppedSavedInput}`, repairSelectionReason].filter(Boolean).join(" "),
    <div className={cn(!repairRecovering && "pt-4", className)}>
      <div role="status" aria-label="Task status"
        className={cn("flex items-center gap-3 text-sm", repairRecovering
          ? "text-muted-foreground" : "rounded-lg bg-destructive/10 p-4 text-foreground")}>
        {repairRecovering ? <PauseCircle className="size-4 shrink-0" aria-hidden="true" />
          : <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />}
        <span className="min-w-0 flex-1">{visibleRepairText}{repairInstruction}{stoppedSavedInput}{repairSelectionReason && <span className="block break-words">{repairSelectionReason}</span>}{repairCanRetry && retryLine}</span>
        {repairCanRetry && <Button variant="outline" size="sm" disabled={retryWaiting} onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
      </div>
    </div>
  );
  const step = !optimistic && presentation?.responsibility === "system" && presentation.recoveryStep
    && ["working", "retry_scheduled"].includes(presentation.state) ? recoveryStepText[presentation.recoveryStep] : null;
  const retryIn = formatRetryIn(presentation?.nextRetryAt);
  if (!optimistic && presentation?.state === "waiting_for_user" && presentation.userAction === "question") return null;
  if (!optimistic && !presentation?.retryWait && presentation?.configurationLimitFailure && presentation.state === "failed") {
    const skillsHref = presentation.configurationLimitFailure.manageSkills !== false
      ? deriveAgentSkillsHref(agentConfigHref)
      : undefined;
    return (
      <div className={cn("pt-4", className)}>
        <div role="status" aria-label="Task status" className="flex items-center justify-between gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground">
          <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
          <span className="min-w-0 flex-1">{presentation.configurationLimitFailure.message}
            {recoveryRetryAllowed && retryConversation ? <span className="block" data-testid="retry-conversation">{retryConversation}</span> : null}</span>
          <div className="flex shrink-0 items-center gap-2">
            {skillsHref && (
              <Button variant="outline" size="sm" asChild data-testid="task-execution-manage-skills">
                <Link to={skillsHref}>Manage agent skills</Link>
              </Button>
            )}
            {/* The same Retry gates as the recovery card: drawn disabled until a fresh read confirms the run. */}
            {recoveryRetryAllowed && (
              <Button variant="outline" size="sm" disabled={retryWaiting || observedRunPending} onClick={onRetry} data-testid="task-execution-retry">Retry</Button>
            )}
          </div>
        </div>
      </div>
    );
  }
  const needsSignIn = presentation?.userAction === "reconnect";
  if (!optimistic && !presentation?.retryWait && presentation?.providerFailure && ["failed", "retry_scheduled", "waiting_for_user"].includes(presentation.state)) {
    const retryingAutomatically =
      presentation.state === "retry_scheduled" &&
      presentation.responsibility === "system" &&
      !needsSignIn &&
      presentation.userAction !== "provider_billing" &&
      !isBudgetWait(presentation);
    // Saved-work recovery is what the task waits for, so name it over the
    // generic automatic-retry line while keeping the provider explanation.
    const writeAgain = refusal && !goesOnByItself ? WRITE_AGAIN : null;
    return statusCopy(refusal ? [refusal, writeAgain].filter(Boolean).join(" ") : `${providerFailureTitle(presentation.providerFailure)}. ${localizeResetTime(presentation.providerFailure)}`, <ProviderFailureNotice failure={presentation.providerFailure} tone={retryingAutomatically ? "info" : "danger"}
      retryingAutomatically={retryingAutomatically} className={cn(!retryingAutomatically && "mt-4", className)}
      actions={<>
        {needsSignIn && <SignInActionButton preconfiguredHome={preconfiguredHome} agentConfigHref={agentConfigHref} />}
        {presentation.userAction === "provider_billing" && <Button variant="outline" size="sm" asChild><Link to="/apps">Review AI account</Link></Button>}
        {canRetry && presentation.canRetry && <Button variant="outline" size="sm" disabled={retryWaiting} onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
      </>}>
      {writeAgain && <p>{writeAgain}</p>}
      {retryConversation && <p data-testid="retry-conversation">{retryConversation}</p>}
      {presentation.state === "retry_scheduled" && !needsSignIn && <p>{step ? `${step}. ${retryIn}` : `Paperclip will retry automatically. ${retryIn}`}</p>}
      {needsSignIn && <p>{signInGuidanceText(preconfiguredHome, presentation.canRetry)}</p>}
      {presentation.userAction === "provider_billing" && <p>Check your provider account’s billing and usage allowance, then retry.</p>}
      {isBudgetWait(presentation) && <p data-testid="task-execution-waiting">It is waiting for the budget to allow new work. Raise the budget in Costs.</p>}
    </ProviderFailureNotice>);
  }
  if (step && presentation?.state === "working") return statusCopy(`${step}…`, <div role="status" aria-label="Task status"
    className={cn("text-sm text-muted-foreground", className)}>{`${step}…`}</div>);
  if (!optimistic && presentation?.state === "working" && presentation.retryAction === "move_forward" && presentation.canRetry)
    return statusCopy("Waiting for the agent to finish other work. Paperclip continues this task by itself.", <div role="status" aria-label="Task status" className={cn("flex items-center justify-between gap-3 text-sm text-muted-foreground", className)}>
      <span className="min-w-0 flex-1">Waiting for the agent to finish other work. Paperclip continues this task by itself.</span>
      {canRetry && <Button variant="outline" size="sm" className="shrink-0" disabled={retryWaiting} onClick={onRetry} data-testid="task-execution-move-forward">Move it forward now</Button>}
    </div>);
  // A task that has not started yet names the admission hold it waits for.
  if (!optimistic && presentation?.state === "working" && presentation.retryWait) {
    const dependencies = presentation.retryWait.reason === "dependency_blocked" ? blockers ?? [] : [];
    const unfinished = dependencies.filter(blocker => isLockedIssueStub(blocker) || blocker.status !== "done");
    const waitingOn = unfinished.length ? unfinished : dependencies;
    const waitText = retryWaitText(presentation);
    return statusCopy(waitText, <div role="status" aria-label="Task status" className={cn("text-sm text-muted-foreground", className)}>
      <p>{waitText}</p>
      {waitingOn.length ? <ul className="mt-1 space-y-0.5" data-testid="retry-waiting-on">
        {waitingOn.map(blocker => isLockedIssueStub(blocker)
          ? <li key={blocker.id} className="flex min-w-0 items-center gap-2"><LockedIssueChip identifier={blocker.identifier} /></li>
          : <li key={blocker.id} className="flex min-w-0 items-center gap-2">
          <Link to={createIssueDetailPath(blocker.identifier ?? blocker.id)}
            className="font-mono text-xs text-foreground underline-offset-2 hover:underline">
            {blocker.identifier ?? "Task"}
          </Link>
          <span className="min-w-0 truncate">{blocker.title}</span>
          <span className="shrink-0 text-xs">{blockerAction[blocker.status] ?? blocker.status.replace(/_/g, " ")}</span>
        </li>)}
      </ul> : null}
    </div>);
  }
  if (!optimistic && presentation?.userAction === "confirm_run_stopped" && presentation.observedRunId && issueId && companyId) {
    const runId = presentation.observedRunId;
    return statusCopy(presentation.retryWait?.message ?? "Paperclip can't confirm that the previous run stopped. Your message is saved.", <PreviousServerStopConfirmation key={`${issueId}:${runId}`} runId={runId} formId={runId} issueId={issueId} companyId={companyId}
      className={className} confirmStop={stopEvidence => issuesApi.confirmRunStopped(issueId, { runId, stopEvidence })}
      copy={{ waiting: presentation.retryWait?.message ?? "Paperclip can't confirm that the previous run stopped. Your message is saved.",
        question: "How did you confirm that no agent is still working on this task?",
        placeholder: "For example: no codex or claude process for this task is running on the server host.",
        resuming: "Starting your Retry…", confirm: "Confirm it stopped" }} />);
  }
  // Other person-owned decisions have their own card on the task (approval,
  // project access, ...). A budget hold has none, so name it here and keep the
  // failure visible. The saved attempt starts by itself once the budget allows.
  if (!optimistic && presentation?.state === "waiting_for_user" && needsSignIn && presentation.canRetry) return statusCopy([signInGuidanceText(preconfiguredHome, true), retryConversation].filter(Boolean).join(" "),
    <InlineBanner tone="danger" title="Sign-in required" className={className}
      actions={<>
        <SignInActionButton preconfiguredHome={preconfiguredHome} agentConfigHref={agentConfigHref} />
        {canRetry && <Button variant="outline" size="sm" disabled={retryWaiting} onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
      </>}>
      <p>{signInGuidanceText(preconfiguredHome, true)}</p>
      {retryConversation && <p data-testid="retry-conversation">{retryConversation}</p>}
    </InlineBanner>
  );
  if (!optimistic && presentation && isBudgetWait(presentation)) return statusCopy(budgetWaitText(presentation),
    <div className={cn("pt-4", className)}>
      <div role="status" aria-label="Task status" data-testid="task-execution-waiting"
        className="flex items-center gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground">
        <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
        <span className="min-w-0 flex-1">{budgetWaitText(presentation)}</span>
      </div>
    </div>
  );
  if (!optimistic && presentation?.userAction === "unblock") return (
    <div className={cn("pt-4", className)}>
      <div role="status" aria-label="Task status" data-testid="task-execution-waiting"
        className="flex items-center justify-between gap-3 rounded-lg bg-destructive/10 p-4 text-sm text-foreground">
        <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />
        <span className="min-w-0 flex-1">The agent stopped and needs your help to continue. Read its last comment, do what it asks{canRetry && presentation.canRetry ? ", then Retry." : "."}
          {retryConversation ? <span className="block" data-testid="retry-conversation">{retryConversation}</span> : null}</span>
        {canRetry && presentation.canRetry && <Button variant="outline" size="sm" className="shrink-0" disabled={retryWaiting} onClick={onRetry} data-testid="task-execution-retry">Retry</Button>}
      </div>
    </div>
  );
  // Fork: a late Stop leaves a wait that no card names. Say so calmly; it is not a failure.
  if (stoppedContinuation) {
    const stoppedCopy = `${stoppedByViewer ? "You stopped this task." : "This task was stopped."} ${retryRunAllowed
      ? "Send a message or press Retry to continue." : "Send a message to continue."}`;
    return statusCopy(stoppedCopy, <div role="status" aria-label="Task status" className={cn("flex items-center gap-3 pt-4 text-sm text-muted-foreground", className)}>
      <PauseCircle className="size-4 shrink-0" aria-hidden="true" />
      <span className="min-w-0 flex-1">{stoppedCopy}</span>
      {retryRunAllowed && <Button variant="outline" size="sm" className="shrink-0" disabled={optimistic || retryWaiting || observedRunPending} onClick={onRetry}
        data-testid="task-execution-retry">{optimistic ? "Retrying…" : "Retry"}</Button>}
    </div>);
  }
  if ((optimistic && !savedMessageBlocked) || !presentation || presentation.responsibility !== "system" ||
      !["failed", "retry_scheduled"].includes(presentation.state)) return null;
  const finalRetryEnabled = canRetry && presentation.canRetry && !optimistic;
  const finalCopy = retryInstructionText(presentation.state === "retry_scheduled"
    ? step ? `${step}…` : presentation.setupFailure ? `${presentation.setupFailure.message}. ${retryIn}` : retryIn
    : presentation.retryWait?.message ?? (presentation.runtimeSecretFailure
      ? [presentation.runtimeSecretFailure.body, finalRetryEnabled ? presentation.runtimeSecretFailure.nextAction : null].filter(Boolean).join(" ")
      : presentation.workspaceFailure ? `Couldn’t prepare the task folders. ${presentation.workspaceFailure.message}`
      : presentation.setupFailure ? `Couldn’t set up the task workspace. ${presentation.setupFailure.message}. Fix the command in the project’s workspace settings, then retry.`
      : "Couldn’t finish this attempt. Your message is saved."), finalRetryEnabled);
  const finalWaiting = presentation.state === "retry_scheduled" || isWaitingCopy(finalCopy);
  const finalAlternative = finalWaiting && finalRetryEnabled ? retryAlternative : "";
  const finalNote = finalRetryEnabled ? retryConversation : undefined;
  return statusCopy([finalCopy, finalAlternative, finalNote].filter(Boolean).join(" "),
    <div className={cn(!compact && !finalWaiting && "pt-4", className)}>
      <div role="status" aria-label="Task status" className={compact ? cn("flex min-w-0 flex-wrap items-center gap-2 text-xs", !finalWaiting ? "text-destructive" : "text-muted-foreground") : cn(
        "flex items-center justify-between gap-3 text-sm",
        !finalWaiting ? "rounded-lg bg-destructive/10 p-4 text-foreground" : "text-muted-foreground",
      )}>
        {!compact && !finalWaiting && <AlertCircle className="size-5 shrink-0 text-destructive" aria-hidden="true" />}
        <span className={compact ? "min-w-0 flex-auto whitespace-normal break-words" : "min-w-0 flex-1"}>{compact && !finalWaiting ? <AlertCircle className="mr-1 inline size-3 shrink-0 align-text-bottom text-destructive" aria-hidden="true" /> : null}{finalCopy}{finalAlternative ? ` ${finalAlternative}` : ""}
          {!presentation.retryWait && !presentation.runtimeSecretFailure && !presentation.workspaceFailure && !presentation.setupFailure ? newSession : null}
          {finalNote ? <span className="block" data-testid="retry-conversation">{finalNote}</span> : null}
        </span>
        {canRetry && presentation.canRetry && <Button variant="outline" size="sm" className="shrink-0" disabled={optimistic || retryWaiting} onClick={onRetry} data-testid="task-execution-retry">{optimistic ? "Retrying…" : "Retry"}</Button>}
      </div>
    </div>
  );
}

import type { TaskInterruptionPresentation } from "@paperclipai/shared";

/** A completion can be superseded after startup, but before provider dispatch. */
export function isSupersededChatCompletion(status?: string, errorCode?: string | null) {
  return status === "cancelled" && errorCode === "chat_completion_superseded";
}

/** A startup cancellation fence alone also covers budget stops, not just person Stop. */
export function isPersonStoppedRun(run: { errorCode?: string | null; resultJson?: Record<string, unknown> | null } | undefined) {
  const cancellation = run?.resultJson?.cancellation as { source?: string; initiator?: { type?: string } } | undefined;
  return Boolean(run?.resultJson?.personStop ||
    (cancellation?.source === "operator" && cancellation.initiator?.type === "user"));
}

type ObservedRun = { agentId?: string | null; errorCode?: string | null; resultJson?: Record<string, unknown> | null } | undefined;

/** The task's verdict says when it observed a person's own Stop; the run's record, read separately, may not show it yet. */
const isObservedPersonStop = (presentation: TaskInterruptionPresentation | null | undefined, run: ObservedRun) =>
  presentation?.observedRunPersonStopped === true || isPersonStoppedRun(run);

const STOPPED_ACCEPTED_CONFIRMATION_RETRY_REASON = "stopped_accepted_confirmation";

const isStoppedAcceptedConfirmation = (presentation: TaskInterruptionPresentation | null | undefined) =>
  presentation?.canRetry === true && presentation.retryWait?.reason === STOPPED_ACCEPTED_CONFIRMATION_RETRY_REASON;

export const isStoppedContinuationWait = (presentation: TaskInterruptionPresentation | null | undefined) =>
  presentation?.stoppedContinuation != null && presentation.state === "waiting_for_user" && presentation.responsibility === "user"
    && !presentation.userAction && presentation.canRetry === true;

/** The page notice and the inline Retry both ask this: a person's own Stop is never a Retry unless the server
 * explicitly offers Retry for a stranded accepted confirmation card, and the server refuses a Retry of a run whose
 * agent no longer has the task. */
export function isObservedRunRefused(presentation: TaskInterruptionPresentation | null | undefined, run: ObservedRun, assigneeAgentId?: string | null) {
  return (!isStoppedAcceptedConfirmation(presentation) && !isStoppedContinuationWait(presentation) && isObservedPersonStop(presentation, run))
    || !!run?.agentId && !!assigneeAgentId && run.agentId !== assigneeAgentId;
}

/** C31 blocks Retry of the refused run, not every older attempt. At C31 v11
 * the cause attributes a contributor to the selected composition; it does not
 * prove that part alone exceeds the bound. Task Retry changes protected source
 * origins; Agent Chat selects the older request's IDs. Queue/command composition
 * is checked independently. Every kind is therefore UNKNOWN for an older run
 * from this receipt alone: keep base behaviour, including ordinary canRetry=false. */
export function isExecutionRetryRefused(presentation?: TaskInterruptionPresentation | null, errorCode?: string | null, resultJson?: Record<string, unknown> | null) {
  const permanentRefusal = "native_turn_prompt_exceeds_command_bound";
  return resultJson?.nativeTurnPromptRefusalCause != null || errorCode === permanentRefusal || presentation?.failure?.code === permanentRefusal;
}

/** Ordinary working/resolved projections are not recovery ownership. */
export function isConversationRecovery(presentation: TaskInterruptionPresentation | null | undefined, observedStatus?: string) {
  return presentation?.responsibility === "system" && ["working", "retry_scheduled", "failed"].includes(presentation.state)
    && observedStatus !== "person_stopped" && !presentation.projectAccess && !presentation.setupFailure && !presentation.workspaceFailure && !presentation.runtimeSecretFailure
    // A configuration limit names what the person must change; its own card says it.
    && !presentation.configurationLimitFailure
    && presentation.retryWait?.reason !== "dependency_blocked"
    && presentation.retryWait?.reason !== STOPPED_ACCEPTED_CONFIRMATION_RETRY_REASON
    && presentation.retryAction !== "move_forward"
    && (presentation.state !== "working" || Boolean(presentation.recoveryStep)
      || ["failed", "cancelled", "timed_out", "interrupted", "scheduled_retry"].includes(observedStatus ?? ""));
}

/** A wait for a computer is not a failure to recover from. The server's sentence for it names the sandbox provider. */
export const isComputerWait = (presentation?: TaskInterruptionPresentation | null) =>
  presentation?.retryWait?.reason === "environment_provider_wait";
export const retryWaitText = (presentation: TaskInterruptionPresentation) => isComputerWait(presentation)
  ? "Waiting for a computer. The agent starts automatically as soon as there is one." : presentation.retryWait!.message;

export { isObservedPersonStop, isStoppedAcceptedConfirmation };

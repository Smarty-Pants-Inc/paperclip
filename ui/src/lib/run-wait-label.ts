import type { ExecutionProjection, IssueThreadInteraction, TaskInterruptionPresentation } from "@paperclipai/shared";
import type { IssueChatLinkedRun } from "./issue-chat-messages";
import { CONTINUATION_WAIT_LABEL, isContinuationReason } from "./runRetryState";

const RETRY_SCHEDULED = "Retry scheduled";

/** A server-owned retry/provider hold is not a final failed attempt. */
export function pendingRunWaitLabel(status: string, execution?: ExecutionProjection | null, interruption?: TaskInterruptionPresentation | null): string | null {
  if (status === "succeeded" || status === "stopping") return null;
  if (execution?.phase === "waiting_for_provider") return execution.label;
  // A turn that broke off is tried again under its own number, so the run stays "running" until then. The server names the next try.
  if (status === "running" && execution?.phase === "retry_scheduled" && execution.retryAt && new Date(execution.retryAt).getTime() > Date.now())
    return execution.label === RETRY_SCHEDULED ? CONTINUATION_WAIT_LABEL : execution.label;
  // History, live status and the interruption can arrive in different orders.
  if (status === "running" || interruption?.observedRunStatus === "running") return null;
  const projected = execution?.phase === "retry_scheduled" ? execution.label : null;
  if (projected && projected !== RETRY_SCHEDULED) return projected;
  if (interruption?.state === "retry_scheduled" && interruption.responsibility !== "user") {
    return interruption.retryWait?.message ?? RETRY_SCHEDULED;
  }
  return projected ?? (status === "scheduled_retry" || status === "retry_scheduled" ? RETRY_SCHEDULED : null);
}

/** The wait of a run that is still "running" while its next try is planned, with the hour if that is more than a minute away. */
export function nextTryLabel(status: string, execution?: ExecutionProjection | null): string | null {
  if (status !== "running" || execution?.phase !== "retry_scheduled") return null;
  const label = pendingRunWaitLabel(status, execution), at = new Date(execution.retryAt ?? Number.NaN);
  return label === CONTINUATION_WAIT_LABEL && at.getTime() - Date.now() > 60_000
    ? `${label} Next try at ${at.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" })}.` : label;
}

/** A retry link also joins successful turns. Never infer success from an unrelated recent run. */
export function isContinuationWait(
  run: Pick<IssueChatLinkedRun, "status" | "execution" | "errorCode"> & {
    startedAt?: Date | string | null;
    scheduledRetryReason?: string | null;
  },
  predecessorStatus: string | undefined,
  interruption?: TaskInterruptionPresentation | null,
  scheduledReason?: string | null,
) {
  if (run.startedAt || !["queued", "scheduled_retry", "retry_scheduled"].includes(run.status)) return false;
  if (predecessorStatus && predecessorStatus !== "succeeded") return false;
  const { execution } = run;
  if (execution && !["queued", "retry_scheduled", "reconnecting"].includes(execution.phase)) return false;
  if (interruption?.observedRunStatus === "running" || interruption?.state === "failed" || interruption?.responsibility === "user" ||
    interruption?.failure || interruption?.providerFailure || interruption?.setupFailure || interruption?.workspaceFailure ||
    interruption?.runtimeSecretFailure || interruption?.configurationLimitFailure || interruption?.retryScheduledReason ||
    interruption?.recoveryStep || interruption?.retryRefusal ||
    (interruption?.retryWait && interruption.retryWait.message !== RETRY_SCHEDULED)) return false;
  const label = pendingRunWaitLabel(run.status, execution, interruption);
  if (label && label !== RETRY_SCHEDULED) return false;
  const reason = run.scheduledRetryReason ?? scheduledReason ?? run.errorCode ?? execution?.cause;
  // Preserve concrete admission holds even if the run was originally created by a limit.
  if (execution?.phase === "queued" && execution.cause && !isContinuationReason(execution.cause) &&
    !["agent_at_capacity", "server_at_capacity"].includes(execution.cause)) return false;
  // The explicit limit also survives a compact read that omitted the previous turn.
  if (isContinuationReason(reason)) return true;
  return predecessorStatus === "succeeded" && (!reason ||
    ["issue_status_changed", "issue_continuation_needed", "agent_at_capacity", "server_at_capacity"].includes(reason));
}

/** Yield is continuation authority, not evidence that a person owes an answer. */
export function runWaitLabel(
  result: Record<string, unknown> | null,
  resultJson: Record<string, unknown> | null | undefined,
  interactions: readonly IssueThreadInteraction[],
  runId: string,
  personId?: string | null,
): string | null {
  const pending = interactions.filter(item => item.sourceRunId === runId && item.status === "pending" && !item.dismissedAt);
  const question = pending.find(item => !item.addresseeAgentId && item.kind === "ask_user_questions");
  if (question) return !question.addresseeUserId || question.addresseeUserId === personId
    ? "Waiting for your answer." : "Waiting for an answer.";
  if (pending.some(item => !item.addresseeAgentId && ["request_confirmation", "request_checkbox_confirmation", "request_item_verdicts"].includes(item.kind))) return "Waiting for approval.";
  if (pending.some(item => item.kind === "connection_intent")) return "Waiting for access.";
  if (pending.some(item => item.addresseeAgentId)) return "Waiting for another agent.";
  const continuation = result?.continuation as { kind?: string } | null | undefined;
  const reason = resultJson?.finalizationReasonCode;
  if (continuation?.kind === "monitor" || reason === "scheduled_monitor_waiting") return "Waiting for the scheduled check.";
  if (continuation?.kind === "delegated_issue") return "Waiting for the delegated task.";
  if (continuation?.kind === "same_agent") return "Waiting to continue.";
  if (continuation?.kind === "retry") return "Waiting to retry.";
  const reasons: Record<string, string> = {
    native_child_completion_pending: "Waiting for the child task.",
    durable_dependency_blocker_bound: "Waiting for dependencies.",
    required_quality_review_incomplete: "Waiting for review.",
    native_review_unresolved: "Waiting for review.",
    execution_stage_review_required: "Waiting for review.",
    governed_gate_pending: "Waiting for approval.",
    governed_response_waiting: "Waiting for a response.",
    actionable_attention_pending: "Waiting for a response.",
    external_chat_response_waiting: "Waiting for a response in the connected conversation.",
    board_response_waiting: "Waiting for the next message.",
    response_wake_waiting_for_input: "Waiting for the next message.",
    native_plan_accepted_waiting_for_continuation: "Waiting for your next instruction.",
    response_wait_pause_preserved: "Paused.",
  };
  if (typeof reason === "string" && reasons[reason]) return reasons[reason];
  // response_wake also includes automated/delegated responses. With no current
  // addressee or named reason, do not invent an owner from a summary or yield.
  return null;
}

import type { ExecutionProjection, IssueThreadInteraction, TaskInterruptionPresentation } from "@paperclipai/shared";

/** A server-owned retry/provider hold is not a final failed attempt. */
export function pendingRunWaitLabel(status: string, execution?: ExecutionProjection | null, interruption?: TaskInterruptionPresentation | null): string | null {
  if (execution && ["retry_scheduled", "waiting_for_provider"].includes(execution.phase)) return execution.label;
  if (interruption?.state === "retry_scheduled" && interruption.responsibility !== "user") return interruption.retryWait?.message ?? "Retry scheduled";
  return status === "scheduled_retry" || status === "retry_scheduled" ? "Retry scheduled" : null;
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
  if (continuation?.kind === "case_handoff" || reason === "case_handoff_waiting_for_release") return "Waiting for the handoff.";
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

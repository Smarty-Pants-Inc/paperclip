/**
 * Server-side twin of `ui/src/lib/asked-turn.ts`: a native turn that ENDED BY
 * ASKING THE PERSON (`request_human_input`) can record `turn.cancelled` (null
 * error) before the accepted result of a run whose stop reason is completed.
 * It is not cancelled or failed; the person owes the answer. Keep both twins
 * aligned so the execution projection, attention and the task chat agree.
 */
export const ASKED_TURN_WAIT_LABEL = "Waiting for your answer";

export const HUMAN_INPUT_INTERACTION_KINDS: ReadonlySet<string> = new Set([
  "ask_user_questions",
  "request_confirmation",
  "request_checkbox_confirmation",
  "request_item_verdicts",
  "connection_intent",
]);

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function text(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function hasSucceededStopReason(value: unknown): boolean {
  const object = record(value);
  if (!object) return false;
  if (object.stopReason === "completed") return true;
  const stopReason = record(object.stopReason);
  if (stopReason?.code === "completed") return true;
  return false;
}

/** True when the saved run row proves the accepted result completed well. */
export function runResultProvesCompletion(resultJson: unknown): boolean {
  const result = record(resultJson);
  if (!result) return false;
  const acceptedOutcome = record(result.acceptedOutcome);
  if (acceptedOutcome?.runTerminalState === "succeeded") return true;
  if (result.prpRunTerminalState === "succeeded") return true;
  const terminal = record(result.terminal);
  if (terminal?.runTerminalState === "succeeded" && terminal?.turnTerminalState === "completed") return true;
  if (hasSucceededStopReason(result)) return true;
  for (const key of ["terminal", "nativeTerminal", "result", "nativeResult", "execution"]) {
    if (hasSucceededStopReason(result[key])) return true;
  }
  return false;
}

/** A person's own Stop owns its ending even when a card was open. */
export function runResultHasPersonStop(resultJson: unknown): boolean {
  const result = record(resultJson);
  if (!result) return false;
  if (result.personStop !== undefined && result.personStop !== null) return true;
  if (result.nativeCancellation !== undefined && result.nativeCancellation !== null) return true;
  if (result.executionCancellation !== undefined && result.executionCancellation !== null) return true;
  if (typeof result.cancelledByActorType === "string" && result.cancelledByActorType.length > 0) return true;
  if (typeof result.cancelledByUserId === "string" && result.cancelledByUserId.length > 0) return true;
  return false;
}

export interface AskedTurnInput {
  runStatus?: string | null;
  resultJson?: Record<string, unknown> | null;
  /** Interaction kinds the run left open (pending) on the task. */
  pendingKinds?: readonly string[] | null;
  lastTool?: string | null;
  turnEventType?: string | null;
  turnError?: unknown;
  personStopped?: boolean | null;
}

export function hasOpenHumanInputInteraction(input: { pendingKinds?: readonly string[] | null }): boolean {
  return (input.pendingKinds ?? []).some((kind) => HUMAN_INPUT_INTERACTION_KINDS.has(kind));
}

/**
 * Classifies a native ending. Waiting-for-answer requires a completed/succeeded
 * run proof, no turn error, no person-stop evidence, and either the last tool
 * was `request_human_input` or an open human-input interaction remains.
 */
export function classifyServerTurnOutcome(input: AskedTurnInput): "completed" | "failed" | "interrupted" | "cancelled" | "waiting_for_answer" {
  if (input.personStopped || runResultHasPersonStop(input.resultJson)) return "cancelled";
  const turnType = text(input.turnEventType);
  const hasError = input.turnError !== undefined && input.turnError !== null;
  const succeeded = input.runStatus === "succeeded" || runResultProvesCompletion(input.resultJson);
  const asked = input.lastTool === "request_human_input" || hasOpenHumanInputInteraction(input);
  const waiting = succeeded && !hasError && asked;
  if (turnType === "turn.failed") return "failed";
  if (turnType === "turn.interrupted") return "interrupted";
  if (turnType === "turn.cancelled") {
    if (hasError) return "failed";
    return waiting ? "waiting_for_answer" : "cancelled";
  }
  if (hasError) return "failed";
  if (input.runStatus === "interrupted") return "interrupted";
  if (input.runStatus === "failed" || input.runStatus === "timed_out") return "failed";
  if (input.runStatus === "cancelled") return waiting ? "waiting_for_answer" : "cancelled";
  if (input.runStatus === "succeeded" || turnType === "turn.completed") return waiting ? "waiting_for_answer" : "completed";
  return "cancelled";
}

export function isAskedTurnWaiting(input: AskedTurnInput): boolean {
  return classifyServerTurnOutcome(input) === "waiting_for_answer";
}

export function askedTurnWaitLabel(input: AskedTurnInput): string | null {
  return isAskedTurnWaiting(input) ? ASKED_TURN_WAIT_LABEL : null;
}

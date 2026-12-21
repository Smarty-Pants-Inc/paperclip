/**
 * Shared classification for a native turn that ENDED BY ASKING THE PERSON.
 *
 * A native turn that stops on `request_human_input` can record a
 * `turn.cancelled` (status cancelled, error null) before the accepted result
 * of a run whose stop reason is completed. That is not a failed or cancelled
 * turn: the person owes the answer. Every surface that names a run ending
 * (protocol registry, transcript, task-chat label, attention) reads this helper
 * so the words stay the same everywhere.
 */
export const ASKED_TURN_WAIT_LABEL = "Waiting for your answer";

/** Interaction kinds whose open card waits on a person's answer. */
export const HUMAN_INPUT_INTERACTION_KINDS: ReadonlySet<string> = new Set([
  "ask_user_questions",
  "request_confirmation",
  "request_checkbox_confirmation",
  "request_item_verdicts",
  "connection_intent",
]);

export type TurnOutcome =
  | "completed"
  | "failed"
  | "interrupted"
  | "cancelled"
  | "waiting_for_answer";

export type TurnEventType = string;

export interface TurnOutcomeEvent {
  eventType?: string | null;
  type?: string | null;
  seq?: number;
  payload?: unknown;
}

export interface TurnOutcomeInteraction {
  kind?: string | null;
  status?: string | null;
  sourceRunId?: string | null;
  dismissedAt?: string | Date | null;
  dismissed?: boolean | null;
}

export interface TurnOutcomeInput {
  turnEventType?: TurnEventType | null;
  /** Non-null means the cancelled turn carried an error and still reads failed. */
  turnError?: unknown;
  runStatus?: string | null;
  stopReason?: string | null;
  /** Explicit evidence the run itself succeeded (accepted result, stopReason completed). */
  runSucceeded?: boolean | null;
  /** Saved `resultJson` from the run row, when available. */
  resultJson?: Record<string, unknown> | null;
  events?: readonly TurnOutcomeEvent[] | null;
  interactions?: readonly TurnOutcomeInteraction[] | null;
  runId?: string | null;
  /** True when a person's Stop owns this ending; Stop always stays cancelled/stopped. */
  personStopped?: boolean | null;
  /** Last tool name, when the caller already knows it. */
  lastTool?: string | null;
}

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : null;
}

function text(value: unknown): string | null {
  return typeof value === "string" && value.length > 0 ? value : null;
}

function eventTypeOf(event: TurnOutcomeEvent): string | null {
  const payload = record(event.payload);
  const envelope = record(payload?.prpEvent);
  const inner = record(envelope?.payload);
  return text(event.eventType) ?? text(event.type)
    ?? text(envelope?.eventType) ?? text(payload?.eventType) ?? text(inner?.eventType);
}

function toolNameFromPayload(payload: Record<string, unknown> | null): string | null {
  if (!payload) return null;
  const item = record(payload.item);
  const inner = record(payload.payload);
  const innerItem = record(inner?.item);
  for (const source of [payload, item, inner, innerItem]) {
    if (!source) continue;
    for (const key of ["toolName", "name", "tool", "operationId", "operation", "rawName"]) {
      const value = text(source[key]);
      if (value) return value;
    }
  }
  return null;
}

/** Walks events in sequence order and returns the last tool name that ran. */
export function lastToolName(events: readonly TurnOutcomeEvent[] | null | undefined): string | null {
  if (!events?.length) return null;
  const ordered = [...events].sort((a, b) => (a.seq ?? 0) - (b.seq ?? 0));
  let lastTool: string | null = null;
  for (const event of ordered) {
    const type = eventTypeOf(event) ?? "";
    const payload = record(event.payload);
    const envelope = record(payload?.prpEvent);
    const inner = record(envelope?.payload) ?? payload;
    const item = record(inner?.item);
    const lowerType = type.toLowerCase();
    const isToolEvent = lowerType.startsWith("tool.")
      || lowerType.startsWith("semantic_tool.")
      || lowerType.startsWith("mcp_app.tool_")
      || lowerType === "semantic_tool"
      || lowerType.includes("tool.call");
    if (isToolEvent) {
      const name = toolNameFromPayload(inner) ?? toolNameFromPayload(record(inner?.result))
        ?? toolNameFromPayload(item);
      // A semantic operation result names its tool under `operationId`; a
      // provider tool event names it under `name`.
      if (name) lastTool = name;
      continue;
    }
    if (item && text(item.type)?.toLowerCase().includes("tool")) {
      const name = toolNameFromPayload(item);
      if (name) lastTool = name;
    }
  }
  return lastTool;
}

export function hasOpenHumanInputInteraction(input: {
  interactions?: readonly TurnOutcomeInteraction[] | null;
  runId?: string | null;
}): boolean {
  const pending = (input.interactions ?? []).filter((item) =>
    item.status === "pending"
    && !item.dismissedAt
    && item.dismissed !== true
    && (!input.runId || item.sourceRunId === input.runId));
  return pending.some((item) => item.kind != null && HUMAN_INPUT_INTERACTION_KINDS.has(item.kind));
}

export function runSucceededEvidence(input: Pick<TurnOutcomeInput, "runStatus" | "stopReason" | "runSucceeded" | "resultJson">): boolean {
  if (input.runSucceeded === true) return true;
  if (input.runStatus === "succeeded") return true;
  const result = record(input.resultJson);
  if (result) {
    const terminal = record(result.terminal);
    const acceptedOutcome = record(result.acceptedOutcome);
    if (acceptedOutcome?.runTerminalState === "succeeded") return true;
    if (result.prpRunTerminalState === "succeeded") return true;
    if (terminal?.runTerminalState === "succeeded" && terminal?.turnTerminalState === "completed") return true;
    if (result.stopReason === "completed") return true;
  }
  if (input.stopReason === "completed") return true;
  return false;
}

/**
 * Classifies one native ending. The waiting-for-answer case requires ALL of:
 * a succeeded/completed run, no turn error, and either the last tool was
 * `request_human_input` or a human-input interaction is still open. Controls:
 * a person's Stop stays cancelled, an interrupted turn stays interrupted, and
 * an errored turn stays failed.
 */
export function classifyTurnOutcome(input: TurnOutcomeInput): TurnOutcome {
  if (input.personStopped) return "cancelled";
  const turnType = text(input.turnEventType);
  const hasError = input.turnError !== undefined && input.turnError !== null;
  const succeeded = runSucceededEvidence(input);
  const lastTool = input.lastTool ?? lastToolName(input.events);
  const asked = lastTool === "request_human_input"
    || hasOpenHumanInputInteraction({ interactions: input.interactions, runId: input.runId });
  const waiting = succeeded && !hasError && asked;

  if (turnType === "turn.failed") return "failed";
  if (turnType === "turn.interrupted") return "interrupted";
  if (turnType === "turn.cancelled") {
    if (hasError) return "failed";
    if (waiting) return "waiting_for_answer";
    return "cancelled";
  }
  if (hasError) return "failed";
  if (input.runStatus === "interrupted") return "interrupted";
  if (input.runStatus === "failed" || input.runStatus === "timed_out") return "failed";
  if (input.runStatus === "cancelled") {
    return waiting ? "waiting_for_answer" : "cancelled";
  }
  if (turnType === "turn.completed" || succeeded) {
    return waiting ? "waiting_for_answer" : "completed";
  }
  return input.runStatus === "queued" || input.runStatus === "running" ? "completed" : "cancelled";
}

export function isAskedTurnWaiting(input: TurnOutcomeInput): boolean {
  return classifyTurnOutcome(input) === "waiting_for_answer";
}

/** Presentation label for a waiting asked turn; null for every other ending. */
export function askedTurnWaitLabel(input: TurnOutcomeInput): string | null {
  return isAskedTurnWaiting(input) ? ASKED_TURN_WAIT_LABEL : null;
}

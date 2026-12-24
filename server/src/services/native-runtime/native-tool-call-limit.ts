// Fork: the Pi driver's per-run tool-call cap. When a run reaches it, the pack's proxy refuses further tool calls and
// the Runner records one provider notice whose category is this code on the run's turn. Paperclip then continues the task itself
// on the same task session, as it does for the Runner's receipt limit, instead of leaving the agent to block the task
// on its own limit. A bounded count of consecutive continuations; past it, the board gets a plain reason.
// Constants and pure checks only: execution-recovery-attempt.ts imports this module. The Runner's notice is read with
// verifiedTurnSignalSequence(db, run, turnId, NATIVE_TOOL_CALL_LIMIT_NOTICE).

export const NATIVE_TOOL_CALL_LIMIT_CODE = "pi_tool_call_limit_reached";
/** The pack's proxy sends a `warning` with this code on the bound Pi turn; the Runner keeps the code as the category. */
export const NATIVE_TOOL_CALL_LIMIT_NOTICE = {
  eventType: "provider.notice.recorded", field: "category", value: NATIVE_TOOL_CALL_LIMIT_CODE,
} as const;
export const CAP_START_REFUSED = "pi_tool_call_limit_start_refused";
export const CAP_START_MESSAGE = "The automatic continuation stood down. Retry the task when it is ready.";
export const NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_CODE = "pi_tool_call_limit_continuation_exhausted";
export const RUN_LIMIT_MAX_CONTINUATIONS = 3;
export const NATIVE_TOOL_CALL_LIMIT_CONTINUATION_DELAY_MS = 5_000;
export const NATIVE_TOOL_CALL_LIMIT_MESSAGE =
  "The run reached its per-run tool-call limit. Paperclip continues the task in a new run on the same session.";
export const NATIVE_TOOL_CALL_LIMIT_HINT = "The previous run stopped because it reached the per-run tool-call limit. "
  + "Paperclip continued this task in a new run on the same session; nothing is blocked. "
  + "Continue from where the previous run stopped: check the workspace files, this task's documents and its comments before repeating a step, "
  + "and never post a comment or save a document that already exists. Do not re-read data you already have. "
  + "Finish the task when it is actually done; do not report a blocker for the tool-call limit.";
export const NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_ACTION =
  `The task needed more than ${RUN_LIMIT_MAX_CONTINUATIONS + 1} runs at the per-run tool-call limit. `
  + "Split it into smaller tasks, or retry it to give the agent more runs.";

// Fork: the per-run limit on writes to other tasks (cross-issue-influence-limit.ts). A run the server refused for it
// (an issue.cross_issue_influence_cap_rejected row) that ends with its task unfinished continues the same way as a
// run stopped by the tool-call cap: shared ceiling, delay and admission rules, but its own code and hint.
// Each new run starts with a fresh write count. Only Pi can keep the task session.
export const CROSS_ISSUE_CAP_REACHED_CODE = "cross_issue_cap_reached";
export const CROSS_ISSUE_CAP_EXHAUSTED_CODE = "cross_issue_cap_continuation_exhausted";
export const CROSS_ISSUE_CAP_CONTINUATION_DELAY_MS = NATIVE_TOOL_CALL_LIMIT_CONTINUATION_DELAY_MS;
export const CROSS_ISSUE_CAP_MESSAGE =
  "The run reached its per-run limit on writes to other tasks. Paperclip continues the task in a new run.";
export const CROSS_ISSUE_CAP_HINT = "The previous run reached the limit on writes to other tasks. "
  + "Paperclip continued this task in a new run; nothing is blocked. "
  + "Continue the remaining writes from your own task's list. Check each target before writing, and never repeat a write that landed.";
export const CROSS_ISSUE_CAP_EXHAUSTED_ACTION =
  `The task needed more than ${RUN_LIMIT_MAX_CONTINUATIONS + 1} runs at the per-run limit on writes to other tasks. `
  + "Split it into smaller tasks, or retry it to give the agent more runs.";
/** The chain used both limits, so neither limit alone took that many runs. */
export const mixedRunLimitExhaustedAction = (last: "tool-call limit" | "limit on writes to other tasks") =>
  `The task needed more than ${RUN_LIMIT_MAX_CONTINUATIONS + 1} runs in a row at the per-run limits on tool calls and on writes to other tasks. `
  + `The last run reached the ${last}. Split it into smaller tasks, or retry it to give the agent more runs.`;

/** The per-run limits whose continuation shares this mechanism. A run scheduled for one of them is a cap turn. */
export const RUN_LIMIT_CONTINUATION_CODES: readonly string[] = [NATIVE_TOOL_CALL_LIMIT_CODE, CROSS_ISSUE_CAP_REACHED_CODE];
const RUN_LIMIT_DECISION_CODES: readonly string[] = [...RUN_LIMIT_CONTINUATION_CODES,
  NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_CODE, CROSS_ISSUE_CAP_EXHAUSTED_CODE];

export function isRunLimitContinuationCode(code: unknown): code is string {
  return typeof code === "string" && RUN_LIMIT_CONTINUATION_CODES.includes(code);
}

/** On a retry of a start that never reached its turn: the attempt it retries. The cap's rules go on with it. */
export const CAP_START_RETRY_KEY = "capStartRetryOfRunId";

/** Whether an attempt is a run-limit continuation, or the second try of one, which has a retry reason of its own. The key
 * names the direct predecessor, so a copy of this context in a later run says nothing. */
export function continuesRunLimit(run: { scheduledRetryReason?: string | null; retryOfRunId?: string | null;
  contextSnapshot?: Record<string, unknown> | null }) {
  return isRunLimitContinuationCode(run.scheduledRetryReason)
    || Boolean(run.retryOfRunId) && run.contextSnapshot?.[CAP_START_RETRY_KEY] === run.retryOfRunId;
}

/** A status decision that continues a capped run, or gives the board its plain reason after the last one. */
export function isRunLimitDecisionCode(code: unknown): code is string {
  return typeof code === "string" && RUN_LIMIT_DECISION_CODES.includes(code);
}


/**
 * The issue statuses a run's harness checkout may take over. A workspace reconstruction takes only todo. A run-limit
 * continuation (tool calls or writes to other tasks) never takes a blocked task: a person who blocked it after the run was scheduled keeps the task and its
 * unblock descriptor (the checkout would set in_progress and clear both). Others: todo, backlog or blocked, as stock.
 */
export function harnessCheckoutStatuses(context: Record<string, unknown>): string[] {
  if (typeof context.workspaceReconstructionActionId === "string") return ["todo"];
  if (isRunLimitContinuationCode(context.livenessContinuationReason)) return ["todo", "backlog"];
  return ["todo", "backlog", "blocked"];
}

// Fork: the Pi driver's per-run tool-call cap. When a run reaches it, the pack's proxy refuses further tool calls and
// the Runner records one provider notice whose category is this code on the run's turn. Paperclip then continues the task itself
// on the same task session, as it does for the Runner's receipt limit, instead of leaving the agent to block the task
// on its own limit. A bounded count of consecutive continuations; past it, the board gets a plain reason.
// Constants only: execution-recovery-attempt.ts imports this module. The Runner's notice is read with
// verifiedTurnSignalSequence(db, run, turnId, NATIVE_TOOL_CALL_LIMIT_NOTICE).

import { NATIVE_HISTORY_CUT_CODE } from "./native-history-cut.fork.js";

export const NATIVE_TOOL_CALL_LIMIT_CODE = "pi_tool_call_limit_reached";
/** The pack's proxy sends a `warning` with this code on the bound Pi turn; the Runner keeps the code as the category. */
export const NATIVE_TOOL_CALL_LIMIT_NOTICE = {
  eventType: "provider.notice.recorded", field: "category", value: NATIVE_TOOL_CALL_LIMIT_CODE,
} as const;
export const CAP_START_REFUSED = "pi_tool_call_limit_start_refused";
export const CAP_START_MESSAGE = "The automatic continuation stood down. Retry the task when it is ready.";
export const NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_CODE = "pi_tool_call_limit_continuation_exhausted";
export const NATIVE_TOOL_CALL_LIMIT_MAX_CONTINUATIONS = 3;
export const NATIVE_TOOL_CALL_LIMIT_CONTINUATION_DELAY_MS = 5_000;
export const NATIVE_TOOL_CALL_LIMIT_MESSAGE =
  "The run reached its per-run tool-call limit. Paperclip continues the task in a new run on the same session.";
export const NATIVE_TOOL_CALL_LIMIT_HINT = "The previous run stopped because it reached the per-run tool-call limit. "
  + "Paperclip continued this task in a new run on the same session; nothing is blocked. "
  + "Continue from where the previous run stopped: check the workspace files, this task's documents and its comments before repeating a step, "
  + "and never post a comment or save a document that already exists. Do not re-read data you already have. "
  + "Finish the task when it is actually done; do not report a blocker for the tool-call limit.";
export const NATIVE_TOOL_CALL_LIMIT_EXHAUSTED_ACTION =
  `The task needed more than ${NATIVE_TOOL_CALL_LIMIT_MAX_CONTINUATIONS + 1} runs at the per-run tool-call limit. `
  + "Split it into smaller tasks, or retry it to give the agent more runs.";


/**
 * The issue statuses a run's harness checkout may take over. A workspace reconstruction takes only todo. A tool-call-cap
 * continuation never takes a blocked task: a person who blocked it after the run was scheduled keeps the task and its
 * unblock descriptor (the checkout would set in_progress and clear both). Others: todo, backlog or blocked, as stock.
 */
export function harnessCheckoutStatuses(context: Record<string, unknown>): string[] {
  if (typeof context.workspaceReconstructionActionId === "string") return ["todo"];
  if (context.livenessContinuationReason === NATIVE_TOOL_CALL_LIMIT_CODE || context.livenessContinuationReason === NATIVE_HISTORY_CUT_CODE) return ["todo", "backlog"];
  return ["todo", "backlog", "blocked"];
}

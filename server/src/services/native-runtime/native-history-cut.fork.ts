// Fork: the Pi driver's own history guard. When a part of the conversation could not be saved in time, the driver
// refuses the turn's next step, saves what is there and ends the turn itself: 'cancelled' when that last save worked,
// 'failed' when it did not. Nobody stopped the work, so Paperclip continues it on the same task session, whatever
// else could start the task later (a chat's next message, a timer, a subtask). Bounded within one window; past that a
// person gets a plain reason. Constants only: execution-recovery-attempt.ts imports this module.

export const NATIVE_HISTORY_CUT_CODE = "pi_history_cut";
export const NATIVE_HISTORY_CUT_EXHAUSTED_CODE = "pi_history_cut_continuation_exhausted";
/** The Runner keeps only the text of the driver's warning (its category is a plain "warning"), so the driver's fixed first
 * words name the guard's end: `pi_history_<code>:seal_<step>:<reason>`, or `pi_history_child:<reason>` for a subagent's history. */
export const NATIVE_HISTORY_CUT_NOTICE = {
  eventType: "provider.notice.recorded", field: "summary", pattern: "^pi_history_([a-z_]+:seal_|child:)",
} as const;

const DELAYS_MS = [5_000, 2 * 60_000, 10 * 60_000] as const;
export const NATIVE_HISTORY_CUT_MAX_CONTINUATIONS = DELAYS_MS.length;
export const nativeHistoryCutDelayMs = (attempt: number) => DELAYS_MS[Math.min(attempt, DELAYS_MS.length) - 1]!;
/** Cuts count together only this long after the first: a long task that keeps working in between is never handed over. */
export const NATIVE_HISTORY_CUT_WINDOW_MS = 60 * 60_000;

export const NATIVE_HISTORY_CUT_ACTIVITY = "issue.history_cut_continued";
export const NATIVE_HISTORY_CUT_MESSAGE = "The conversation couldn\u2019t be saved in time. Your agent continues by itself.";
export const NATIVE_HISTORY_CUT_HINT = "Paperclip ended your previous turn because the conversation could not be saved in time. "
  + "Nobody stopped the work and nothing is blocked. Continue from where you stopped. The last step may or may not have run: "
  + "check the workspace files, this task's documents and its comments before you repeat it, and never post the same comment twice.";
/** Where the conversation is held: it decides what goes on in it. In an outside chat a Retry starts a new conversation
 * (retry-keeps-session.ts), a message does not; /new starts a fresh session only in the agent's own chat. */
export type NativeHistoryCutPlace = "task" | "agent_chat" | "outside_chat";

/** The reason once Paperclip stops continuing by itself. The page says the same with the time of the last save (history-cut-copy.fork.ts). */
export const nativeHistoryCutExhaustedAction = (cuts: number, place: NativeHistoryCutPlace) =>
  `This conversation couldn\u2019t be saved in time, ${["zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine"][cuts] ?? cuts} times in the last hour. `
  + "Everything up to the last save is safe. "
  + `${place === "outside_chat" ? "Send a message to continue." : "Press Retry to continue."} `
  + `If it stops again, the conversation has probably grown too long: ${place === "agent_chat"
    ? "type /new to start a fresh session, and say what\u2019s left to do."
    : "create a new task that links to this one and says what\u2019s left to do."}`;

export type NativeHistoryCutStop = { cuts: number; lastSavedAt: string | null; place: NativeHistoryCutPlace };
/** The facts the finalizer left on the run whose cut was no longer continued. */
export function readHistoryCutStop(value: unknown): NativeHistoryCutStop | null {
  const stop = value && typeof value === "object" ? value as Partial<Record<keyof NativeHistoryCutStop, unknown>> : {};
  return typeof stop.cuts !== "number" ? null : { cuts: stop.cuts, lastSavedAt: typeof stop.lastSavedAt === "string" ? stop.lastSavedAt : null,
    place: stop.place === "agent_chat" || stop.place === "outside_chat" ? stop.place : "task" };
}

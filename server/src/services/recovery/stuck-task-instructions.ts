/** Marks a watchdog this module set. A watchdog with other instructions belongs to whoever wrote them. */
export const STUCK_TASK_INSTRUCTIONS = [
  "Paperclip set this watchdog because the task is stuck: nothing is running or booked on it, and it names no one who must act.",
  "Get it moving again. Read its last failed run, its blockers and its newest comments first. Then do the smallest thing that works:",
  "- a finished, cancelled or parked blocker: remove it, replace it or start it;",
  "- a failed run: comment on the task with resume set, choose another model if the model was the cause, or reassign it;",
  "- a check booked on a blocked task never fires: put the task back in progress or in review;",
  "- a task that only Retry can continue: press Retry on it if you hold the Retry permission (POST /api/issues/{id}/retry); if you do not, create a follow-up task under it that carries the remaining work;",
  "- work that is finished or no longer needed: close it.",
  "If only a person can act, block the task and name that person and the exact step. If you cannot move it, finish this review and say why: the next agent up the reporting chain is asked. Do not ask a person to press Retry.",
  "If you cannot move it, end your last comment on this review with one line that starts with \"Needs:\" and says in one plain sentence what a person must do or decide. If no agent can move it, that sentence is what the person reads.",
].join("\n");

/** A watchdog that the stuck-task rule set and nobody changed since. Everyone else's edit makes it theirs, also one that
 * keeps this text: a switch-off, another agent, or the same settings saved again. */
export function isStuckTaskWatchdog(row: { instructions: string | null; updatedByUserId: string | null; updatedByAgentId: string | null }) {
  return row.instructions === STUCK_TASK_INSTRUCTIONS && !row.updatedByUserId && !row.updatedByAgentId;
}

/** The idempotency key prefix of a Send for review ask's wake. */
export const REVIEW_STAGE_RESTORE_KEY_PREFIX = "review-stage-restored:";

/** A stage hand-off's wake reasons: review, approval, or changes requested. */
const EXECUTION_STAGE_WAKE_REASONS = new Set([
  "execution_review_requested",
  "execution_approval_requested",
  "execution_changes_requested",
]);

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

function nonEmpty(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value : null;
}

/** A stage hand-off's wake: it asks its participant to review, approve or address changes for the stage. */
export function isExecutionStageWakeContext(context: unknown): boolean {
  const reason = nonEmpty(record(context).wakeReason);
  return reason !== null && EXECUTION_STAGE_WAKE_REASONS.has(reason);
}

/** A Send for review's ask: the stage wake that answers one recovery action. */
export function isReviewStageRestoreContext(context: unknown): boolean {
  const parsed = record(context);
  return parsed.source === "issue.execution_stage" && nonEmpty(parsed.recoveryActionId) !== null;
}

/**
 * Whether a wake, or the run it became, asks its agent for something of its
 * own: a stage hand-off (review, approval, changes requested) or a Send for
 * review ask, whatever messages joined it. Removing, refusing or returning
 * those messages never ends such a wake or its run: only the messages go.
 * Pass the wake's idempotency key when there is one, and the wake's or run's
 * context (a held wake's `_paperclipWakeContext`, or a run's context snapshot).
 */
export function carriesOwnRequest(input: { idempotencyKey?: string | null; context?: unknown }): boolean {
  if (input.idempotencyKey?.startsWith(REVIEW_STAGE_RESTORE_KEY_PREFIX)) return true;
  return isExecutionStageWakeContext(input.context) || isReviewStageRestoreContext(input.context);
}

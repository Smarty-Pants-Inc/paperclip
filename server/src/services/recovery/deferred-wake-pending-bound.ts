/** A deferred wake, or a claim that never became a run, stops promising dispatch
 * after the assigned-work sweep's pending-wake bound. */
export const DEFERRED_WAKE_PENDING_BOUND_MS = 5 * 60_000;

/**
 * Recovery treats a running run whose `heartbeat_runs.updated_at` is younger
 * than this (plus RUN_ACTIVITY_TOUCH_INTERVAL_MS) as alive, and defers it: the
 * stale-run age guard of recoverActiveExecutions (heartbeat/recovery.ts).
 */
export const ACTIVE_RUN_STALE_THRESHOLD_MS = 5 * 60_000;

/**
 * A running native run's output (event appends, span ranges) moves `updated_at`
 * only once it is this old. Run changes, boundary events (turn ends, response,
 * reassessment, recovery and retention wakes), legacy runs and runs in any
 * other status still move it every time: a board's owner-gone confirmation of
 * a legacy controller lease is bound to the legacy run's `updated_at`
 * (recovery/ownership-registry.ts versionLock), so every legacy write must
 * change it. `updated_at` is a key of two indexes, so moving it on every
 * append made every append a non-HOT update of the wide run row. A reader then
 * sees a streaming run's `updated_at` up to this much older than the time its
 * last output would have written. Recovery's age guard and the preparing-owner
 * claim grace add it back when they read `updated_at`, so a run they deferred
 * before is still deferred. It must stay a small part of the 5-minute guard.
 */
export const RUN_ACTIVITY_TOUCH_INTERVAL_MS = 10_000;

if (RUN_ACTIVITY_TOUCH_INTERVAL_MS * 10 > ACTIVE_RUN_STALE_THRESHOLD_MS) {
  throw new Error("run_activity_touch_interval_exceeds_stale_threshold");
}

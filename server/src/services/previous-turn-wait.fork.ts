/**
 * A start that Paperclip refused because an earlier turn of the task may still be at work in its sandbox: a person's Retry, their message,
 * or the server's own. Nothing is lost and no work started, so the same start goes on by itself, in a task and in a chat. It asks again
 * each time.
 */
/** That turn's files are saved, but its end is not recorded. */
export const PREVIOUS_TURN_PENDING_CODE = "retry_previous_turn_pending";
/** The same, and its sandbox was asked to stop and keeps its disk. The next start need not wait for that turn. */
export const RETRY_SANDBOX_STOP_ORDERED_CODE = "retry_sandbox_stop_ordered";
/** That turn's files are not saved, so it can really be at work. The next start waits until its sandbox is proven stopped. */
export const PREVIOUS_TURN_AT_WORK_CODE = "retry_previous_turn_at_work";
export const PREVIOUS_TURN_WAIT_CODES = [PREVIOUS_TURN_PENDING_CODE, RETRY_SANDBOX_STOP_ORDERED_CODE, PREVIOUS_TURN_AT_WORK_CODE] as const;
export const isPreviousTurnWaitCode = (code: string | null | undefined): boolean =>
  typeof code === "string" && (PREVIOUS_TURN_WAIT_CODES as readonly string[]).includes(code);

/** The same literal as run dispatch's preparation-wait reason (`modules/run-dispatch`). */
export const PREVIOUS_TURN_WAIT_RETRY_REASON = "previous_turn_wait";
/** The first four planned starts come 30 seconds after each refusal, later ones two minutes after it. */
const QUICK_WAITS = 4;
/** How long a start waits for the answer to an order to stop that it gives. The clean-up asks again later. */
export const ORDERED_STOP_MS = 20_000;
/** From the third planned start on, 90 seconds after the first refusal, the old sandbox is asked to stop and keeps its disk. */
export const PREVIOUS_TURN_STOP_AFTER_WAITS = 3;
/** Files saved: two minutes after the first refusal the start goes on, also when that sandbox took no order to stop. */
export const PREVIOUS_TURN_LEFT_AFTER_WAITS = QUICK_WAITS;
/** Files not saved: this long after the first refusal it goes on without the proof. The order to stop stays, and so does the disk. The old
 * turn ends by itself before that: its Runner's connection lasts 60 minutes from the last time its server renewed it
 * (`connectionLeaseTtlMs`), and that was before this start could be refused. The minute on top keeps the two apart. Counted in time, not in
 * tries: a press uses one up at once. */
export const PREVIOUS_TURN_UNPROVEN_AFTER_MS = 61 * 60_000;
/** From this try on, after about 55 minutes, they come closer together: each takes some seconds itself, so the last one would come up to two
 * minutes late. The start goes on within 62 minutes of the first refusal. */
const LAST_WAITS_FROM = 30;
export const previousTurnWaitRetry = (waitsSpent: number) => ({
  retryReason: PREVIOUS_TURN_WAIT_RETRY_REASON, wakeReason: "previous_turn_retry",
  // The time ends this wait. The tries only have an end in case somebody presses again and again.
  maxAttempts: 200, delayMs: waitsSpent < QUICK_WAITS || waitsSpent >= LAST_WAITS_FROM ? 30_000 : 2 * 60_000,
});

/** Thrown before a start takes a folder or a sandbox. */
export class PreviousTurnAtWorkError extends Error {
  constructor(runIds: string[], readonly code: typeof PREVIOUS_TURN_WAIT_CODES[number]) {
    super(code === PREVIOUS_TURN_AT_WORK_CODE ? `${code}: run ${runIds.join(", ")} left unsaved files, and its sandbox is not proven to have stopped`
      : `${code}: the end of run ${runIds.join(", ")} is not recorded, and its sandbox is not proven to have stopped`);
    this.name = "PreviousTurnAtWorkError";
  }
}

/** The time the person waited for this answer, frozen at its own completion. */
export function taskChatAnswerClock(
  sentAtMs: number | null | undefined,
  runStartedAtMs: number | null | undefined,
  completedAtMs?: number | null,
) {
  // Origin policy: this message's send; a self-started run uses its execution start.
  const origin = sentAtMs ?? runStartedAtMs;
  return {
    startedAtMs: origin != null && Number.isFinite(origin) ? origin : null,
    finishedAtMs: completedAtMs != null && Number.isFinite(completedAtMs) ? completedAtMs : null,
  };
}

/** The one duration format of a successful answer: whole seconds, never rounded up. */
export function formatAnswerDuration(ms: number | null): string | null {
  if (ms == null || !Number.isFinite(ms)) return null;
  const totalSeconds = Math.max(0, Math.floor(ms / 1000));
  if (totalSeconds < 60) return `${totalSeconds}s`;
  const minutes = Math.floor(totalSeconds / 60);
  if (minutes >= 60) return `${Math.floor(minutes / 60)}h ${minutes % 60}m`;
  const seconds = totalSeconds % 60;
  return seconds === 0 ? `${minutes}m` : `${minutes}m ${seconds}s`;
}

/**
 * How far a live clock trails the browser's time. The saved "Worked for" ends at the answer's own completion on the
 * server, which the browser sees a moment later (0.35-0.81 s in a scripted hour), so a live clock on the browser's
 * time could show one second more than the saved number that replaces it.
 */
export const TASK_CHAT_LIVE_CLOCK_TRAIL_MS = 1000;

/** A running clock's elapsed time, trailing the browser by TASK_CHAT_LIVE_CLOCK_TRAIL_MS, never below zero. */
export function taskChatLiveElapsed(startedAtMs: number | null | undefined, now = Date.now()): number | null {
  return startedAtMs == null || !Number.isFinite(startedAtMs) ? null
    : Math.max(0, now - startedAtMs - TASK_CHAT_LIVE_CLOCK_TRAIL_MS);
}

export function taskChatAnswerElapsed(clock: ReturnType<typeof taskChatAnswerClock>, now = Date.now()): number | null {
  return clock.startedAtMs == null || !Number.isFinite(clock.startedAtMs) ? null
    : Math.max(0, (clock.finishedAtMs ?? now) - clock.startedAtMs);
}

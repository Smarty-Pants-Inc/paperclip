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

export function taskChatAnswerElapsed(clock: ReturnType<typeof taskChatAnswerClock>, now = Date.now()): number | null {
  return clock.startedAtMs == null || !Number.isFinite(clock.startedAtMs) ? null
    : Math.max(0, (clock.finishedAtMs ?? now) - clock.startedAtMs);
}

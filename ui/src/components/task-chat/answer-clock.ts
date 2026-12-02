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

export function taskChatAnswerElapsed(clock: ReturnType<typeof taskChatAnswerClock>, now = Date.now()): number | null {
  return clock.startedAtMs == null || !Number.isFinite(clock.startedAtMs) ? null
    : Math.max(0, (clock.finishedAtMs ?? now) - clock.startedAtMs);
}

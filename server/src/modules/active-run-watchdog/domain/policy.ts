export type RunSilenceTimestamps = {
  lastOutputAt: Date | null;
  processStartedAt: Date | null;
  startedAt: Date | null;
  createdAt: Date | null;
};

export type SilenceLevel = "not_applicable" | "ok" | "snoozed" | "suspicious" | "critical";

export type ClassifySilenceLevelInput = {
  isRunningRun: boolean;
  silenceAgeMs: number | null;
  dismissedFalsePositive: boolean;
  snoozed: boolean;
  suspicionThresholdMs: number;
  criticalThresholdMs: number;
};

/**
 * Picks the timestamp the silence clock started counting from: the latest one set, since a resumed
 * run carries its predecessor's older runner process start until its own process starts.
 */
export function silenceStartedAt(run: RunSilenceTimestamps): Date | null {
  const times = [run.lastOutputAt, run.processStartedAt, run.startedAt, run.createdAt].filter((at): at is Date => at != null);
  return times.length ? new Date(Math.max(...times.map((at) => at.getTime()))) : null;
}

export function silenceAgeMs(run: RunSilenceTimestamps, now: Date): number | null {
  const startedAt = silenceStartedAt(run);
  return startedAt ? Math.max(0, now.getTime() - startedAt.getTime()) : null;
}

export function classifySilenceLevel(input: ClassifySilenceLevelInput): SilenceLevel {
  if (!input.isRunningRun) return "not_applicable";
  if (input.dismissedFalsePositive) return "not_applicable";
  if (input.snoozed) return "snoozed";
  const age = input.silenceAgeMs ?? 0;
  if (age >= input.criticalThresholdMs) return "critical";
  if (age >= input.suspicionThresholdMs) return "suspicious";
  return "ok";
}

/**
 * Fork: how long a native run's turn may go without progress before the platform stops it. Progress is the provider's
 * own work (an event from the runner), never an outside action such as a steered message's acknowledgement. A tool call
 * that is open may be quiet for longer, as a long build is. 0 minutes turns the stop off: for every turn, or for a turn
 * with an open call. An Agent Chat is stopped only when its own setting says so.
 */
export type StalledTurnLimits = { turnMs: number; toolCallMs: number; agentChat: boolean };
export const STALLED_TURN_LIMITS_OFF: StalledTurnLimits = { turnMs: 0, toolCallMs: 0, agentChat: false };

export function stalledTurnLimits(env: Record<string, string | undefined>): StalledTurnLimits {
  const minutes = (raw: string | undefined, fallback: number) => {
    const value = raw?.trim() ? Number(raw) : Number.NaN;
    return Math.round((Number.isFinite(value) && value >= 0 ? value : fallback) * 60_000);
  };
  return { turnMs: minutes(env.PAPERCLIP_STALLED_RUN_STOP_MINUTES, 30),
    toolCallMs: minutes(env.PAPERCLIP_STALLED_TOOL_CALL_STOP_MINUTES, 120),
    agentChat: env.PAPERCLIP_STALLED_RUN_STOP_AGENT_CHAT === "true" };
}

/** When a turn with this progress counts as stalled; null when the stop is off for it. */
export function stalledTurnDueAt(progress: { lastProgressAt: Date; toolCallOpen: boolean }, limits: StalledTurnLimits): number | null {
  const limitMs = progress.toolCallOpen ? limits.toolCallMs : limits.turnMs;
  return limits.turnMs > 0 && limitMs > 0 ? progress.lastProgressAt.getTime() + limitMs : null;
}

export type SuppressionSignals = {
  snoozedOrContinued?: boolean;
  recoveryOriginSource?: boolean;
  blockedSource?: boolean;
  dismissedFalsePositive?: boolean;
};

export type SuppressionReason =
  | "snoozed"
  | "recovery_origin_source"
  | "blocked_source"
  | "dismissed_false_positive";

export type SuppressionResult =
  | { suppressed: false }
  | { suppressed: true; reason: SuppressionReason };

/**
 * Decides whether a signal on a silent active run suppresses recovery work.
 * The caller passes only the signals it has resolved at its call site; an
 * unresolved signal must be left `undefined`, not `false`, so this function
 * checks each rule in a fixed priority order and returns the first match.
 */
export function evaluateSuppression(signals: SuppressionSignals): SuppressionResult {
  if (signals.snoozedOrContinued) return { suppressed: true, reason: "snoozed" };
  if (signals.recoveryOriginSource) return { suppressed: true, reason: "recovery_origin_source" };
  if (signals.blockedSource) return { suppressed: true, reason: "blocked_source" };
  if (signals.dismissedFalsePositive) return { suppressed: true, reason: "dismissed_false_positive" };
  return { suppressed: false };
}

export function isTerminalIssueStatus(status: string | null | undefined): boolean {
  return status === "done" || status === "cancelled";
}

export type ShouldFoldTerminalSourceInput = {
  sourceIssueStatus: string | null | undefined;
  hasSameRunTerminalEvidence: boolean;
};

/**
 * A terminal source issue folds the watchdog run only when durable,
 * same-run evidence shows the issue already reached that terminal status
 * from an action inside this run. A terminal status alone is not enough
 * evidence; a different run or a different actor could have closed it.
 */
export function shouldFoldTerminalSource(input: ShouldFoldTerminalSourceInput): boolean {
  return isTerminalIssueStatus(input.sourceIssueStatus) && input.hasSameRunTerminalEvidence;
}

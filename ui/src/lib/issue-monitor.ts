import { useEffect, useState } from "react";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME, type Issue, type IssueComment } from "@paperclipai/shared";

const SECOND_MS = 1_000;
const MINUTE_MS = 60 * SECOND_MS;
const HOUR_MS = 60 * MINUTE_MS;
const DAY_MS = 24 * HOUR_MS;
const DUE_NOW_GRACE_MS = MINUTE_MS;

type MonitorDate = Date | string;

type MonitorDetails = {
  nextCheckAt?: MonitorDate | null;
  attemptCount?: number | null;
  serviceName?: string | null;
  notes?: string | null;
  lastTriggeredAt?: MonitorDate | null;
  status?: "scheduled" | "triggered" | "cleared" | null;
};

type MonitorPolicy = {
  nextCheckAt?: MonitorDate | null;
  serviceName?: string | null;
  notes?: string | null;
};

type ScheduledRetry = {
  status?: "scheduled_retry" | "queued" | "running" | "cancelled" | null;
  scheduledRetryAt?: MonitorDate | null;
  scheduledRetryAttempt?: number | null;
};

export interface MonitorIssueLike {
  status?: string;
  executionState?: { monitor?: MonitorDetails | null } | null;
  executionPolicy?: { monitor?: MonitorPolicy | null } | null;
  monitorNextCheckAt?: MonitorDate | null;
  monitorAttemptCount?: number | null;
  scheduledRetry?: ScheduledRetry | null;
}

export type MonitorDisplayState =
  | "scheduled"
  | "retrying"
  | "due-now"
  | "overdue"
  | "cleared"
  | "none";

export interface DerivedMonitorState {
  state: MonitorDisplayState;
  source: "monitor" | "scheduled-retry" | "none";
  nextCheckAt: MonitorDate | null;
  attemptCount: number;
  serviceName: string | null;
  /** The note of the check, as it was written, and when the agent last checked back on this task, whatever for. */
  note?: string;
  lastCheckedAt?: MonitorDate | null;
}

export interface MonitorDateTimeFormatOptions {
  locale?: Intl.LocalesArgument;
  timeZone?: string;
}

export function monitorPauseReason(
  issue: Pick<MonitorIssueLike, "status"> & Pick<Issue, "monitorHold" | "executionBlocker">,
  serviceName?: string | null,
): string | null {
  if (issue.status === "blocked") {
    if (serviceName === PROVIDER_QUOTA_MONITOR_SERVICE_NAME || issue.monitorHold === "quota") {
      return "Resume this task before checking provider usage.";
    }
    switch (issue.monitorHold) {
      case "task": return "This task is paused. The check is saved until work resumes.";
      case "agent": return "The agent is paused. The check is saved until the agent resumes.";
      case "company": return "The company is paused. The check is saved until work resumes.";
      case "project": return "The project is paused. The check is saved until work resumes.";
      case "emergency_stop": return "Emergency stop is active. The check is saved until work resumes.";
      case "stopped": return "The last run was stopped. Resume the task to continue checking.";
    }
    return issue.executionBlocker ? "The previous run needs recovery. The check is saved until recovery finishes." : null;
  }
  return issue.status !== undefined && issue.status !== "in_progress" && issue.status !== "in_review"
    ? "Resume this task to continue checking." : null;
}

function toTimestamp(value: MonitorDate): number {
  const timestamp = new Date(value).getTime();
  if (Number.isNaN(timestamp)) throw new RangeError("Invalid monitor date");
  return timestamp;
}

function formatDuration(durationMs: number): string {
  if (durationMs < MINUTE_MS) {
    return `${Math.max(1, Math.ceil(durationMs / SECOND_MS))}s`;
  }
  if (durationMs < HOUR_MS) {
    return `${Math.floor(durationMs / MINUTE_MS)}m`;
  }
  if (durationMs < DAY_MS) {
    const hours = Math.floor(durationMs / HOUR_MS);
    const minutes = Math.floor((durationMs % HOUR_MS) / MINUTE_MS);
    return minutes > 0 ? `${hours}h ${minutes}m` : `${hours}h`;
  }

  const days = Math.floor(durationMs / DAY_MS);
  const hours = Math.floor((durationMs % DAY_MS) / HOUR_MS);
  return hours > 0 ? `${days}d ${hours}h` : `${days}d`;
}

export function formatMonitorEta(nextCheckAt: MonitorDate, now: MonitorDate = new Date()): string {
  const deltaMs = toTimestamp(nextCheckAt) - toTimestamp(now);
  if (deltaMs > 0) return `in ${formatDuration(deltaMs)}`;
  if (deltaMs > -DUE_NOW_GRACE_MS) return "due now";
  return `overdue by ${formatDuration(Math.abs(deltaMs))}`;
}

export function formatMonitorEtaLabel(nextCheckAt: MonitorDate, now: MonitorDate = new Date()): string {
  const eta = formatMonitorEta(nextCheckAt, now);
  return `${eta.charAt(0).toUpperCase()}${eta.slice(1)}`;
}

function zonedYmd(
  date: Date,
  locale: Intl.LocalesArgument,
  timeZone: string | undefined,
): { year: string; month: string; day: string } {
  const parts = new Intl.DateTimeFormat(locale, {
    year: "numeric",
    month: "numeric",
    day: "numeric",
    timeZone,
  }).formatToParts(date);
  const pick = (type: Intl.DateTimeFormatPartTypes) =>
    parts.find((part) => part.type === type)?.value ?? "";
  return { year: pick("year"), month: pick("month"), day: pick("day") };
}

/**
 * Compact absolute time for the monitor surfaces (wireframe 04). Renders
 * `Today, 8:16 PM` when the check lands on the reference day, otherwise prefixes
 * the weekday (`Mon Jul 20, 9:00 AM`) and only adds the year when it differs from
 * the reference year (`Mon Jul 20, 2027, 9:00 AM`). Day/year comparisons are made
 * in the display time zone so "Today" matches what the user sees.
 */
export function formatMonitorAbsolute(
  nextCheckAt: MonitorDate,
  options: MonitorDateTimeFormatOptions = {},
  now: MonitorDate = new Date(),
): string {
  const target = new Date(toTimestamp(nextCheckAt));
  const reference = new Date(toTimestamp(now));
  const targetYmd = zonedYmd(target, options.locale, options.timeZone);
  const referenceYmd = zonedYmd(reference, options.locale, options.timeZone);

  const time = new Intl.DateTimeFormat(options.locale, {
    hour: "numeric",
    minute: "2-digit",
    timeZone: options.timeZone,
  }).format(target);

  const isToday =
    targetYmd.year === referenceYmd.year &&
    targetYmd.month === referenceYmd.month &&
    targetYmd.day === referenceYmd.day;
  if (isToday) return `Today, ${time}`;

  const weekday = new Intl.DateTimeFormat(options.locale, {
    weekday: "short",
    timeZone: options.timeZone,
  }).format(target);
  const date = new Intl.DateTimeFormat(options.locale, {
    month: "short",
    day: "numeric",
    year: targetYmd.year === referenceYmd.year ? undefined : "numeric",
    timeZone: options.timeZone,
  }).format(target);

  return `${weekday} ${date}, ${time}`;
}

export function formatMonitorAbsoluteFull(
  nextCheckAt: MonitorDate,
  options: MonitorDateTimeFormatOptions = {},
): string {
  const date = new Date(toTimestamp(nextCheckAt));
  const datePart = new Intl.DateTimeFormat(options.locale, {
    weekday: "long",
    year: "numeric",
    month: "long",
    day: "numeric",
    timeZone: options.timeZone,
  }).format(date);
  const timePart = new Intl.DateTimeFormat(options.locale, {
    hour: "numeric",
    minute: "2-digit",
    second: "2-digit",
    timeZoneName: "short",
    timeZone: options.timeZone,
  }).format(date);
  return `${datePart}, ${timePart}`;
}

export function deriveMonitorState(issue: MonitorIssueLike, now: MonitorDate = new Date()): DerivedMonitorState {
  if (issue.status === "done" || issue.status === "cancelled") {
    return { state: "none", source: "none", nextCheckAt: null, attemptCount: 0, serviceName: null };
  }

  const runtimeMonitor = issue.executionState?.monitor ?? null;
  const policyMonitor = issue.executionPolicy?.monitor ?? null;
  const scheduledRetry = issue.scheduledRetry ?? null;
  // Promotion preserves scheduledRetryAt as history. Once queued or running,
  // the retry is no longer waiting for that timestamp and cannot be overdue.
  const retryIsScheduled = scheduledRetry?.status === "scheduled_retry";
  const nextCheckAt =
    runtimeMonitor?.nextCheckAt ??
    issue.monitorNextCheckAt ??
    policyMonitor?.nextCheckAt ??
    (retryIsScheduled ? scheduledRetry?.scheduledRetryAt : null) ??
    null;
  const hasMonitor = runtimeMonitor !== null || policyMonitor !== null || issue.monitorNextCheckAt != null;
  const source = hasMonitor ? "monitor" : retryIsScheduled ? "scheduled-retry" : "none";
  const attemptCount =
    runtimeMonitor?.attemptCount ??
    (hasMonitor ? issue.monitorAttemptCount : null) ??
    (retryIsScheduled ? scheduledRetry?.scheduledRetryAttempt : null) ??
    0;
  const serviceName = runtimeMonitor?.serviceName ?? policyMonitor?.serviceName ?? null;
  // The server writes the note of a provider's quota wait for itself. That isn't a check the agent booked.
  const booked = serviceName !== PROVIDER_QUOTA_MONITOR_SERVICE_NAME;
  const details = {
    source, nextCheckAt, attemptCount, serviceName,
    note: booked ? (policyMonitor?.notes ?? runtimeMonitor?.notes)?.trim() : undefined,
    lastCheckedAt: booked ? runtimeMonitor?.lastTriggeredAt : undefined,
  } as const;

  if (runtimeMonitor?.status === "cleared") return { state: "cleared", ...details };
  if (!hasMonitor && !retryIsScheduled) {
    return { state: "none", source, nextCheckAt: null, attemptCount: 0, serviceName: null };
  }

  const deltaMs = nextCheckAt ? toTimestamp(nextCheckAt) - toTimestamp(now) : null;
  if (deltaMs !== null && deltaMs <= -DUE_NOW_GRACE_MS) return { state: "overdue", ...details };
  if (deltaMs !== null && deltaMs <= 0) return { state: "due-now", ...details };
  return { state: retryIsScheduled || attemptCount > 1 ? "retrying" : "scheduled", ...details };
}

function countdownCadence(nextCheckAt: MonitorDate): number {
  const deltaMs = toTimestamp(nextCheckAt) - Date.now();
  return deltaMs > -DUE_NOW_GRACE_MS && deltaMs < DUE_NOW_GRACE_MS ? SECOND_MS : 30 * SECOND_MS;
}

export function useMonitorCountdown(nextCheckAt: MonitorDate | null | undefined, quietUntil?: number | null): Date {
  const [now, setNow] = useState(() => new Date(Date.now()));
  const nextCheckTimestamp = nextCheckAt == null ? null : toTimestamp(nextCheckAt);

  useEffect(() => {
    setNow(new Date(Date.now()));
    if (nextCheckTimestamp === null) return;

    let timeoutId: ReturnType<typeof setTimeout> | null = null;
    let cancelled = false;
    const scheduleNextTick = () => {
      const cadence = countdownCadence(new Date(nextCheckTimestamp));
      const remaining = quietUntil == null ? 0 : quietUntil - Date.now();
      timeoutId = setTimeout(() => {
        if (cancelled) return;
        setNow(new Date(Date.now()));
        scheduleNextTick();
      }, remaining > 0 ? Math.min(remaining, cadence) : cadence);
    };

    scheduleNextTick();
    return () => {
      cancelled = true;
      if (timeoutId !== null) clearTimeout(timeoutId);
    };
  }, [nextCheckTimestamp, quietUntil]);

  return now;
}

export function formatMonitorOffset(nextCheckAt: MonitorDate): string {
  const now = new Date(Date.now());
  const deltaMs = toTimestamp(nextCheckAt) - now.getTime();
  if (Math.round(Math.abs(deltaMs) / MINUTE_MS) === 0) return "now";
  const eta = formatMonitorEta(nextCheckAt, now);
  if (eta === "due now") return "now";
  if (eta.startsWith("overdue by ")) return `${eta.slice("overdue by ".length)} ago`;
  return eta;
}

const WAITING_MONITOR_STATES: readonly MonitorDisplayState[] = [
  "scheduled",
  "retrying",
  "due-now",
  "overdue",
];

export function isWaitingMonitorState(state: MonitorDisplayState): boolean {
  return WAITING_MONITOR_STATES.includes(state);
}

export function monitorQuietUntil(issue: Issue, comments?: readonly IssueComment[]): number | null {
  if (!comments) return null;
  const scheduledBy = issue.monitorScheduledBy ?? issue.executionPolicy?.monitor?.scheduledBy ?? issue.executionState?.monitor?.scheduledBy;
  if (scheduledBy === "board") return null;

  let latest: number | null = null;
  for (const comment of comments) {
    if (comment.authorType !== "user" || comment.deletedAt || comment.createdByRunId) continue;
    const time = new Date(comment.createdAt).getTime();
    if (Number.isFinite(time) && (latest === null || time > latest)) latest = time;
  }
  return latest === null ? null : latest + HOUR_MS;
}

export function monitorRequestsReview(derived: DerivedMonitorState, pendingPullRequestReviews: number): boolean {
  return derived.source === "monitor" && derived.serviceName?.toLowerCase() === "github" && pendingPullRequestReviews > 0;
}

export function shouldQuietMonitor(
  derived: DerivedMonitorState,
  now: MonitorDate,
  quietUntil: number | null,
  issueStatus: string | undefined,
  pendingPullRequestReviews: number,
): boolean {
  return derived.source === "monitor" && quietUntil !== null && toTimestamp(now) < quietUntil &&
    derived.state !== "overdue" && derived.serviceName !== PROVIDER_QUOTA_MONITOR_SERVICE_NAME &&
    // A blocked task always explains its next check, even during a conversation.
    (issueStatus === undefined || issueStatus === "in_progress" || issueStatus === "in_review") &&
    !monitorRequestsReview(derived, pendingPullRequestReviews);
}

export function hasVisibleMonitorSurface(
  issue: Issue,
  hasActiveRun = false,
  comments?: readonly IssueComment[],
  pendingPullRequestReviews = 0,
): boolean {
  const now = new Date();
  const derived = deriveMonitorState(issue, now);
  return (
    isWaitingMonitorState(derived.state) &&
    derived.nextCheckAt !== null &&
    !(derived.source === "monitor" && hasActiveRun) &&
    !shouldQuietMonitor(derived, now, monitorQuietUntil(issue, comments), issue.status, pendingPullRequestReviews)
  );
}

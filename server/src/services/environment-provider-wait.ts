import {
  ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE,
  ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_TOTAL_MAX_MS,
} from "./environment-provider-unavailable-error.js";

export const ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON = "environment_provider_wait";

export const ENVIRONMENT_PROVIDER_WAIT = {
  delaysMs: [60_000, 2 * 60_000, 5 * 60_000],
  ceilingMs: 30 * 60_000,
  maxAttempts: 12,
  parkedRecheckMs: 30_000,
  probeStartGraceMs: 60_000,
  probeRunningBoundMs: 10 * 60_000,
  wakeReason: "transient_failure_retry",
} as const;

export const ENVIRONMENT_PROVIDER_WAIT_KEY = "environmentProviderWait";

/** Marks the retries of one sandbox 429 provider wait for shared automatic-work accounting. */
export const ENVIRONMENT_PROVIDER_RATE_LIMIT_RETRY_KEY = "environmentProviderRateLimitRetry";

/** Short retry backoff for a sandbox provider's HTTP 429 without a Retry-After time. */
export const ENVIRONMENT_PROVIDER_RATE_LIMIT_BACKOFF = {
  minMs: 30_000,
  maxMs: 120_000,
  jitter: 0.2,
} as const;

/**
 * `unavailableUntil` is the latest time the provider itself named for starting
 * sandboxes again. Time spent waiting for it is the provider's stated window,
 * not an outage, so the ceiling counts from it. It is never later than the
 * total bound after `waitingSince`: see `honouredUntilMs`.
 */
export type EnvironmentProviderWait = { environmentId: string; environmentName: string | null; waitingSince: string;
  unavailableUntil?: string };

type WaitRun = {
  errorCode?: string | null;
  scheduledRetryReason?: string | null;
  scheduledRetryAttempt?: number | null;
  contextSnapshot?: Record<string, unknown> | null;
  resultJson?: Record<string, unknown> | null;
};

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** A sandbox provider 429 recorded as an environment refusal, not an AI-provider refusal. */
export function environmentProviderRateLimitFailure(run: WaitRun): boolean {
  if (run.errorCode !== ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE) return false;
  const failure = record(record(run.resultJson).providerFailure);
  return failure.category === "rate_limit" || failure.httpStatus === 429;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function readEnvironmentProviderWait(contextSnapshot: unknown): EnvironmentProviderWait | null {
  const wait = record(record(contextSnapshot)[ENVIRONMENT_PROVIDER_WAIT_KEY]);
  const { environmentId, environmentName, waitingSince } = wait;
  if (typeof environmentId !== "string" || !UUID.test(environmentId)) return null;
  if (typeof waitingSince !== "string" || !Number.isFinite(Date.parse(waitingSince))) return null;
  const unavailableUntil = time(wait.unavailableUntil);
  return { environmentId, environmentName: typeof environmentName === "string" && environmentName.trim() ? environmentName : null,
    waitingSince, ...(unavailableUntil ? { unavailableUntil } : {}) };
}

function time(value: unknown): string | null {
  return typeof value === "string" && Number.isFinite(Date.parse(value)) ? value : null;
}

function failedEnvironment(run: WaitRun): { environmentId: string; environmentName: string | null; unavailableUntil: string | null } | null {
  const provider = record(record(run.resultJson).environmentProvider);
  if (typeof provider.environmentId !== "string" || !UUID.test(provider.environmentId)) return null;
  return { environmentId: provider.environmentId,
    environmentName: typeof provider.environmentName === "string" && provider.environmentName.trim() ? provider.environmentName : null,
    unavailableUntil: time(provider.unavailableUntil) };
}

/**
 * A provider-named time as this wait honours it: at most the total bound after
 * the wait's first start. A provider that names a new time at every attempt
 * moves `unavailableUntil` forward each time; `waitingSince` does not move, so
 * this is where such a wait ends.
 */
function honouredUntilMs(unavailableUntil: string | null | undefined, waitingSince: string): number | null {
  const until = unavailableUntil ? Date.parse(unavailableUntil) : Number.NaN;
  if (!Number.isFinite(until)) return null;
  return Math.min(until, Date.parse(waitingSince) + ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_TOTAL_MAX_MS);
}

/**
 * Whether a time the provider of `environmentId` named when this run failed
 * still counts. It does until the run's wait for that provider is older than
 * the total bound; from then on the run is recorded and retried as an
 * ordinary temporary refusal.
 */
export function environmentProviderWaitHonoursUnavailableUntil(run: WaitRun, environmentId: string | null, now: Date): boolean {
  const saved = run.scheduledRetryReason === ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON
    ? readEnvironmentProviderWait(run.contextSnapshot) : null;
  if (!saved || saved.environmentId !== environmentId) return true;
  return now.getTime() - Date.parse(saved.waitingSince) < ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_TOTAL_MAX_MS;
}

/**
 * When the wait gives up: the ceiling after the later of its start and the
 * provider's own time, as far as that time is honoured.
 */
export function environmentProviderWaitCeilingMs(wait: Pick<EnvironmentProviderWait, "waitingSince" | "unavailableUntil">): number {
  return Math.max(Date.parse(wait.waitingSince), honouredUntilMs(wait.unavailableUntil, wait.waitingSince) ?? 0)
    + ENVIRONMENT_PROVIDER_WAIT.ceilingMs;
}

/** The provider-named time on this failed run, while it is still ahead. */
export function environmentProviderUnavailableUntil(run: WaitRun, now: Date): string | null {
  const until = failedEnvironment(run)?.unavailableUntil;
  return until && Date.parse(until) > now.getTime() ? until : null;
}

export function environmentProviderWaitFor(run: WaitRun, now: Date): EnvironmentProviderWait | null {
  const environment = failedEnvironment(run);
  if (!environment) return null;
  const saved = run.scheduledRetryReason === ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON
    ? readEnvironmentProviderWait(run.contextSnapshot) : null;
  const same = saved && saved.environmentId === environment.environmentId ? saved : null;
  const waitingSince = same ? same.waitingSince : now.toISOString();
  const latest = [same?.unavailableUntil, environment.unavailableUntil]
    .filter((value): value is string => typeof value === "string")
    .sort((a, b) => Date.parse(b) - Date.parse(a))[0];
  // Recorded as honoured, so every reader of the wait sees the bounded time.
  const honoured = honouredUntilMs(latest, waitingSince);
  const unavailableUntil = latest && honoured !== null && honoured < Date.parse(latest) ? new Date(honoured).toISOString() : latest;
  return { environmentId: environment.environmentId, environmentName: environment.environmentName,
    waitingSince, ...(unavailableUntil ? { unavailableUntil } : {}) };
}

export function environmentProviderWaitRetry(run: WaitRun, now: Date, random: () => number = Math.random) {
  const wait = environmentProviderWaitFor(run, now);
  if (!wait) return null;
  const consumed = run.scheduledRetryReason === ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON ? run.scheduledRetryAttempt ?? 0 : 0;
  const delays = ENVIRONMENT_PROVIDER_WAIT.delaysMs;
  const stepMs = delays[Math.min(consumed, delays.length - 1)]!;
  // The provider named when it starts sandboxes again: wait for the later of
  // that time and the lane's own step. Neither the ceiling nor the attempt
  // limit ends the task while that time is ahead. That holds only up to the
  // total bound after the wait's first start: past it the time is ignored and
  // the ordinary ceiling and attempt limit below decide.
  const until = honouredUntilMs(environmentProviderUnavailableUntil(run, now), wait.waitingSince);
  const untilMs = until === null ? 0 : until - now.getTime();
  if (untilMs > 0) {
    return {
      retryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
      wakeReason: ENVIRONMENT_PROVIDER_WAIT.wakeReason,
      maxAttempts: Math.max(ENVIRONMENT_PROVIDER_WAIT.maxAttempts, consumed + 1),
      delayMs: Math.max(stepMs, untilMs),
    };
  }
  const remainingMs = environmentProviderWaitCeilingMs(wait) - now.getTime();
  let delayMs = Math.min(stepMs, Math.max(0, remainingMs));
  if (environmentProviderRateLimitFailure(run) && remainingMs > 0) {
    // A sandbox 429 with no provider-named time backs off briefly instead of
    // using the outage steps. Keep the jitter inside the lane's bounded
    // window and within what remains of its ceiling.
    const { minMs, maxMs, jitter } = ENVIRONMENT_PROVIDER_RATE_LIMIT_BACKOFF;
    const baseMs = Math.min(maxMs, minMs * 2 ** Math.min(consumed, 2));
    const sample = Math.min(1, Math.max(0, random()));
    const jittered = baseMs * (1 - jitter + 2 * jitter * sample);
    delayMs = Math.min(Math.max(0, remainingMs), Math.max(minMs, Math.min(maxMs, Math.round(jittered))));
  }
  return {
    retryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
    wakeReason: ENVIRONMENT_PROVIDER_WAIT.wakeReason,
    maxAttempts: remainingMs > 0 ? ENVIRONMENT_PROVIDER_WAIT.maxAttempts : consumed,
    delayMs,
  };
}

export function environmentProviderWaitMessage(environmentName: string | null): string {
  const name = environmentName?.trim() ? `"${environmentName.trim()}"` : "the sandbox provider";
  return `Waiting for ${name} to come back. Paperclip continues this task automatically when it does.`;
}

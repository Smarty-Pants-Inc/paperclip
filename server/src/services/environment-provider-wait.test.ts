import { describe, expect, it } from "vitest";
import {
  ENVIRONMENT_PROVIDER_WAIT,
  ENVIRONMENT_PROVIDER_WAIT_KEY,
  ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
  environmentProviderUnavailableUntil,
  environmentProviderWaitCeilingMs,
  environmentProviderWaitFor,
  environmentProviderWaitMessage,
  environmentProviderWaitRetry,
} from "./environment-provider-wait.js";

const environmentId = "6f1c1e8a-3f5b-4b55-9a2e-6f0f6b1b8f11";
const now = new Date("2026-11-17T19:45:00.000Z");
const failed = { errorCode: "environment_provider_unavailable",
  resultJson: { environmentProvider: { environmentId, environmentName: "Daytona" } } };

function waiting(attempt: number, waitedMs: number) {
  return { ...failed, scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON, scheduledRetryAttempt: attempt,
    contextSnapshot: { [ENVIRONMENT_PROVIDER_WAIT_KEY]: { environmentId, environmentName: "Daytona",
      waitingSince: new Date(now.getTime() - waitedMs).toISOString() } } };
}

describe("environment provider outage wait", () => {
  it("starts the wait when the fast retries are spent", () => {
    expect(environmentProviderWaitFor({ ...failed, scheduledRetryReason: "transient_failure", scheduledRetryAttempt: 2 }, now))
      .toEqual({ environmentId, environmentName: "Daytona", waitingSince: now.toISOString() });
    expect(environmentProviderWaitRetry(failed, now)).toEqual({ retryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
      wakeReason: "transient_failure_retry", maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts, delayMs: 60_000 });
  });

  it("backs off from one minute to two and then five, keeping the original start", () => {
    expect(environmentProviderWaitRetry(waiting(1, 60_000), now)?.delayMs).toBe(2 * 60_000);
    expect(environmentProviderWaitRetry(waiting(2, 3 * 60_000), now)?.delayMs).toBe(5 * 60_000);
    expect(environmentProviderWaitRetry(waiting(5, 18 * 60_000), now)?.delayMs).toBe(5 * 60_000);
    expect(environmentProviderWaitFor(waiting(3, 8 * 60_000), now)?.waitingSince)
      .toBe(new Date(now.getTime() - 8 * 60_000).toISOString());
  });

  it("never waits past the ceiling and stops at it", () => {
    expect(environmentProviderWaitRetry(waiting(6, 28 * 60_000), now)).toMatchObject({ delayMs: 2 * 60_000,
      maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts });
    expect(environmentProviderWaitRetry(waiting(7, ENVIRONMENT_PROVIDER_WAIT.ceilingMs), now)).toMatchObject({ maxAttempts: 7 });
  });

  describe("when the provider named the time it starts sandboxes again", () => {
    const minutes = (count: number) => new Date(now.getTime() + count * 60_000).toISOString();
    const until = (run: Record<string, unknown>, unavailableUntil: string) => ({ ...run,
      resultJson: { environmentProvider: { environmentId, environmentName: "Daytona", unavailableUntil } } });

    it("waits until that time, not only its own steps", () => {
      expect(environmentProviderUnavailableUntil(until(failed, minutes(20)), now)).toBe(minutes(20));
      expect(environmentProviderWaitRetry(until(failed, minutes(20)), now)).toEqual({ retryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
        wakeReason: "transient_failure_retry", maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts, delayMs: 20 * 60_000 });
      expect(environmentProviderWaitRetry(until(failed, minutes(6 * 60)), now)?.delayMs).toBe(6 * 60 * 60_000);
    });

    it("keeps its own step when that time is nearer", () => {
      expect(environmentProviderWaitRetry(until(failed, new Date(now.getTime() + 5_000).toISOString()), now)?.delayMs).toBe(60_000);
      expect(environmentProviderWaitRetry(until(waiting(2, 3 * 60_000), minutes(1)), now)?.delayMs).toBe(5 * 60_000);
    });

    it("does not end the task at the 30-minute ceiling or the attempt limit while that time is ahead", () => {
      const pastCeiling = until(waiting(ENVIRONMENT_PROVIDER_WAIT.maxAttempts, 6 * 60 * 60_000), minutes(20));
      // Without the time this run is at its ceiling and out of attempts.
      expect(environmentProviderWaitRetry(waiting(ENVIRONMENT_PROVIDER_WAIT.maxAttempts, 6 * 60 * 60_000), now))
        .toMatchObject({ maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts, delayMs: 0 });
      expect(environmentProviderWaitRetry(pastCeiling, now)).toMatchObject({
        maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts + 1, delayMs: 20 * 60_000 });
    });

    it("records the time on the wait and counts the ceiling from it once it has passed", () => {
      const waitedSixHours = until(waiting(1, 6 * 60 * 60_000), minutes(20));
      const wait = environmentProviderWaitFor(waitedSixHours, now)!;
      expect(wait).toEqual({ environmentId, environmentName: "Daytona",
        waitingSince: new Date(now.getTime() - 6 * 60 * 60_000).toISOString(), unavailableUntil: minutes(20) });
      expect(environmentProviderWaitCeilingMs(wait)).toBe(now.getTime() + 20 * 60_000 + ENVIRONMENT_PROVIDER_WAIT.ceilingMs);

      // The run that resumed at that time fails with an ordinary refusal: the
      // lane has its usual 30 minutes from that time, then stops as before.
      const later = new Date(now.getTime() + 25 * 60_000);
      const resumed = { ...failed, scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON, scheduledRetryAttempt: 2,
        contextSnapshot: { [ENVIRONMENT_PROVIDER_WAIT_KEY]: wait } };
      expect(environmentProviderWaitFor(resumed, later)).toEqual(wait);
      expect(environmentProviderWaitRetry(resumed, later)).toMatchObject({ maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts,
        delayMs: 5 * 60_000 });
      expect(environmentProviderWaitRetry(resumed, new Date(now.getTime() + 50 * 60_000))).toMatchObject({ maxAttempts: 2 });
    });

    it("ignores a time that has passed or is not a time", () => {
      expect(environmentProviderUnavailableUntil(until(failed, minutes(-1)), now)).toBeNull();
      expect(environmentProviderUnavailableUntil(until(failed, "soon"), now)).toBeNull();
      expect(environmentProviderWaitRetry(until(failed, minutes(-1)), now)).toMatchObject({ delayMs: 60_000 });
      expect(environmentProviderWaitRetry(until(waiting(7, ENVIRONMENT_PROVIDER_WAIT.ceilingMs), "soon"), now)).toMatchObject({ maxAttempts: 7 });
    });
  });

  it("needs the failed environment and names it in the wait", () => {
    expect(environmentProviderWaitRetry({ errorCode: "environment_provider_unavailable", resultJson: {} }, now)).toBeNull();
    expect(environmentProviderWaitMessage("Daytona"))
      .toBe("Waiting for \"Daytona\" to come back. Paperclip continues this task automatically when it does.");
    expect(environmentProviderWaitMessage(null)).toContain("the sandbox provider");
  });
});

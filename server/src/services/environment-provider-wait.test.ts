import { describe, expect, it } from "vitest";
import {
  ENVIRONMENT_PROVIDER_WAIT,
  ENVIRONMENT_PROVIDER_WAIT_KEY,
  ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON,
  environmentProviderUnavailableUntil,
  environmentProviderWaitCeilingMs,
  environmentProviderWaitFor,
  environmentProviderWaitHonoursUnavailableUntil,
  environmentProviderWaitMessage,
  environmentProviderWaitRetry,
} from "./environment-provider-wait.js";
import { ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_TOTAL_MAX_MS } from "./environment-provider-unavailable-error.js";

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

  describe("when the provider names a new time at every attempt", () => {
    const totalMs = ENVIRONMENT_PROVIDER_UNAVAILABLE_UNTIL_TOTAL_MAX_MS;
    const hours = (count: number) => count * 60 * 60_000;
    const after = (ms: number) => new Date(now.getTime() + ms).toISOString();

    /**
     * Runs the wait lane as the retry scheduler does: every attempt fails with
     * a time `aheadMs` after it, and a retry is scheduled while the next
     * attempt is within the limit the lane returns.
     */
    function waitUntilItEnds(aheadMs: number) {
      const dueAt: number[] = [];
      let atMs = 0;
      let run: Record<string, unknown> = { ...failed,
        resultJson: { environmentProvider: { environmentId, environmentName: "Daytona", unavailableUntil: after(aheadMs) } } };
      for (let consumed = 0; consumed < 1_000; consumed++) {
        const at = new Date(now.getTime() + atMs);
        const retry = environmentProviderWaitRetry(run, at)!;
        const wait = environmentProviderWaitFor(run, at)!;
        if (consumed + 1 > retry.maxAttempts) return { endedAtMs: atMs, dueAt, wait };
        atMs += retry.delayMs;
        dueAt.push(atMs);
        run = { ...failed, scheduledRetryReason: ENVIRONMENT_PROVIDER_WAIT_RETRY_REASON, scheduledRetryAttempt: consumed + 1,
          contextSnapshot: { [ENVIRONMENT_PROVIDER_WAIT_KEY]: wait },
          resultJson: { environmentProvider: { environmentId, environmentName: "Daytona", unavailableUntil: after(atMs + aheadMs) } } };
      }
      throw new Error("the wait never ended");
    }

    it("is a 48-hour bound, counted from the first wait", () => {
      expect(totalMs).toBe(hours(48));
    });

    it("waits for each time until 48 hours after the first wait, then has only the ordinary 30-minute ceiling", () => {
      const { endedAtMs, dueAt, wait } = waitUntilItEnds(hours(20));
      // 20 h and 40 h are honoured in full; the time named for 60 h is cut to 48 h.
      expect(dueAt.slice(0, 3)).toEqual([hours(20), hours(40), totalMs]);
      // Past 48 h the new times are ignored: the lane's own five-minute steps
      // run for the ceiling and then the task ends.
      expect(dueAt.slice(3)).toEqual([5, 10, 15, 20, 25, 30].map((minutes) => totalMs + minutes * 60_000));
      expect(endedAtMs).toBe(totalMs + ENVIRONMENT_PROVIDER_WAIT.ceilingMs);
      // The wait keeps its first start and records the time as honoured.
      expect(wait).toEqual({ environmentId, environmentName: "Daytona", waitingSince: now.toISOString(), unavailableUntil: after(totalMs) });
      expect(environmentProviderWaitCeilingMs(wait)).toBe(now.getTime() + totalMs + ENVIRONMENT_PROVIDER_WAIT.ceilingMs);
    });

    it("ends at 48 hours by the ordinary attempt limit when the times were near", () => {
      const { endedAtMs, dueAt } = waitUntilItEnds(20 * 60_000);
      expect(dueAt).toHaveLength(hours(48) / (20 * 60_000));
      expect(dueAt.at(-1)).toBe(totalMs);
      expect(endedAtMs).toBe(totalMs);
    });

    it("gives a time past the bound no say over the delay, the attempt limit or the ceiling", () => {
      const since = (waitedMs: number, unavailableUntil: string) => ({ ...waiting(ENVIRONMENT_PROVIDER_WAIT.maxAttempts, waitedMs),
        resultJson: { environmentProvider: { environmentId, environmentName: "Daytona", unavailableUntil } } });
      // One minute before the bound a time 25 h ahead is honoured for that minute only.
      expect(environmentProviderWaitRetry(since(totalMs - 60_000, after(hours(25))), now)).toMatchObject({
        maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts + 1, delayMs: 5 * 60_000 });
      expect(environmentProviderWaitFor(since(totalMs - 60_000, after(hours(25))), now)?.unavailableUntil).toBe(after(60_000));
      // At the bound and after it the same time changes nothing: the run is out of attempts.
      expect(environmentProviderWaitRetry(since(totalMs, after(hours(25))), now)).toMatchObject({
        maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts, delayMs: 5 * 60_000 });
      expect(environmentProviderWaitRetry(since(totalMs + ENVIRONMENT_PROVIDER_WAIT.ceilingMs, after(hours(25))), now)).toMatchObject({
        maxAttempts: ENVIRONMENT_PROVIDER_WAIT.maxAttempts, delayMs: 0 });
      // The failed run is recorded with the time until the bound, and without it from then on.
      expect(environmentProviderWaitHonoursUnavailableUntil(failed, environmentId, now)).toBe(true);
      expect(environmentProviderWaitHonoursUnavailableUntil(waiting(3, totalMs - 1), environmentId, now)).toBe(true);
      expect(environmentProviderWaitHonoursUnavailableUntil(waiting(3, totalMs), environmentId, now)).toBe(false);
      // A wait for another environment's provider does not count against this one.
      expect(environmentProviderWaitHonoursUnavailableUntil(waiting(3, totalMs), "0b0a4f0e-7f43-4f0c-9f43-0d6a1a3c2e55", now)).toBe(true);
      // A wait recorded before the bound existed is read with it.
      expect(environmentProviderWaitCeilingMs({ waitingSince: now.toISOString(), unavailableUntil: after(hours(70)) }))
        .toBe(now.getTime() + totalMs + ENVIRONMENT_PROVIDER_WAIT.ceilingMs);
    });
  });

  it("needs the failed environment and names it in the wait", () => {
    expect(environmentProviderWaitRetry({ errorCode: "environment_provider_unavailable", resultJson: {} }, now)).toBeNull();
    expect(environmentProviderWaitMessage("Daytona"))
      .toBe("Waiting for \"Daytona\" to come back. Paperclip continues this task automatically when it does.");
    expect(environmentProviderWaitMessage(null)).toContain("the sandbox provider");
  });
});

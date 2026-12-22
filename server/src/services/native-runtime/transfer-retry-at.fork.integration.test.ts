// Fork: the wait after a refused file transfer. Pure, so no clock and no database.
import { describe, expect, it } from "vitest";
import { transferRetryAt } from "./transfer-retry-at.fork.js";

const failedAt = new Date("2026-03-01T10:00:00.000Z");
const runs = Array.from({ length: 300 }, (_, n) => `run-${n}`);
const waitMs = (runId: string, attempt: number, retryAfterMs?: number) =>
  transferRetryAt({ failedAt, runId, attempt, retryAfterMs }).getTime() - failedAt.getTime();

describe("the wait after a refused file transfer", () => {
  it.each([[1, 30_000], [2, 60_000], [3, 120_000], [4, 240_000], [5, 240_000], [1_000, 240_000]])(
    "waits at least its step and less than twice that on try %i", (attempt, step) => {
      for (const run of runs) {
        expect(waitMs(run, attempt)).toBeGreaterThanOrEqual(step);
        expect(waitMs(run, attempt)).toBeLessThan(2 * step);
      }
    });

  it("waits longer each time for every run, up to the fourth try", () => {
    for (const run of runs) {
      const waits = [1, 2, 3, 4].map(attempt => waitMs(run, attempt));
      expect(new Set(waits).size, run).toBe(4);
      expect(waits, run).toEqual([...waits].sort((a, b) => a - b));
    }
  });

  it("gives the same answer when it is read again, and leaves the caller's date alone", () => {
    const at = new Date(failedAt);
    const first = transferRetryAt({ failedAt: at, runId: "run-1", attempt: 2 });
    expect(transferRetryAt({ failedAt: at, runId: "run-1", attempt: 2 })).toEqual(first);
    expect(at).toEqual(failedAt);
  });

  it.each([undefined, 90_000])("spreads runs refused in the same instant (provider asked for %s ms)", asked => {
    const perSecond = new Map<number, number>();
    for (const run of runs) {
      const second = Math.floor(waitMs(run, 1, asked) / 1_000);
      perSecond.set(second, (perSecond.get(second) ?? 0) + 1);
    }
    expect(perSecond.size, "every second of the span is used").toBe(30);
    expect(Math.max(...perSecond.values()), "of 300 runs, 10 fall into a second on average").toBeLessThanOrEqual(20);
  });

  it("spreads one run anew on each try", () => {
    const share = (attempt: number, step: number) => waitMs("run-1", attempt) / step;
    expect(share(1, 30_000)).not.toBeCloseTo(share(2, 60_000), 3);
  });

  it("never comes back before the moment the provider named", () => {
    for (const run of runs) {
      expect(waitMs(run, 1, 600_000)).toBeGreaterThanOrEqual(600_000);
      expect(waitMs(run, 4, 300_000)).toBeGreaterThanOrEqual(300_000);
    }
  });

  it("does not let the provider shorten the wait", () => {
    for (const asked of [0, 1, 29_999, 30_000]) expect(waitMs("run-1", 1, asked)).toBe(waitMs("run-1", 1));
  });

  it.each([-1, 0.5, 90_000.5, 600_001, NaN, Infinity])("ignores %s as the provider's wait", asked => {
    expect(waitMs("run-1", 1, asked)).toBe(waitMs("run-1", 1));
  });

  it.each([0, -3, NaN])("takes try number %s as the first", attempt => {
    expect(waitMs("run-1", attempt)).toBe(waitMs("run-1", 1));
  });
});

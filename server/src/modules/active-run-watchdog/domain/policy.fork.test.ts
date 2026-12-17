import { describe, expect, it } from "vitest";
import { silenceAgeMs, silenceStartedAt } from "./policy.js";

// Fork case (caught RED): a running run whose processStartedAt (or lastOutputAt)
// holds a time older than the run's own start read hours of silence, and
// "critical", in its first minutes. Silence never starts before the run's own start.
describe("silenceStartedAt with a timestamp older than the run's own start", () => {
  const run = {
    lastOutputAt: null,
    processStartedAt: new Date("2026-01-01T00:45:00.000Z"),
    startedAt: new Date("2026-01-01T03:38:05.000Z"),
    createdAt: new Date("2026-01-01T03:38:04.000Z"),
  };

  it("counts from the run's own start", () => {
    expect(silenceStartedAt(run)?.toISOString()).toBe("2026-01-01T03:38:05.000Z");
    expect(silenceAgeMs(run, new Date("2026-01-01T03:42:40.000Z"))).toBe(275_000);
  });
});

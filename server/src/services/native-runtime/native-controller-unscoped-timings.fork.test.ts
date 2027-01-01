// The real trace absorbs sink failures itself. Keep the separate guard for
// a rejection from record() at the controller boundary.
import { describe, expect, it, vi } from "vitest";
import { createRunPreparationTiming } from "../execution-preparation-timing.js";
import { recordUnscopedControllerTimings } from "./native-controller-unscoped-timings.js";

describe("recordUnscopedControllerTimings", () => {
  it("never throws when the run log write fails", async () => {
    const runId = `run-${Math.random()}`;
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      await createRunPreparationTiming(runId, "native.controller")("attachment_staging", async () => {
        vi.setSystemTime(Date.now() + 60);
      });
      await Promise.resolve();
    } finally {
      vi.useRealTimers();
    }
    await expect(recordUnscopedControllerTimings({ record: async () => { throw new Error("log down"); } }, runId))
      .resolves.toBeUndefined();
  });
});

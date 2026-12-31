// Fork guard (Smarty-Pants-Inc/paperclip): e6518b5d wrote every slow controller
// step to the run log. Upstream 2e0b47ce moved scoped steps onto the trace; the
// two steps outside that scope (attachment staging, span persistence) must still
// reach the run log when they take 50 ms or more, and scoped steps must not be
// written twice.
import { describe, expect, it, vi } from "vitest";
import { createRunPreparationTiming, drainRunControllerPhases } from "../execution-preparation-timing.js";
import { recordUnscopedControllerTimings } from "./native-controller-unscoped-timings.js";

describe("recordUnscopedControllerTimings", () => {
  it("writes slow attachment staging and span persistence rows only", async () => {
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      const runId = `run-${Math.random()}`;
      const time = createRunPreparationTiming(runId, "native.controller");
      const slow = (ms: number) => async () => { vi.setSystemTime(Date.now() + ms); };
      await time("attachment_staging", slow(120));
      await time("span_persistence", slow(80));
      await time("warm_restore", slow(200));
      await time("state_migration", slow(5));
      await Promise.resolve();
      const record = vi.fn(async (_span: Record<string, unknown>, _options: unknown) => undefined);
      await recordUnscopedControllerTimings({ record }, runId);
      expect(record.mock.calls.map(([span]) => span.name)).toEqual([
        "native.controller.attachment_staging",
        "native.controller.span_persistence",
      ]);
      for (const [span, options] of record.mock.calls) {
        expect(span).toMatchObject({ parentName: "task.prepare" });
        expect(Number(span.endedAtMs) - Number(span.startedAtMs)).toBeGreaterThanOrEqual(50);
        expect(options).toEqual({ deferRunLog: true });
      }
      // The record is drained: a later attempt cannot write these rows again.
      expect(drainRunControllerPhases(runId)).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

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

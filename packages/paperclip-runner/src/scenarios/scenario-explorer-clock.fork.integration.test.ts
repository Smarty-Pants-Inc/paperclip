import { readFile } from "node:fs/promises";
import { describe, expect, it, vi } from "vitest";
import {
  buildCapabilityScenarioIndex,
  capabilityRunScenario,
  capabilityScenarioEntry,
  CAPABILITY_FIXTURE_EPOCH_MS,
} from "./index.js";

describe("capability scenario runs", () => {
  it("uses fixture time only — no wall-clock instant appears in a fake run", async () => {
    const manifest = new URL("../../spec/capability/eval-traceability.yaml", import.meta.url);
    const index = buildCapabilityScenarioIndex(await readFile(manifest, "utf8"));
    const entry = capabilityScenarioEntry(index, "hb-scoped-wake-01");
    if (!entry) throw new Error("Missing scoped wake scenario");

    // Exercise the Explorer's offline run on both sides of a UTC year boundary.
    // Its seed includes events from the hour before the fixture clock starts.
    const runAt = async (instant: string) => {
      vi.setSystemTime(new Date(instant));
      const run = await capabilityRunScenario(entry);
      expect(run.failure).toBeNull();
      return run.timeline.map(item => item.at);
    };

    try {
      const times = await runAt("2026-12-31T23:59:59Z");
      expect(times.length).toBeGreaterThan(0);
      expect(await runAt("2027-01-01T00:00:00Z")).toEqual(times);
      for (const time of times) {
        const offset = Date.parse(time) - CAPABILITY_FIXTURE_EPOCH_MS;
        expect(offset).toBeGreaterThanOrEqual(-3_600_000);
        expect(offset).toBeLessThan(86_400_000);
      }
    } finally {
      vi.useRealTimers();
    }
  });
});

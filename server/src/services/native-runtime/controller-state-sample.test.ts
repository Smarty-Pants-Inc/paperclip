import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { DurablePrpControlPlane } from "@paperclipai/paperclip-runner";
import { afterEach, describe, expect, it, vi } from "vitest";

import { registerRunnerPrpAuthority, runnerPrpWebSocketInternals, setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { readControllerStateSample, startControllerStateSampler } from "./controller-state-sample.js";

const FIELDS = [
  "warmSessions", "warmBusy", "warmStuck", "warmCloseRetriesExhausted", "activeSessions", "sessionToolAuthorities",
  "closingWarmSessions", "warmCheckpointsInFlight", "sessionStartups", "prpRegistrations", "prpCurrentLiveAuthorities",
  "controlPlaneEventsTotal", "controlPlaneEventsMax", "checkpointWriterMaps", "checkpointWriters",
  "heapUsedBytes", "heapTotalBytes", "externalBytes", "arrayBuffersBytes", "rssBytes", "processUptimeSec",
] as const;

describe("controller state sample", () => {
  afterEach(() => {
    vi.useRealTimers();
    runnerPrpWebSocketInternals.resetForTests();
  });

  it("writes one line a minute with every count and the memory split, and stops when asked", () => {
    vi.useFakeTimers();
    const lines: Array<Record<string, unknown>> = [];
    const sampler = startControllerStateSampler({ log: (sample) => lines.push(sample) });
    vi.advanceTimersByTime(59_999);
    expect(lines).toHaveLength(0);
    vi.advanceTimersByTime(1);
    expect(lines).toHaveLength(1);
    expect(Object.keys(lines[0]!).sort()).toEqual([...FIELDS, "intervalMs"].sort());
    for (const field of FIELDS) expect(Number.isInteger(lines[0]![field]) && (lines[0]![field] as number) >= 0, field).toBe(true);
    expect(lines[0]!.intervalMs).toBe(60_000);
    expect(lines[0]!.heapUsedBytes as number).toBeGreaterThan(0);
    vi.advanceTimersByTime(60_000);
    expect(lines).toHaveLength(2);
    sampler.stop();
    vi.advanceTimersByTime(180_000);
    expect(lines).toHaveLength(2);
  });

  it("counts a registered real control plane and its committed events, and forgets it on release", async () => {
    const directory = mkdtempSync(join(tmpdir(), "controller-state-sample-"));
    // The route registry needs the local runtime listener, as in the route's own tests.
    const server = createServer();
    vi.spyOn(server, "listening", "get").mockReturnValue(true);
    vi.spyOn(server, "address").mockReturnValue({ address: "127.0.0.1", family: "IPv4", port: 3219 });
    setupRunnerPrpWebSocketServer(server);
    try {
      const authority = new DurablePrpControlPlane({
        stateDirectory: directory,
        identity: {
          runnerInstanceId: "runner-sample-test", environmentLeaseId: "environment-sample-test",
          normalizedSessionId: "session-sample-test", runId: "00000000-0000-4000-8000-000000000901",
          turnId: "turn-sample", itemId: "item-sample",
        },
        expectedRunnerVersion: "0.3.0",
        expectedRunnerDigest: `sha256:${"a".repeat(64)}`,
      });
      const before = readControllerStateSample();
      const registration = await registerRunnerPrpAuthority({
        companyId: "company-1", runId: "00000000-0000-4000-8000-000000000901", authority,
      });
      expect(readControllerStateSample().prpRegistrations).toBe(before.prpRegistrations + 1);
      await registration.release();
      expect(readControllerStateSample().prpRegistrations).toBe(before.prpRegistrations);
    } finally {
      server.close();
      rmSync(directory, { recursive: true, force: true });
    }
  });
});

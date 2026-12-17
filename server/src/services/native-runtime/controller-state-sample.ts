import { runnerPrpAuthorityCounts } from "../../realtime/runner-prp-ws.js";
import { nativeRunnerCheckpointWriterCounts } from "./native-runner-checkpoint.js";
import { nativeSessionRegistryCounts } from "./native-session-executor.js";

// One local log line a minute: what this controller process keeps for its sessions, beside the heap split. A heap that grows
// can then be told apart between kept warm owners, kept event windows and native buffers. Only in-memory counters are read;
// nothing queries the database or the network, and the timer is unref'd.
export const CONTROLLER_STATE_SAMPLE_INTERVAL_MS = 60_000;

export function readControllerStateSample() {
  const sessions = nativeSessionRegistryCounts();
  const routes = runnerPrpAuthorityCounts();
  const writers = nativeRunnerCheckpointWriterCounts();
  const memory = process.memoryUsage();
  return {
    ...sessions,
    prpRegistrations: routes.registrations,
    prpCurrentLiveAuthorities: routes.currentLiveAuthorities,
    controlPlaneEventsTotal: routes.eventsTotal,
    controlPlaneEventsMax: routes.eventsMax,
    checkpointWriterMaps: writers.maps,
    checkpointWriters: writers.writers,
    heapUsedBytes: memory.heapUsed,
    heapTotalBytes: memory.heapTotal,
    externalBytes: memory.external,
    arrayBuffersBytes: memory.arrayBuffers,
    rssBytes: memory.rss,
    processUptimeSec: Math.round(process.uptime()),
  };
}

export function startControllerStateSampler(options: {
  log: (sample: ReturnType<typeof readControllerStateSample> & { intervalMs: number }) => void;
  intervalMs?: number;
}): { stop: () => void } {
  const intervalMs = options.intervalMs ?? CONTROLLER_STATE_SAMPLE_INTERVAL_MS;
  const timer = setInterval(() => {
    try { options.log({ ...readControllerStateSample(), intervalMs }); } catch { /* A sample never fails the controller. */ }
  }, intervalMs);
  timer.unref();
  return { stop: () => clearInterval(timer) };
}

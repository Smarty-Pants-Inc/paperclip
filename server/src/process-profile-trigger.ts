import { Session } from "node:inspector/promises";
import { link, open, readFile, unlink } from "node:fs/promises";
import { join } from "node:path";
import { PerformanceObserver, constants, performance } from "node:perf_hooks";
import { getHeapSpaceStatistics, getHeapStatistics } from "node:v8";
import { readBuildCommit } from "./build-commit.js";

// A processor profile and heap statistics of this process, taken when the
// operator asks for them, with no signal and no port. The V8 Profiler runs
// through an in-process inspector session, which opens no listener.
//
// It is off unless PAPERCLIP_PROCESS_PROFILE_DIR names a directory. Every ten
// seconds each server process checks for `<dir>/request`, a JSON file such as
// {"id": "busy-hour-1", "seconds": 60}. A process that has not answered that id
// profiles itself for that many seconds and writes, in the same directory:
//   <id>-<pid>.cpuprofile  the profile, which Chrome DevTools and speedscope open;
//   <id>-<pid>.json        heap and heap-space statistics, memory and processor
//                          use, and the garbage collections in the same window;
// Each file is written under a .partial name and then linked to its own name,
// the profile first and the .json last, so a final name only ever holds a
// whole file, and no file is ever replaced. An interrupted capture can leave
// only a .partial file. Each process
// answers each id at most once, whether the capture worked or failed: it keeps
// the ids it answered in memory, not in the output files. A process that
// starts again has a new pid and may answer an id again. A profile holds
// function names and source positions, not data. No heap snapshot is taken: it
// pauses the process and holds data.
export const PROCESS_PROFILE_DIR_ENV = "PAPERCLIP_PROCESS_PROFILE_DIR";
export const PROCESS_PROFILE_POLL_MS = 10_000;
export const PROCESS_PROFILE_MAX_SECONDS = 300;
const DEFAULT_SECONDS = 60;
const SAMPLING_INTERVAL_US = 1_000;
const ID_RE = /^[a-z0-9][a-z0-9-]{0,47}$/;

type ProfileRequest = { id: string; seconds: number };

export function parseProfileRequest(text: string): ProfileRequest | null {
  let value: unknown;
  try { value = JSON.parse(text); } catch { return null; }
  if (!value || typeof value !== "object") return null;
  const { id, seconds } = value as { id?: unknown; seconds?: unknown };
  if (typeof id !== "string" || !ID_RE.test(id)) return null;
  if (seconds === undefined) return { id, seconds: DEFAULT_SECONDS };
  if (typeof seconds !== "number" || !Number.isInteger(seconds) || seconds < 1 || seconds > PROCESS_PROFILE_MAX_SECONDS) return null;
  return { id, seconds };
}

/** Gives `<path>.partial` its final name. link, not rename: it refuses to
 * replace a file that is already there. The .partial name goes either way. */
async function publish(path: string) {
  try { await link(`${path}.partial`, path); } finally { await unlink(`${path}.partial`).catch(() => undefined); }
}

type GcTotals = Record<"major" | "minor" | "incremental" | "weakcb" | "other", { count: number; ms: number }>;

function gcKind(kind: number | undefined): keyof GcTotals {
  if (kind === constants.NODE_PERFORMANCE_GC_MAJOR) return "major";
  if (kind === constants.NODE_PERFORMANCE_GC_MINOR) return "minor";
  if (kind === constants.NODE_PERFORMANCE_GC_INCREMENTAL) return "incremental";
  if (kind === constants.NODE_PERFORMANCE_GC_WEAKCB) return "weakcb";
  return "other";
}

async function profileOnce(dir: string, request: ProfileRequest, log: (message: string, fields: Record<string, unknown>) => void) {
  const base = join(dir, `${request.id}-${process.pid}`);
  const gc: GcTotals = { major: { count: 0, ms: 0 }, minor: { count: 0, ms: 0 }, incremental: { count: 0, ms: 0 },
    weakcb: { count: 0, ms: 0 }, other: { count: 0, ms: 0 } };
  const observer = new PerformanceObserver(list => {
    for (const entry of list.getEntries()) {
      const totals = gc[gcKind((entry as { detail?: { kind?: number } }).detail?.kind)];
      totals.count++; totals.ms += entry.duration;
    }
  });
  // Claim the profile's .partial name first: an unwritable directory or a name
  // already taken fails here, before any sampling.
  const profileFile = await open(`${base}.cpuprofile.partial`, "wx", 0o600);
  // Only the .partial files this capture made are removed if it stops early.
  let profilePartial = true, jsonPartial = false;
  const session = new Session();
  session.connect();
  const startedAt = new Date().toISOString();
  const cpu = process.cpuUsage();
  const elu = performance.eventLoopUtilization();
  const t0 = performance.now();
  try {
    observer.observe({ entryTypes: ["gc"] });
    await session.post("Profiler.enable");
    await session.post("Profiler.setSamplingInterval", { interval: SAMPLING_INTERVAL_US });
    await session.post("Profiler.start");
    await new Promise<void>(resolve => { const timer = setTimeout(resolve, request.seconds * 1000); timer.unref(); });
    const { profile } = await session.post("Profiler.stop");
    observer.disconnect();
    const windowMs = performance.now() - t0;
    const used = process.cpuUsage(cpu);
    await profileFile.writeFile(JSON.stringify(profile));
    await profileFile.close();
    profilePartial = false;
    await publish(`${base}.cpuprofile`);
    const summary = {
      schema: "paperclip.process-profile.v1",
      id: request.id, pid: process.pid, title: process.title, buildRevision: readBuildCommit(),
      startedAt, windowMs: Math.round(windowMs), samplingIntervalUs: SAMPLING_INTERVAL_US,
      processCpuSeconds: (used.user + used.system) / 1e6, processCpuUserSeconds: used.user / 1e6, processCpuSystemSeconds: used.system / 1e6,
      eventLoopUtilization: performance.eventLoopUtilization(elu).utilization,
      gc: Object.fromEntries(Object.entries(gc).map(([kind, totals]) => [kind, { count: totals.count, ms: Math.round(totals.ms) }])),
      memoryUsage: process.memoryUsage(),
      heapStatistics: getHeapStatistics(),
      heapSpaceStatistics: getHeapSpaceStatistics(),
      resourceUsage: process.resourceUsage(),
      uptimeSeconds: Math.round(process.uptime()),
    };
    const jsonFile = await open(`${base}.json.partial`, "wx", 0o600);
    jsonPartial = true;
    try { await jsonFile.writeFile(JSON.stringify(summary, null, 2)); } finally { await jsonFile.close(); }
    jsonPartial = false;
    await publish(`${base}.json`);
    log("process profile written", { id: request.id, seconds: request.seconds, file: `${base}.cpuprofile` });
  } finally {
    observer.disconnect();
    await session.post("Profiler.disable").catch(() => undefined);
    session.disconnect();
    await profileFile.close().catch(() => undefined);
    if (profilePartial) await unlink(`${base}.cpuprofile.partial`).catch(() => undefined);
    if (jsonPartial) await unlink(`${base}.json.partial`).catch(() => undefined);
  }
}

export function startProcessProfileTrigger(options: {
  dir?: string | undefined;
  log: (message: string, fields: Record<string, unknown>) => void;
  pollMs?: number;
}): { stop: () => void } {
  const dir = options.dir?.trim();
  if (!dir) return { stop: () => undefined };
  let stopped = false, running = false, refused: string | null = null;
  const answered = new Set<string>();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const tick = async () => {
    if (stopped || running) return;
    running = true;
    try {
      const text = await readFile(join(dir, "request"), "utf8").catch(() => null);
      if (text === null) return;
      const request = parseProfileRequest(text);
      if (!request) {
        // Say it once for each text, not every poll.
        if (refused !== text) options.log("process profile request refused", { reason: "invalid_request" });
        refused = text;
        return;
      }
      // At most one attempt for each id in this process, whether it works or not.
      if (answered.has(request.id)) return;
      answered.add(request.id);
      await profileOnce(dir, request, options.log);
    } catch (error) {
      options.log("process profile failed", { error: error instanceof Error ? error.message : String(error) });
    } finally {
      running = false;
      if (!stopped) { timer = setTimeout(() => void tick(), options.pollMs ?? PROCESS_PROFILE_POLL_MS); timer.unref(); }
    }
  };
  timer = setTimeout(() => void tick(), options.pollMs ?? PROCESS_PROFILE_POLL_MS);
  timer.unref();
  return { stop: () => { stopped = true; if (timer) clearTimeout(timer); } };
}

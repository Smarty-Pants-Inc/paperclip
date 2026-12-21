import { Session } from "node:inspector/promises";
import { link, lstat, open, readdir, readFile, realpath, statfs, unlink } from "node:fs/promises";
import { isAbsolute, join, relative } from "node:path";
import { PerformanceObserver, constants, performance } from "node:perf_hooks";
import { getHeapSpaceStatistics, getHeapStatistics } from "node:v8";
import { readBuildCommit } from "./build-commit.js";
import { resolvePaperclipHomeDir } from "./home-paths.js";

// A processor profile and heap statistics of this process, taken when the
// operator asks for them, with no signal and no port. The V8 Profiler runs
// through an in-process inspector session, which opens no listener.
//
// It is off unless PAPERCLIP_PROCESS_PROFILE_DIR names the operator's own
// private directory: an absolute path, not a link, owned by this process's user,
// with no group or other access, and outside the Paperclip home (which holds
// every instance's data and agent workspaces). Any other directory is refused
// once, in the log, and nothing runs. The request file must be a regular file of
// this user with no group or other write access, at most 1 KiB; the same file is
// read again only after it changes. Before a capture, the directory's files of
// this trigger must hold under PROCESS_PROFILE_DIR_MAX_BYTES and the disk must
// keep PROCESS_PROFILE_MIN_FREE_BYTES free; a profile that would pass the budget
// is not written.
//
// Every ten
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
export const PROCESS_PROFILE_DIR_MAX_BYTES = 512 * 1024 * 1024;
export const PROCESS_PROFILE_MIN_FREE_BYTES = 1024 * 1024 * 1024;
const REQUEST_MAX_BYTES = 1024;
const OUTPUT_RE = /^[a-z0-9][a-z0-9-]{0,47}-\d+\.(?:cpuprofile|json)(?:\.partial)?$/;

/** Why the directory may not be used, or null when it is the operator's own private directory. */
export async function refuseProfileDir(dir: string, home = resolvePaperclipHomeDir()): Promise<string | null> {
  if (!isAbsolute(dir)) return "not_absolute";
  const st = await lstat(dir).catch(() => null);
  if (!st) return "missing";
  if (st.isSymbolicLink() || !st.isDirectory()) return "not_a_directory";
  if (typeof process.getuid === "function" && st.uid !== process.getuid()) return "not_owned";
  if ((st.mode & 0o077) !== 0) return "not_private";
  const real = await realpath(dir).catch(() => null);
  const realHome = await realpath(home).catch(() => home);
  if (!real) return "missing";
  const inside = relative(realHome, real);
  if (inside === "" || (!inside.startsWith("..") && !isAbsolute(inside))) return "inside_paperclip_home";
  return null;
}

/** Bytes left under PROCESS_PROFILE_DIR_MAX_BYTES, counting only this trigger's files in the directory. */
async function remainingBudget(dir: string): Promise<number> {
  let used = 0;
  for (const name of await readdir(dir)) {
    if (!OUTPUT_RE.test(name)) continue;
    const st = await lstat(join(dir, name)).catch(() => null);
    if (st?.isFile()) used += st.size;
  }
  return PROCESS_PROFILE_DIR_MAX_BYTES - used;
}

/** Why a capture may not start for lack of room, or null. */
async function refuseForDisk(dir: string): Promise<string | null> {
  if (await remainingBudget(dir) <= 0) return "directory_budget_full";
  const fsStat = await statfs(dir);
  if (Number(fsStat.bavail) * Number(fsStat.bsize) < PROCESS_PROFILE_MIN_FREE_BYTES) return "disk_nearly_full";
  return null;
}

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
    const profileText = JSON.stringify(profile);
    // The claimed .partial is still empty, so the budget counts only finished files.
    if (Buffer.byteLength(profileText) > await remainingBudget(dir)) throw new Error("process_profile_directory_budget_full");
    await profileFile.writeFile(profileText);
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
  let stopped = false, running = false, said: string | null = null, seen: string | null = null, dirChecked = false;
  const answered = new Set<string>();
  let timer: ReturnType<typeof setTimeout> | undefined;
  // Each refusal is logged once, for the same reason and the same file, not every poll.
  const sayOnce = (message: string, reason: string, key = reason) => {
    if (said === key) return;
    said = key;
    options.log(message, { reason });
  };
  const tick = async () => {
    if (stopped || running) return;
    running = true;
    try {
      const dirRefusal = await refuseProfileDir(dir);
      if (dirRefusal) { sayOnce("process profile directory refused", dirRefusal); return; }
      if (!dirChecked) { dirChecked = true; said = null; }
      const requestPath = join(dir, "request");
      const st = await lstat(requestPath).catch(() => null);
      if (!st) return;
      if (st.isSymbolicLink() || !st.isFile() || st.size > REQUEST_MAX_BYTES || (st.mode & 0o022) !== 0
        || (typeof process.getuid === "function" && st.uid !== process.getuid())) {
        sayOnce("process profile request refused", "request_file_not_trusted", `untrusted:${[st.dev, st.ino, st.mtimeMs, st.ctimeMs].join(":")}`);
        return;
      }
      // The same request file is read once; it is read again only after it changes.
      const identity = [st.dev, st.ino, st.size, st.mtimeMs, st.ctimeMs].join(":");
      if (identity === seen) return;
      seen = identity;
      const request = parseProfileRequest(await readFile(requestPath, "utf8"));
      if (!request) { options.log("process profile request refused", { reason: "invalid_request" }); return; }
      // At most one attempt for each id in this process, whether it works or not.
      if (answered.has(request.id)) return;
      answered.add(request.id);
      const diskRefusal = await refuseForDisk(dir);
      if (diskRefusal) { options.log("process profile request refused", { reason: diskRefusal, id: request.id }); return; }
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

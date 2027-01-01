import { Worker } from "node:worker_threads";

// What the main thread waits for while the event loop stands still.
//
// A blocked main thread cannot look at itself, and afterwards nothing is left
// to see. A second thread of the process can: Linux tells it in which kernel
// function the main thread sleeps (wchan: a journal commit for an fsync, a full
// pipe for a log line, a page read for a cold file) and the first argument of
// its system call, which for a file or a pipe is the open descriptor.
//
// The main thread only adds one to a shared counter each time its own timer
// runs (`beat`). The second thread reads /proc only while that counter stands
// still, and leaves what it saw in shared memory. It reads nothing but the
// process's own entries, and it never queries the database or the network.
export type MainThreadWait = {
  /** The kernel function the main thread slept in, or "running" while it computed. */
  at: string;
  /** The number of its system call (its meaning depends on the processor type). */
  syscall: number | null;
  /** The file, pipe or socket behind the call, when its first argument is an open descriptor. */
  file: string | null;
  /** How many of the looks found this wait. */
  samples: number;
};

export type MainThreadWaitProbe = {
  beat: () => void;
  /** The waits seen since the last beat, the most frequent first. Call it before `beat`. */
  take: () => MainThreadWait[];
  stop: () => void;
};

const SHARED_BYTES = 4_096;
const MAX_WAITS = 3;

// Plain JavaScript on purpose: the worker starts from this text in the built
// server and in a test run alike.
const WORKER_SOURCE = `
const { workerData } = require("node:worker_threads");
const { readFileSync, readlinkSync } = require("node:fs");
const { shared, staleMs, sampleMs, maxWaits } = workerData;
const counters = new Int32Array(shared, 0, 2), text = new Uint8Array(shared, 8);
const task = "/proc/self/task/" + process.pid + "/";
const read = name => { try { return readFileSync(task + name, "utf8").trim(); } catch { return ""; } };
let beat = -1, since = 0, seen = new Map();
const look = () => {
  const [call, first] = read("syscall").split(" ");
  const number = /^\\d+$/.test(call) ? Number(call) : null, descriptor = Number(first);
  let file = null;
  if (number !== null && Number.isInteger(descriptor) && descriptor < 1048576) {
    try { file = readlinkSync("/proc/self/fd/" + descriptor).slice(0, 300); } catch {}
  }
  const at = call === "running" ? "running" : read("wchan") || "unknown";
  const key = at + " " + number + " " + file, known = seen.get(key);
  if (known) known.samples += 1; else seen.set(key, { at, syscall: number, file, samples: 1 });
  const top = [...seen.values()].sort((a, b) => b.samples - a.samples).slice(0, maxWaits);
  const bytes = Buffer.from(JSON.stringify(top));
  if (bytes.length > text.length) return;
  text.set(bytes);
  Atomics.store(counters, 1, bytes.length);
};
setInterval(() => {
  const now = Date.now(), current = Atomics.load(counters, 0);
  if (current !== beat) { beat = current; since = now; seen = new Map(); return; }
  if (now - since >= staleMs) look();
}, sampleMs);
`;

/** Null where the kernel does not offer it, or the thread cannot start: the stall line then goes without it. */
export function startMainThreadWaitProbe(options: { beatIntervalMs: number }): MainThreadWaitProbe | null {
  if (process.platform !== "linux") return null;
  const shared = new SharedArrayBuffer(8 + SHARED_BYTES);
  const counters = new Int32Array(shared, 0, 2), text = new Uint8Array(shared, 8);
  let worker: Worker;
  try {
    worker = new Worker(WORKER_SOURCE, { eval: true, execArgv: [], env: {},
      workerData: { shared, maxWaits: MAX_WAITS,
        // Late by more than a slow timer, and then a few looks before the shortest stall that is reported is over.
        staleMs: options.beatIntervalMs + Math.min(500, options.beatIntervalMs), sampleMs: Math.min(500, options.beatIntervalMs) },
      resourceLimits: { maxOldGenerationSizeMb: 16, maxYoungGenerationSizeMb: 2, stackSizeMb: 1 } });
  } catch { return null; }
  let running = true;
  worker.on("error", () => { running = false; });
  worker.on("exit", () => { running = false; });
  worker.unref();
  return {
    beat: () => {
      Atomics.store(counters, 1, 0);
      Atomics.add(counters, 0, 1);
    },
    take: () => {
      const length = Atomics.load(counters, 1);
      if (length === 0) return [];
      // Copied: a shared buffer cannot be decoded in place. A look that writes at this moment can leave half a text.
      try { return JSON.parse(Buffer.from(text.slice(0, length)).toString("utf8")) as MainThreadWait[]; } catch { return []; }
    },
    stop: () => { if (running) void worker.terminate(); },
  };
}

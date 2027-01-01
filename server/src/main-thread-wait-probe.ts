import { Worker } from "node:worker_threads";

// What the main thread waits for while the event loop stands still.
//
// A blocked main thread cannot look at itself, and afterwards nothing is left
// to see. A second thread of the process can: Linux tells it in which kernel
// function the main thread sleeps (wchan: a journal commit for an fsync, a full
// pipe for a log line, a page read for a cold file) and the first argument of
// its system call, which for a call on a file or a pipe is the open descriptor.
//
// Of the file it says only which kind it is, in one of four fixed words. A name
// can hold a person's words or a key, so nothing of a path leaves the thread.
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
  /** The kind of file behind a call that works on an open one: the server's log output, a run's state file (or the folder
   * it is saved in), any other pipe or file. Null for every other call. Never a name. */
  file: "log output" | "state file" | "pipe" | "other" | null;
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

/** The system calls that can keep a thread waiting and whose first argument is an open file: reading, writing, syncing,
 * sizing, locking, listing and closing one. By processor type, because the numbers depend on it. */
const CALLS_ON_A_FILE: Partial<Record<NodeJS.Architecture, readonly number[]>> = {
  // read write close fstat lseek pread64 pwrite64 readv writev sendfile flock fsync fdatasync ftruncate getdents fchmod
  // fchown getdents64 sync_file_range fallocate preadv pwritev copy_file_range preadv2 pwritev2
  x64: [0, 1, 3, 5, 8, 17, 18, 19, 20, 40, 73, 74, 75, 77, 78, 91, 93, 217, 277, 285, 295, 296, 326, 327, 328],
  // flock ftruncate fallocate fchmod fchown close getdents64 lseek read write readv writev pread64 pwrite64 preadv pwritev
  // sendfile fstat fsync fdatasync sync_file_range copy_file_range preadv2 pwritev2
  arm64: [32, 46, 47, 52, 55, 57, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 80, 82, 83, 84, 285, 286, 287],
};

// Plain JavaScript on purpose: the worker starts from this text in the built
// server and in a test run alike.
const WORKER_SOURCE = `
const { workerData } = require("node:worker_threads");
const { fstatSync, readFileSync, readlinkSync } = require("node:fs");
const { shared, staleMs, sampleMs, maxWaits, callsOnAFile } = workerData;
const counters = new Int32Array(shared, 0, 2), text = new Uint8Array(shared, 8);
const task = "/proc/self/task/" + process.pid + "/";
const read = name => { try { return readFileSync(task + name, "utf8").trim(); } catch { return ""; } };
const state = /\\/(?:control-plane|\\.?(?:control-plane|runner|plugin-runner)-state\\.json(?:\\.[0-9a-f-]+\\.tmp)?)(?: \\(deleted\\))?$/;
// One of the four words, whatever the file is called.
const kindOf = descriptor => {
  if (descriptor === 1 || descriptor === 2) return "log output";
  try { if (state.test(readlinkSync("/proc/self/fd/" + descriptor))) return "state file"; } catch {}
  try { if (fstatSync(descriptor).isFIFO()) return "pipe"; } catch {}
  return "other";
};
let beat = -1, since = 0, seen = new Map();
const look = () => {
  const [call, first] = read("syscall").split(" ");
  const number = /^\\d+$/.test(call) ? Number(call) : null;
  const file = callsOnAFile.includes(number) ? kindOf(Number(first)) : null;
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
      workerData: { shared, maxWaits: MAX_WAITS, callsOnAFile: CALLS_ON_A_FILE[process.arch] ?? [],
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

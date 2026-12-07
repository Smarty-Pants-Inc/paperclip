import { parentPort } from "node:worker_threads";
import { captureDirectorySnapshot, serializeDirectorySnapshot } from "./workspace-restore-merge.js";
import type { SnapshotThreadJob, SnapshotThreadResponse } from "./workspace-snapshot-thread.js";

if (!parentPort) throw new Error("Workspace snapshot worker requires a parent");
const port = parentPort;

// A long-lived worker: the parent posts one job at a time and waits for its response.
async function run(job: SnapshotThreadJob) {
  let response: SnapshotThreadResponse;
  try {
    // The job's own temporary directory, set in this worker's private copy of the environment
    // (the parent's is not touched), so everything the capture writes lands in that directory.
    process.env.TMPDIR = process.env.TMP = process.env.TEMP = job.directory;
    const snapshot = await captureDirectorySnapshot(job.request.rootDir, {
      exclude: job.request.exclude,
      ignoredPaths: job.request.ignoredPaths,
      diskBacked: true,
    });
    response = { snapshot: serializeDirectorySnapshot(snapshot) };
  } catch (value) {
    const error = value as NodeJS.ErrnoException;
    response = { error: {
      name: error.name ?? "Error", message: error.message ?? String(value), stack: error.stack,
      code: error.code, errno: error.errno, syscall: error.syscall, path: error.path,
    } };
  }
  port.postMessage(response);
}

port.on("message", (job: SnapshotThreadJob) => { void run(job); });

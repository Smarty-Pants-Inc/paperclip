import { Worker } from "node:worker_threads";
import { createRequire } from "node:module";
import { pathToFileURL } from "node:url";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import type { SerializedDirectorySnapshot } from "./workspace-restore-merge.js";
import type { WorkspacePaths } from "./workspace-manifest.js";

export interface SnapshotThreadRequest {
  rootDir: string;
  exclude?: string[];
  ignoredPaths?: WorkspacePaths;
}

export type SnapshotThreadResponse =
  | { snapshot: SerializedDirectorySnapshot }
  | { error: { name: string; message: string; stack?: string; code?: string; errno?: number; syscall?: string; path?: string } };

/** One job for a pooled worker: the request and the job's own temporary directory. */
export interface SnapshotThreadJob {
  request: SnapshotThreadRequest;
  directory: string;
}

let active = 0;
const waiting: Array<() => void> = [];

async function acquire() {
  if (active < 2) { active++; return; }
  await new Promise<void>(resolve => waiting.push(resolve));
}

function release() {
  const next = waiting.shift();
  if (next) next();
  else active--;
}

// Workers are reused: a new Worker per snapshot loaded and compiled this code again each time.
// A job takes an idle worker or, when none is idle, starts one; at most two jobs are active, so at
// most two workers exist. Idle workers are unref'd: they never keep the process alive. A worker
// that errors or exits is dropped and the next job starts a new one.
interface PooledWorker {
  worker: Worker;
  dead: boolean;
  job?: { resolve(response: SnapshotThreadResponse): void; reject(error: Error): void };
}

const idle: PooledWorker[] = [];

/** Starts a worker for the job that owns `directory`; as before, its start-up temp files go there. */
function startWorker(directory: string): PooledWorker {
  const source = new URL(import.meta.url).pathname.endsWith(".ts");
  const url = new URL(source ? "./workspace-snapshot-thread-worker.ts" : "./workspace-snapshot-thread-worker.js", import.meta.url);
  const options = { env: { ...process.env, TMPDIR: directory, TMP: directory, TEMP: directory } };
  const worker = source
    ? new Worker(`import(${JSON.stringify(pathToFileURL(createRequire(import.meta.url).resolve("tsx/esm/api")).href)}).then(({tsImport}) => tsImport(${JSON.stringify(url.href)}, ${JSON.stringify(import.meta.url)}));`, { ...options, eval: true })
    : new Worker(url, options);
  const pooled: PooledWorker = { worker, dead: false };
  const fail = (error: Error) => {
    pooled.dead = true;
    const index = idle.indexOf(pooled);
    if (index >= 0) idle.splice(index, 1);
    const job = pooled.job;
    pooled.job = undefined;
    job?.reject(error);
  };
  worker.on("message", (value: SnapshotThreadResponse) => {
    const job = pooled.job;
    pooled.job = undefined;
    job?.resolve(value);
  });
  worker.on("error", fail);
  worker.on("exit", code => fail(new Error(`Workspace snapshot worker exited without a result (${code})`)));
  return pooled;
}

export async function runSnapshotThread(request: SnapshotThreadRequest): Promise<{
  snapshot: Extract<SerializedDirectorySnapshot, { version: 2 }>;
  directory: string;
}> {
  await acquire();
  let directory: string | undefined;
  let pooled: PooledWorker | undefined;
  let published = false;
  try {
    directory = await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-snapshot-thread-"));
    pooled = idle.pop() ?? startWorker(directory);
    const child = pooled;
    const job: SnapshotThreadJob = { request, directory };
    child.worker.ref();
    const response = await new Promise<SnapshotThreadResponse>((resolve, reject) => {
      child.job = { resolve, reject };
      child.worker.postMessage(job);
    });
    if ("error" in response) {
      const error = Object.assign(new Error(response.error.message), response.error);
      throw error;
    }
    const snapshot = response.snapshot;
    if (snapshot.version !== 2) throw new Error("Workspace snapshot worker returned an in-memory snapshot");
    const relative = path.relative(directory, snapshot.entries.filePath);
    if (!relative || path.isAbsolute(relative) || relative === ".." || relative.startsWith(`..${path.sep}`)) {
      throw new Error("Workspace snapshot worker returned an unowned manifest");
    }
    const stat = await fs.lstat(snapshot.entries.filePath);
    if (!stat.isFile() || stat.isSymbolicLink()) throw new Error("Workspace snapshot worker manifest is not a regular file");
    published = true;
    return { snapshot, directory };
  } finally {
    try {
      if (pooled) {
        pooled.job = undefined; // still set only when the post itself threw: nothing was sent
        if (pooled.dead) await pooled.worker.terminate();
        else { pooled.worker.unref(); idle.push(pooled); }
      }
      if (directory && !published) await fs.rm(directory, { recursive: true, force: true });
    } finally { release(); }
  }
}

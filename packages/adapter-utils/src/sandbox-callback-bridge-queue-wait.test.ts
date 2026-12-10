import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";

import {
  sandboxCallbackBridgeDirectories,
  startSandboxCallbackBridgeWorker,
} from "./sandbox-callback-bridge.js";
import type { SandboxCallbackBridgeQueueClient } from "./sandbox-callback-bridge.js";

afterEach(() => { vi.useRealTimers(); });

// The repro: a poll every 1 s that backs off to 5 s when idle. A credential request queued just after an empty
// listing is found by the next one, 4.9 s later. Its caller's 10 s deadline began when it was queued, so the
// handler must learn that time, not the time the request was found.
it("tells the handler when an idle worker last saw the queue without the request", async () => {
  vi.useFakeTimers();
  const files = new Map<string, string>();
  const queueDir = "/virtual-bridge/queue-wait";
  const directories = sandboxCallbackBridgeDirectories(queueDir);
  const client: SandboxCallbackBridgeQueueClient = {
    makeDir: async () => {}, makeDirs: async () => {},
    listJsonFiles: async dir => dir === directories.requestsDir
      ? [...files.keys()].filter(file => file.startsWith(dir + "/")).map(file => path.posix.basename(file)) : [],
    readTextFile: async file => { const value = files.get(file); if (value === undefined) throw new Error("missing"); return value; },
    writeTextFile: async (file, body) => { files.set(file, body); },
    rename: async (from, to) => { files.set(to, files.get(from)!); files.delete(from); },
    remove: async file => { files.delete(file); },
  };
  const handled: { at: number; notQueuedBefore: number | undefined }[] = [];
  const started = Date.now();
  const worker = await startSandboxCallbackBridgeWorker({ client, queueDir, pollIntervalMs: 1000, idleMaxMs: 5000,
    authorizeRequest: async () => null,
    handleRequest: async (_request, options) => {
      handled.push({ at: Date.now(), notQueuedBefore: options?.notQueuedBefore });
      return { status: 200, body: "OK" };
    },
  });
  try {
    // Empty listings at 0, 1, 3, 7 and 12 s: the idle wait is now 5 s.
    await vi.advanceTimersByTimeAsync(12_100);
    const queuedAt = Date.now();
    files.set(path.posix.join(directories.requestsDir, "credential.json"), `${JSON.stringify({
      id: "credential", method: "POST", path: "/runtime-tools/github/credentials", query: "", headers: {}, body: "{}",
      createdAt: new Date().toISOString(),
    })}\n`);
    await vi.advanceTimersByTimeAsync(4_900);
    expect(handled).toHaveLength(1);
    expect(handled[0]!.at - queuedAt).toBe(4_900);
    // The listing at 12 s is the last one without the request: never later than the queueing, and the whole
    // 4.9 s wait counts.
    expect(handled[0]!.notQueuedBefore).toBe(started + 12_000);
  } finally {
    const stopping = worker.stop();
    await vi.advanceTimersByTimeAsync(5000);
    await stopping;
  }
});

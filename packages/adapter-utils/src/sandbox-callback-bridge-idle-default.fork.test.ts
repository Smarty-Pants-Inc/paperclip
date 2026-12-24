// Fork-only guards (Smarty-Pants-Inc/paperclip). Upstream's
// sandbox-callback-bridge.test.ts stays byte for byte; fork guards for the
// sandbox callback bridge live here.
//
// Guard: the idle bridge backs off to a 2000 ms default when no idle maximum is
// configured, while an explicit setting still wins and an expectRequest hold
// keeps the 100 ms short poll.
import path from "node:path";
import { describe, expect, it, vi } from "vitest";

import {
  createCommandManagedSandboxCallbackBridgeQueueClient,
  sandboxCallbackBridgeDirectories,
  startSandboxCallbackBridgeWorker,
  type SandboxCallbackBridgeQueueClient,
} from "./sandbox-callback-bridge.js";
import type { RunProcessResult } from "./server-utils.js";

function bridgeRequestJson(id: string): string {
  return `${JSON.stringify({
    id,
    method: "GET",
    path: "/api/agents/me",
    query: "",
    headers: {},
    body: "",
    createdAt: new Date().toISOString(),
  })}\n`;
}

function createVirtualQueueClient(
  queueDir: string,
  files: Map<string, string>,
  scans?: number[],
): { client: SandboxCallbackBridgeQueueClient; directories: ReturnType<typeof sandboxCallbackBridgeDirectories> } {
  const directories = sandboxCallbackBridgeDirectories(queueDir);
  const client: SandboxCallbackBridgeQueueClient = {
    makeDir: async () => {},
    makeDirs: async () => {},
    listJsonFiles: async (dir) => {
      scans?.push(Date.now());
      return dir === directories.requestsDir
        ? [...files.keys()].filter(file => file.startsWith(dir + "/")).map(file => path.posix.basename(file))
        : [];
    },
    readTextFile: async (file) => {
      const value = files.get(file);
      if (value === undefined) throw new Error("missing");
      return value;
    },
    writeTextFile: async (file, body) => { files.set(file, body); },
    rename: async (from, to) => { files.set(to, files.get(from)!); files.delete(from); },
    remove: async (file) => { files.delete(file); },
  };
  return { client, directories };
}

describe("sandbox callback bridge idle default (fork guards)", () => {
  it("backs off a default idle bridge to 2 s and polls at most 40 times in 60 s", async () => {
    vi.useFakeTimers();
    try {
      const scripts: string[] = [];
      const runner = {
        execute: vi.fn(async (input: { args?: string[] }): Promise<RunProcessResult> => {
          scripts.push(input.args?.[input.args.length - 1] ?? "");
          return {
            exitCode: 0, signal: null, timedOut: false, stdout: "", stderr: "", pid: null,
            startedAt: new Date().toISOString(),
          };
        }),
      };
      const client = createCommandManagedSandboxCallbackBridgeQueueClient({
        runner, remoteCwd: "/workspace", timeoutMs: 30_000,
      });
      // No pollIntervalMs and no idleMaxMs: the production defaults apply.
      const worker = await startSandboxCallbackBridgeWorker({
        client, queueDir: "/workspace/.paperclip-runtime/bridge/queue",
        authorizeRequest: async () => null,
        handleRequest: async () => ({ status: 200, body: "OK" }),
      });
      try {
        await vi.advanceTimersByTimeAsync(60_000);
        const listPolls = scripts.filter((script) => script.includes("basename")).length;
        // Every list poll is one provider exec; the old default polled every 100 ms
        // and made about 600 exec calls in the same 60 s.
        expect(listPolls).toBeGreaterThanOrEqual(10);
        expect(listPolls).toBeLessThanOrEqual(40);
        // One setup exec for makeDirs, then one exec per list poll.
        expect(runner.execute.mock.calls.length).toBe(listPolls + 1);
      } finally {
        const stopping = worker.stop();
        await vi.advanceTimersByTimeAsync(5_000);
        await stopping;
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    [undefined, 2000, [0, 100, 300, 700, 1500]],
    [1000, 1000, [0, 100, 300, 700, 1500, 2500]],
  ] as const)(
    "backs off to the idle maximum (idleMaxMs=%s, %i ms effective), resets on a request, and measures idle pickup latency",
    async (idleMaxMs, expectedIdleMaxMs, scansDuring2500) => {
      vi.useFakeTimers();
      const scans: number[] = [];
      const handled: number[] = [];
      const files = new Map<string, string>();
      const { client, directories } = createVirtualQueueClient(
        `/virtual-bridge/idle-default-${String(idleMaxMs)}`,
        files,
        scans,
      );
      const started = Date.now();
      const worker = await startSandboxCallbackBridgeWorker({
        client, queueDir: `/virtual-bridge/idle-default-${String(idleMaxMs)}`,
        pollIntervalMs: 100, idleMaxMs,
        authorizeRequest: async () => null,
        handleRequest: async () => { handled.push(Date.now()); return { status: 200, body: "OK" }; },
      });
      try {
        await vi.advanceTimersByTimeAsync(2500);
        const relative = scans.map(time => time - started);
        expect(relative).toEqual(scansDuring2500);
        await vi.advanceTimersByTimeAsync(1);
        const queuedAt = Date.now();
        files.set(path.posix.join(directories.requestsDir, "after-idle.json"), bridgeRequestJson("after-idle"));
        await vi.advanceTimersByTimeAsync(expectedIdleMaxMs);
        expect(handled).toHaveLength(1);
        const latency = handled[0]! - queuedAt;
        // A polling-only worker has no wake signal, so an idle request waits for
        // the next poll, whose gap is capped by the idle maximum.
        expect(latency).toBeGreaterThan(101);
        expect(latency).toBeLessThanOrEqual(expectedIdleMaxMs);
        const processedAt = handled[0]!;
        await vi.advanceTimersByTimeAsync(100);
        expect(scans).toContain(processedAt + 100);
        await vi.advanceTimersByTimeAsync(200);
        expect(scans).toContain(processedAt + 300);
      } finally {
        const stopping = worker.stop();
        await vi.advanceTimersByTimeAsync(5_000);
        await stopping;
        vi.useRealTimers();
      }
    },
  );

  it.each([
    { idleMaxMs: 25, pollIntervalMs: 25, advanceMs: 200, expectedScans: [0, 25, 50, 75, 100, 125, 150, 175, 200] },
    { idleMaxMs: 5000, pollIntervalMs: 100, advanceMs: 6000, expectedScans: [0, 100, 300, 700, 1500, 3100] },
  ])("keeps an explicit idle maximum of $idleMaxMs ms over the 2 s default", async ({
    idleMaxMs, pollIntervalMs, advanceMs, expectedScans,
  }) => {
    vi.useFakeTimers();
    const scans: number[] = [];
    const files = new Map<string, string>();
    const queueDir = `/virtual-bridge/explicit-idle-${idleMaxMs}`;
    const { client } = createVirtualQueueClient(queueDir, files, scans);
    const started = Date.now();
    const worker = await startSandboxCallbackBridgeWorker({
      client, queueDir, pollIntervalMs, idleMaxMs,
      authorizeRequest: async () => null,
      handleRequest: async () => ({ status: 200, body: "OK" }),
    });
    try {
      await vi.advanceTimersByTimeAsync(advanceMs);
      expect(scans.map(time => time - started)).toEqual(expectedScans);
    } finally {
      const stopping = worker.stop();
      await vi.advanceTimersByTimeAsync(5_000);
      await stopping;
      vi.useRealTimers();
    }
  });

  it("serves a request queued at a pseudo-random idle time within 2.2 s", async () => {
    vi.useFakeTimers();
    try {
      let seed = 0x12345678;
      const nextRandom = () => {
        seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
        return seed / 2 ** 32;
      };
      for (let trial = 0; trial < 5; trial += 1) {
        const handled: number[] = [];
        const files = new Map<string, string>();
        const queueDir = `/virtual-bridge/default-idle-pickup-${trial}`;
        const { client, directories } = createVirtualQueueClient(queueDir, files);
        const worker = await startSandboxCallbackBridgeWorker({
          client, queueDir,
          authorizeRequest: async () => null,
          handleRequest: async () => { handled.push(Date.now()); return { status: 200, body: "OK" }; },
        });
        try {
          await vi.advanceTimersByTimeAsync(Math.floor(nextRandom() * 55_000) + 1);
          const queuedAt = Date.now();
          const id = `random-${trial}`;
          files.set(path.posix.join(directories.requestsDir, `${id}.json`), bridgeRequestJson(id));
          await vi.advanceTimersByTimeAsync(2_200);
          expect(handled).toHaveLength(1);
          expect(handled[0]! - queuedAt).toBeLessThanOrEqual(2_200);
        } finally {
          const stopping = worker.stop();
          await vi.advanceTimersByTimeAsync(5_000);
          await stopping;
        }
      }
    } finally {
      vi.useRealTimers();
    }
  });

  it("answers an expectRequest hold while the default idle backoff is in force within 100 ms", async () => {
    vi.useFakeTimers();
    try {
      const handled: number[] = [];
      const files = new Map<string, string>();
      const queueDir = "/virtual-bridge/default-idle-expect-request";
      const { client, directories } = createVirtualQueueClient(queueDir, files);
      const worker = await startSandboxCallbackBridgeWorker({
        client, queueDir,
        authorizeRequest: async () => null,
        handleRequest: async () => { handled.push(Date.now()); return { status: 200, body: "OK" }; },
      });
      let answered: (() => void) | undefined;
      try {
        await vi.advanceTimersByTimeAsync(17_345);
        answered = worker.expectRequest!();
        await vi.advanceTimersByTimeAsync(0);
        const queuedAt = Date.now();
        files.set(path.posix.join(directories.requestsDir, "expected.json"), bridgeRequestJson("expected"));
        await vi.advanceTimersByTimeAsync(100);
        expect(handled).toHaveLength(1);
        // The hold keeps the 100 ms short poll even though the idle maximum is 2 s.
        expect(handled[0]! - queuedAt).toBeLessThanOrEqual(100);
      } finally {
        answered?.();
        const stopping = worker.stop();
        await vi.advanceTimersByTimeAsync(5_000);
        await stopping;
      }
    } finally {
      vi.useRealTimers();
    }
  });
});

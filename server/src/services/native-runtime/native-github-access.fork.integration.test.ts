import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { describe, expect, it, vi } from "vitest";
import { createNativeGitHubAccess } from "./native-github-access.js";

// A warm managed-GitHub session keeps its file bridge in the sandbox between runs.
// While no run is active the bridge must not keep polling the sandbox (the fake
// Boat provider below counts every command it receives as a provider call), and
// it must wake again when a later run activates. Real bridge worker, real file
// queue, real execution-target bridge server: only the sandbox command runner is
// a local stand-in that counts calls.
describe("warm managed GitHub file bridge (fork)", () => {
  it("makes no Boat calls for 10 seconds after the last run deactivates", async () => {
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_POLL_INTERVAL_MS", "50");
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", "50");
    const directory = await mkdtemp(join(tmpdir(), "paperclip-fork-github-bridge-"));
    const callTimes: number[] = [];
    const runner = {
      execute: async (command: {
        command: string;
        args?: string[];
        cwd?: string;
        env?: Record<string, string>;
        stdin?: string;
      }) => {
        callTimes.push(Date.now());
        const startedAt = new Date().toISOString();
        const child = promisify(execFile)(command.command, command.args ?? [], {
          cwd: command.cwd ?? directory,
          env: { ...process.env, ...command.env },
          timeout: 15_000,
          maxBuffer: 4 * 1024 * 1024,
        });
        child.child.stdin?.on("error", () => undefined);
        child.child.stdin?.end(command.stdin ?? "");
        const result = await child;
        return { ...result, startedAt, exitCode: 0, signal: null, timedOut: false, pid: null };
      },
    };
    const target = {
      kind: "remote" as const,
      transport: "sandbox" as const,
      providerKey: "fake-boat",
      remoteCwd: directory,
      runner,
      streamRunLogs: false,
    };
    const scope = {
      companyId: randomUUID(),
      agentId: randomUUID(),
      issueId: randomUUID(),
    };
    let broker: Awaited<ReturnType<typeof createNativeGitHubAccess>> | null = null;
    try {
      await promisify(execFile)("/usr/bin/git", ["init", "-q", directory]);
      broker = await createNativeGitHubAccess({
        scope,
        target,
        cwd: directory,
        env: { PATH: process.env.PATH },
        resolveCredentials: async () => ({ status: "available", env: { GH_TOKEN: "fixture-token" } }),
      });
      expect(broker).not.toBeNull();
      const release = broker!.activate({ ...scope, runId: randomUUID() });
      // Let the bridge worker perform at least one active scan through the fake Boat.
      await new Promise((resolve) => setTimeout(resolve, 250));
      expect(callTimes.length).toBeGreaterThan(0);

      // The last run deactivates while the warm session (and its bridge) stays alive.
      release();
      // Give any scan that was already in flight at release a moment to settle.
      await new Promise((resolve) => setTimeout(resolve, 250));
      const deactivatedAt = Date.now();

      await new Promise((resolve) => setTimeout(resolve, 10_000));
      const callsWhileInactive = callTimes.filter((at) => at >= deactivatedAt);
      expect(callsWhileInactive.length, "Boat calls made by the warm file bridge after the last run deactivated").toBe(0);
    } finally {
      await broker?.stop();
      vi.unstubAllEnvs();
      await rm(directory, { recursive: true, force: true }).catch(() => undefined);
    }
  }, 45_000);
});

import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { describe, expect, it, vi } from "vitest";
import { createNativeGitHubAccess } from "./native-github-access.js";

// Control for the warm managed-GitHub file bridge: an active run still polls,
// deactivation stops polling, and activating a later run resumes polling. Real
// bridge worker, real file queue, real execution-target bridge server: only the
// sandbox command runner is a local stand-in that counts calls.
describe("warm managed GitHub file bridge reactivation (fork)", () => {
  it("polls while active and resumes polling when a later run activates", async () => {
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_POLL_INTERVAL_MS", "50");
    vi.stubEnv("PAPERCLIP_SANDBOX_BRIDGE_IDLE_MAX_MS", "50");
    const directory = await mkdtemp(join(tmpdir(), "paperclip-fork-github-bridge-resume-"));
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
      const startupCalls = callTimes.length;

      const releaseA = broker!.activate({ ...scope, runId: randomUUID() });
      await vi.waitFor(() => expect(callTimes.length).toBeGreaterThan(startupCalls), {
        timeout: 5_000,
        interval: 20,
      });
      releaseA();

      // The pause marker write lands and the loop stops; no new command follows.
      await new Promise((resolve) => setTimeout(resolve, 300));
      const pausedAt = callTimes.length;
      await new Promise((resolve) => setTimeout(resolve, 1_000));
      expect(callTimes.length, "sandbox commands while no run is active").toBe(pausedAt);

      const releaseB = broker!.activate({ ...scope, runId: randomUUID() });
      await vi.waitFor(() => expect(callTimes.length).toBeGreaterThan(pausedAt), {
        timeout: 5_000,
        interval: 20,
      });
      releaseB();
    } finally {
      await broker?.stop();
      vi.unstubAllEnvs();
      await rm(directory, { recursive: true, force: true }).catch(() => undefined);
    }
  }, 45_000);
});

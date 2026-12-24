import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { prepareGitHubOperationLaunchers } from "./execution-target.js";

const roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

// A sandbox that was put away answers its first commands late. Its shell is
// real; the runner ends a command at the caller's limit without a real wait.
async function sandboxAnsweringAfter(latencyMs: number) {
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-woken-sandbox-"));
  roots.push(root);
  const execute = vi.fn<CommandManagedRuntimeRunner["execute"]>(async input => {
    const ended = { signal: null, pid: null, startedAt: new Date(0).toISOString() };
    if ((input.timeoutMs ?? 0) < latencyMs) return { ...ended, exitCode: null, timedOut: true, stdout: "", stderr: "" };
    return new Promise(resolve => {
      const child = execFile(input.command, input.args ?? [], { cwd: root, env: { HOME: root, PATH: process.env.PATH, ...input.env } },
        (error, stdout, stderr) => resolve({ ...ended, exitCode: error ? 1 : 0, timedOut: false, stdout, stderr }));
      child.stdin!.end(input.stdin ?? "");
    });
  });
  const target = { kind: "remote" as const, transport: "sandbox" as const, providerKey: "fixture", remoteCwd: root,
    runner: { allowConcurrentSyncOperations: true, execute } };
  return { execute, prepare: () => prepareGitHubOperationLaunchers({ runId: "woken", target, cwd: root,
    env: { PATH: `${process.env.PATH}:/sandbox/bin` }, broker: { url: "http://127.0.0.1:1", token: "fixture" } }) };
}

describe("GitHub launchers in a sandbox that just woke up", () => {
  it("are written when the sandbox answers after 20 seconds", async () => {
    const env = await (await sandboxAnsweringAfter(20_000)).prepare();
    const broker = await readFile(path.join(env.PAPERCLIP_GITHUB_LAUNCHER_DIR!, "broker.json"), "utf8");
    expect(JSON.parse(broker)).toEqual({ url: "http://127.0.0.1:1", token: "fixture" });
  });

  it("still fail once, without a second write, when the sandbox does not answer in time", async () => {
    const sandbox = await sandboxAnsweringAfter(120_000);
    await expect(sandbox.prepare()).rejects.toThrow("stage GitHub operation launchers timed out");
    expect(sandbox.execute).toHaveBeenCalledTimes(1);
  });
});

// Fork: a sandbox under load answers one of the small commands that prepare GitHub access after 20 seconds. The start waits for it.
// Real shells and launchers in a folder; the slow answer is played by the time that the command was given.
import { execFile } from "node:child_process";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { EXECUTION_TARGET_GIT_CONTEXT_UNAVAILABLE_CODE, prepareGitHubExecutionEnvironment, prepareGitHubOperationLaunchers } from "./execution-target.js";

const roots: string[] = [];
afterEach(async () => { for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true }); });

type Command = Parameters<CommandManagedRuntimeRunner["execute"]>[0];
const text = (input: Command) => (input.args ?? []).join(" ");
const COMMANDS: [string, (input: Command) => boolean][] = [
  ["the question for the Git context", input => text(input).includes("paperclip-git-context")],
  ["the question for the sandbox's own PATH", input => text(input).includes('"$PATH"') && !text(input).includes("paperclip-git-context")],
  ["the laying of the launchers", input => `${text(input)}${input.stdin ?? ""}`.includes("GitHub operation launcher")],
];

async function sandbox(answersAfterMs: number, slow: (input: Command) => boolean) {
  const root = await mkdtemp(path.join(os.tmpdir(), "gh-time-")), bin = path.join(root, "bin");
  roots.push(root);
  await mkdir(bin);
  for (const cli of ["git", "gh"]) await writeFile(path.join(bin, cli), "#!/bin/sh\nexit 0\n", { mode: 0o700 });
  const met: number[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async input => {
    const startedAt = new Date().toISOString();
    if (slow(input)) {
      met.push(input.timeoutMs ?? 0);
      if ((input.timeoutMs ?? 0) < answersAfterMs) return { exitCode: null, signal: null, timedOut: true, stdout: "", stderr: "", pid: null, startedAt };
    }
    return await new Promise(resolve => {
      const child = execFile(input.command, input.args ?? [], { cwd: input.cwd ?? root, timeout: 15_000,
        env: { HOME: root, PATH: `${bin}:${path.dirname(process.execPath)}:/usr/bin:/bin`, ...input.env } },
      (error, stdout, stderr) => resolve({ exitCode: error ? (typeof error.code === "number" ? error.code : 1) : 0, signal: null, timedOut: false, stdout, stderr, pid: null, startedAt }));
      child.stdin!.on("error", () => undefined);
      child.stdin!.end(input.stdin ?? "");
    });
  };
  const target = { kind: "remote" as const, transport: "sandbox" as const, providerKey: `slow-${path.basename(root)}`, remoteCwd: root, runner: { execute } };
  const prepare = async () => {
    const env = await prepareGitHubExecutionEnvironment({ target, cwd: root, env: {}, hostCredentials: false, networkAccess: true });
    return prepareGitHubOperationLaunchers({ runId: "slow", target, cwd: root, env });
  };
  return { met, prepare };
}

describe("GitHub preparation in a sandbox that answers late", () => {
  it.each(COMMANDS)("goes on when %s takes 20 seconds", async (_name, slow) => {
    const { met, prepare } = await sandbox(20_000, slow);
    expect((await prepare()).PAPERCLIP_GITHUB_LAUNCHER_DIR).toContain(".paperclip-runtime");
    expect(met.length, "the slow command was sent").toBeGreaterThan(0);
  });

  it("still ends with its own error when no answer comes in 30 seconds", async () => {
    const { prepare } = await sandbox(30_001, COMMANDS[0]![1]);
    await expect(prepare()).rejects.toMatchObject({ code: EXECUTION_TARGET_GIT_CONTEXT_UNAVAILABLE_CODE });
  });
});

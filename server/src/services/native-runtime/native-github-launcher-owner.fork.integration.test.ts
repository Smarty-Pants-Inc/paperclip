// Fork: two servers and one sandbox. The server that lost a run ends it without having noticed the loss, after the next one has laid
// its GitHub launchers. Real broker, bridge, launchers and shell; the sandbox is a folder, and `gh` prints the token it was given.
import { execFile } from "node:child_process";
import { access, mkdir, mkdtemp, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";

const run = promisify(execFile), binding = { companyId: "company", agentId: "agent", issueId: "task", runId: "run" };
const cleanups: (() => Promise<unknown>)[] = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

async function sandbox({ hashes = true } = {}) {
  const root = await mkdtemp(path.join(tmpdir(), "gh-owner-")), bin = path.join(root, "real-bin");
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  await mkdir(bin);
  await writeFile(path.join(bin, "gh"), `#!${process.execPath}\nprocess.stdout.write(process.env.GH_TOKEN || "anonymous");`, { mode: 0o700 });
  // A box without the two tools that hash a file has every other one.
  const tools = path.join(root, "tools");
  if (!hashes) {
    await mkdir(tools);
    for (const name of await readdir("/usr/bin")) if (!["sha256sum", "shasum"].includes(name)) await symlink(path.join("/usr/bin", name), path.join(tools, name));
  }
  const boxPath = hashes ? {} : { PATH: `${tools}:${path.dirname(process.execPath)}` };
  const execute: CommandManagedRuntimeRunner["execute"] = async input => {
    const startedAt = new Date().toISOString();
    const child = run(input.command, input.args ?? [], { cwd: input.cwd ?? root, env: { ...process.env, ...input.env, ...boxPath }, timeout: 15_000, maxBuffer: 4 * 1024 * 1024 });
    child.child.stdin?.on("error", () => undefined);
    child.child.stdin?.end(input.stdin ?? "");
    return { ...await child, exitCode: 0, signal: null, timedOut: false, pid: null, startedAt };
  };
  /** A server of its own: it knows nothing of what another one has laid here. */
  async function server(token: string) {
    vi.resetModules();
    const { createNativeGitHubAccess } = await import("./native-github-access.js");
    const github = await createNativeGitHubAccess({ scope: binding, cwd: root, launcherKey: "conversation",
      target: { kind: "remote", transport: "sandbox", providerKey: "test", remoteCwd: root, runner: { execute }, streamRunLogs: false } as never,
      env: { PATH: `${bin}:${path.dirname(process.execPath)}:/usr/bin:/bin` }, resolveCredentials: async () => ({ status: "available", env: { GH_TOKEN: token } }) });
    cleanups.push(() => github.stop());
    github.activate(binding);
    return github;
  }
  /** What the agent's own shell gets, in the environment its Runner was started with. */
  const gh = async (env: Record<string, string>) => (await run("sh", ["-c", "gh"], { cwd: root, env })).stdout;
  return { server, gh };
}

it("keeps the next server's launchers when the server that lost the run ends it unaware", async () => {
  const box = await sandbox();
  const first = await box.server("first"), agent = first.env;
  expect(await box.gh(agent)).toBe("first");
  const next = await box.server("next");
  expect(await box.gh(agent)).toBe("next");
  await first.stop();
  expect(await box.gh(agent), "the agent goes on with the next server's credential").toBe("next");
  await next.stop();
  await expect(access(next.env.PAPERCLIP_GITHUB_LAUNCHER_DIR!)).rejects.toThrow();
}, 60_000);

it("removes its own launchers when nobody has taken the run", async () => {
  const box = await sandbox(), only = await box.server("only");
  expect(await box.gh(only.env)).toBe("only");
  await only.stop();
  await expect(access(only.env.PAPERCLIP_GITHUB_LAUNCHER_DIR!)).rejects.toThrow();
}, 60_000);

it("removes its own launchers in a box that has no tool to hash a file", async () => {
  const box = await sandbox({ hashes: false }), only = await box.server("only");
  expect(await box.gh(only.env)).toBe("only");
  await only.stop();
  await expect(access(only.env.PAPERCLIP_GITHUB_LAUNCHER_DIR!)).rejects.toThrow();
}, 60_000);

import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { prepareRemoteRepository, type RemoteWorkspaceTarget } from "./remote-workspace-transport.js";

const exec = promisify(execFile);

describe("remote workspace transport refreshes an existing repository checkout", () => {
  let scratch: string;
  let workspace: string;
  beforeEach(async () => {
    scratch = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "remote-workspace-refresh-")));
    workspace = path.join(scratch, "workspace");
    await fs.mkdir(workspace);
  });
  afterEach(async () => { await fs.rm(scratch, { recursive: true, force: true }); });

  async function git(cwd: string, ...args: string[]) {
    return exec("git", ["-C", cwd, "-c", "user.name=Synthetic fixture", "-c", "user.email=fixture@example.invalid",
      "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", ...args], {
      env: { PATH: process.env.PATH, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1", GIT_TERMINAL_PROMPT: "0" },
    });
  }

  function target() {
    const execute: CommandManagedRuntimeRunner["execute"] = async input => {
      try {
        const result = await exec(input.command, input.args ?? [], {
          cwd: input.cwd ?? workspace, timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024,
          env: { PATH: process.env.PATH, ...input.env },
        });
        return { stdout: result.stdout, stderr: result.stderr, exitCode: 0, timedOut: false, signal: null,
          pid: process.pid, startedAt: new Date().toISOString() };
      } catch (error) {
        const failure = error as { code?: number; stdout?: string; stderr?: string; signal?: string };
        return { exitCode: typeof failure.code === "number" ? failure.code : 1,
          stdout: failure.stdout ?? "", stderr: failure.stderr ?? "", timedOut: false,
          signal: failure.signal ?? null, pid: process.pid, startedAt: new Date().toISOString() };
      }
    };
    const runner = { execute } as CommandManagedRuntimeRunner;
    return { kind: "remote", transport: "sandbox", remoteCwd: workspace, runner } as RemoteWorkspaceTarget;
  }

  /** A box checkout at A while its local bare origin's configured branch is at B. */
  async function staleCheckout() {
    const seed = path.join(scratch, "seed"), origin = path.join(scratch, "origin.git");
    const checkout = path.join(workspace, "repository");
    await fs.mkdir(seed);
    await git(seed, "init", "--initial-branch=main");
    await fs.writeFile(path.join(seed, "source.txt"), "commit A\n");
    await git(seed, "add", ".");
    await git(seed, "commit", "-m", "A");
    const a = (await git(seed, "rev-parse", "HEAD")).stdout.trim();
    await git(scratch, "clone", "--bare", "-q", seed, origin);
    await git(scratch, "clone", "-q", origin, checkout);
    await fs.writeFile(path.join(seed, "source.txt"), "commit B\n");
    await git(seed, "commit", "-am", "B");
    const b = (await git(seed, "rev-parse", "HEAD")).stdout.trim();
    await fs.rm(origin, { recursive: true, force: true });
    await git(scratch, "clone", "--bare", "-q", seed, origin);
    expect((await git(checkout, "rev-parse", "HEAD")).stdout.trim()).toBe(a);
    expect((await git(origin, "rev-parse", "main")).stdout.trim()).toBe(b);
    return { origin, checkout, a, b };
  }

  it("refreshes an existing clean checkout to the configured branch tip", async () => {
    const { origin, checkout, a, b } = await staleCheckout();
    const result = await prepareRemoteRepository({ target: target(), remoteCwd: checkout, repoUrl: origin,
      ref: "main", resolveGitAuth: async () => null });
    expect(a).not.toBe(b);
    expect(result).toMatchObject({ cwd: checkout, pinnedCommit: b });
    expect((await git(checkout, "rev-parse", "HEAD")).stdout.trim()).toBe(b);
    expect(await fs.readFile(path.join(checkout, "source.txt"), "utf8")).toBe("commit B\n");
  });

  it("fetches and checks out a pinned commit missing from an existing checkout", async () => {
    const { origin, checkout, a, b } = await staleCheckout();
    const result = await prepareRemoteRepository({ target: target(), remoteCwd: checkout, repoUrl: origin,
      ref: "main", pinnedCommit: b, resolveGitAuth: async () => null });
    expect(a).not.toBe(b);
    expect(result).toMatchObject({ cwd: checkout, pinnedCommit: b });
    expect((await git(checkout, "rev-parse", "HEAD")).stdout.trim()).toBe(b);
    expect(await fs.readFile(path.join(checkout, "source.txt"), "utf8")).toBe("commit B\n");
  });

  it("refuses to refresh a dirty existing checkout and keeps its local edit", async () => {
    const { origin, checkout, a } = await staleCheckout();
    await fs.writeFile(path.join(checkout, "source.txt"), "local edit\n");
    await expect(prepareRemoteRepository({ target: target(), remoteCwd: checkout, repoUrl: origin,
      ref: "main", resolveGitAuth: async () => null })).rejects.toThrow("remote_workspace_operation_failed");
    expect((await git(checkout, "rev-parse", "HEAD")).stdout.trim()).toBe(a);
    expect(await fs.readFile(path.join(checkout, "source.txt"), "utf8")).toBe("local edit\n");
  });

  it("never fetches over a saved-archive checkout", async () => {
    const { origin, checkout, a, b } = await staleCheckout();
    await fs.writeFile(path.join(checkout, "source.txt"), "kept conversation edit\n");
    let authCalls = 0;
    const resolveGitAuth = async () => { authCalls += 1; return null; };
    const input = { target: target(), remoteCwd: checkout, repoUrl: origin, ref: "main",
      pinnedCommit: a, savedArchive: true, resolveGitAuth };
    await expect(prepareRemoteRepository(input)).resolves.toMatchObject({ cwd: checkout, pinnedCommit: a });
    expect(authCalls).toBe(0);
    expect((await git(checkout, "rev-parse", "HEAD")).stdout.trim()).toBe(a);
    expect(await fs.readFile(path.join(checkout, "source.txt"), "utf8")).toBe("kept conversation edit\n");
    await expect(prepareRemoteRepository({ ...input, pinnedCommit: b })).rejects.toThrow("remote_workspace_operation_failed");
    expect(authCalls).toBe(0);
  });
});

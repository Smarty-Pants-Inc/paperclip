// Keep reason: never-OK stale/foreign content, confinement, mode and unsettled-launch guards.
import { createHash } from "node:crypto";
import { spawn, execFile } from "node:child_process";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import { captureDirectorySnapshot, disposeDirectorySnapshot } from "@paperclipai/adapter-utils/workspace-restore-merge";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { nativeWorkspaceTreeDigest, nativeWorkspaceSeedExpectedTree, verifyNativeWorkspaceSeed } from "./native-workspace-seed-verifier.js";
import type { NativeWorkspaceSeedCandidate } from "./native-workspace-seed-candidate.js";

const exec = promisify(execFile);
const run = (command: string, args: string[]) => exec(command, args, { env: { ...process.env, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: "/dev/null", GIT_TERMINAL_PROMPT: "0" }, timeout: 10000 });
const roots: string[] = [];
afterEach(async () => { for (const root of roots.splice(0)) await fs.rm(root, { recursive: true, force: true }); });
const sha = (bytes: Buffer | string) => createHash("sha256").update(bytes).digest("hex");
const runner: CommandManagedRuntimeRunner = { execute: async input => {
  const startedAt = new Date().toISOString();
  return await new Promise((resolve, reject) => {
    const child = spawn(input.command, input.args ?? [], { cwd: input.cwd, env: { ...process.env, ...input.env }, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "", stderr = "", timedOut = false;
    const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, input.timeoutMs ?? 20000);
    child.stdout.on("data", bytes => { stdout += bytes; }); child.stderr.on("data", bytes => { stderr += bytes; });
    child.on("error", error => { clearTimeout(timer); reject(error); });
    child.on("close", (exitCode, signal) => { clearTimeout(timer); resolve({ stdout, stderr, timedOut, exitCode, signal, pid: child.pid ?? null, startedAt, finishedAt: new Date().toISOString(), durationMs: 0 }); });
    child.stdin.end(input.stdin ?? "");
  });
} };
// Independent reference producer: test traverses raw filesystem, not the
// production baseline parser or production digest function.
async function reference(root: string): Promise<string> {
  const rows: string[][] = [];
  async function visit(relative: string) {
    const full = path.join(root, relative); const stat = await fs.lstat(full);
    if (stat.isDirectory()) { rows.push([relative, "dir", String(stat.mode & 0o7777), ""]); for (const name of await fs.readdir(full)) await visit(relative ? `${relative}/${name}` : name); }
    else if (stat.isSymbolicLink()) rows.push([relative, "symlink", "0", await fs.readlink(full)]);
    else rows.push([relative, "file", String(stat.mode & 0o7777), sha(await fs.readFile(full))]);
  }
  await visit(""); rows.sort((a, b) => Buffer.compare(Buffer.from(a[0]), Buffer.from(b[0])));
  const chunks: Buffer[] = [Buffer.from("paperclip.seed-tree/v2")];
  for (const row of rows) for (const value of row) { const bytes = Buffer.from(value); chunks.push(Buffer.from(String(bytes.length) + ":"), bytes); }
  return sha(Buffer.concat(chunks));
}
async function fixture() {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "seed-verifier-")); roots.push(root);
  const local = path.join(root, "local"), remote = path.join(root, "remote");
  await fs.mkdir(local); await fs.mkdir(path.join(local, "dir"));
  await fs.writeFile(path.join(local, "dir", "雪\nfile"), "real bytes\n");
  await fs.writeFile(path.join(local, ".gitignore"), ".ignored/\n");
  await run("git", ["-c", "core.hooksPath=/dev/null", "init", "-b", "task", local]);
  await run("git", ["-C", local, "add", "."]);
  await run("git", ["-C", local, "-c", "core.hooksPath=/dev/null", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "initial"]);
  const head = (await run("git", ["-C", local, "rev-parse", "HEAD"])).stdout.trim();
  await fs.cp(local, remote, { recursive: true });
  const baseline = await captureDirectorySnapshot(local, { exclude: [".git", "node_modules", ".ignored"] });
  const gitSnapshot = { headCommit: head, branchName: "task", originUrl: null, overlayPaths: [], ignoredPaths: [], deletedPaths: [] };
  const candidate: NativeWorkspaceSeedCandidate = { publicationId: "audit", companyId: "company", projectId: "project", environmentId: "environment", provider: "test", accountConfigSha256: "a".repeat(64),
    source: { kind: "oci", id: `image@sha256:${"a".repeat(64)}` }, remoteRoot: remote, cleanContract: "paperclip.project-seed-clean/v2",
    launch: { contract: "paperclip.seed-launch/v1", qualificationId: "audit-launch", executePath: "plugin", normalizationEvidence: "local-normalization-guard", timeoutEvidence: "local-timeout-guard", launcherMs: 20000, commandMs: 20000, stdinMs: 0, rpcMs: 50000, cleanupMs: 0, settlementMs: 0, interpreterAndStdlib: true, shellProfilesAndLoader: true, privateStdinAndCleanup: true, normalReturnMeansExited: true, exclusiveThroughStartup: true, noStartupWriters: true },
    repositories: [{ path: "", headCommit: head, branchName: "task", originUrl: null, gitSha256: await reference(path.join(local, ".git")) }] };
  const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", remoteCwd: remote, runner };
  const input = { target, candidate, localRoot: local, baseline, gitSnapshot };
  return { root, local, remote, input, verify: () => verifyNativeWorkspaceSeed(input) };
}

// This scanner contract and its actual /proc race actuator are Linux-only.
describe.runIf(process.platform === "linux")("bounded real seed scanner", { timeout: 60000 }, () => {
  it("admits the exact actual tree and independently produced metadata reference", async () => {
    const f = await fixture(); expect(await f.verify()).toMatchObject({ verified: true, reason: "exact" });
  });
  it("allows the authorized controller checkout below its own instance home", async () => {
    const f = await fixture();
    const local = path.join(f.root, ".paperclip", "instances", "default", "workspaces", "task");
    await fs.mkdir(path.dirname(local), { recursive: true }); await fs.rename(f.local, local);
    f.input.localRoot = local;
    expect(await f.verify()).toMatchObject({ verified: true, reason: "exact" });
  });
  it.each([
    ["root-plus-managed", "repositories"], ["container-managed", "repositories"],
    ["root-plus-managed", ".paperclip-repositories"], ["container-managed", ".paperclip-repositories"],
  ])("checks the %s repository shape under %s without waiving protected names", async (shape, container) => {
    const f = await fixture(), staging = path.join(f.root, "managed-copy"), repoPath = `${container}/child`;
    await fs.cp(f.local, staging, { recursive: true });
    await fs.mkdir(path.join(f.local, container));
    await fs.cp(staging, path.join(f.local, repoPath), { recursive: true });
    if (shape === "container-managed") await fs.rm(path.join(f.local, ".git"), { recursive: true });
    await fs.rm(f.remote, { recursive: true }); await fs.cp(f.local, f.remote, { recursive: true });
    const baseline = await captureDirectorySnapshot(f.local, { exclude: [".git", `${repoPath}/.git`] });
    const child = { ...f.input.gitSnapshot };
    const repositories = [{ path: repoPath, snapshot: child }];
    f.input.candidate.repositories = [
      ...(shape === "root-plus-managed" ? f.input.candidate.repositories : []),
      { path: repoPath, headCommit: child.headCommit, branchName: child.branchName, originUrl: null, gitSha256: await reference(path.join(f.local, repoPath, ".git")) },
    ];
    const input = { ...f.input, baseline, gitSnapshot: shape === "root-plus-managed" ? { ...f.input.gitSnapshot, repositories } : null, repositories };
    expect(await verifyNativeWorkspaceSeed(input)).toMatchObject({ verified: true });
    await fs.chmod(path.join(f.remote, repoPath, ".git"), 0o700);
    expect(await verifyNativeWorkspaceSeed(input)).toMatchObject({ verified: false, reason: "content" });
  });
  it.each([
    ".paperclip-repositories/../x", ".paperclip-repositories/a.b",
    ".paperclip-repositories/x/y", ".paperclip-repositories/雪",
    ".paperclip-repositories", ".paperclip-repositoriesX/child", ".paperclip-repositories/child\n",
  ])("refuses malformed managed repository declaration %s before workspace access", async relative => {
    const f = await fixture(), tracePath = path.join(f.root, "declaration.strace");
    const held = await fs.open(path.join(f.remote, "dir", "雪\nfile"), "r");
    try {
      const before = await held.stat();
      f.input.candidate.repositories[0].path = relative;
      f.input.target.runner = { execute: input => runner.execute({ ...input, command: "/usr/bin/strace",
        args: ["-f", "-yy", "-s", "256", "-e", "trace=%file,read,getdents64", "-o", tracePath, "--", input.command, ...(input.args ?? [])] }) };
      await expect(f.verify()).rejects.toThrow("native_workspace_seed_verification_unproved");
      const trace = await fs.readFile(tracePath, "utf8");
      // The exec argv contains the root as control data; no filesystem syscall
      // may touch it when the repository declaration itself is invalid.
      const accesses = trace.split("\n").filter(line => !/\bexecve\(/.test(line) && line.includes(f.remote));
      const after = await held.stat();
      const evidence = process.env.PAPERCLIP_SEED_TEST_EVIDENCE_DIR;
      if (evidence) {
        await fs.mkdir(evidence, { recursive: true, mode: 0o700 });
        const prefix = path.join(evidence, `declaration-${relative.replace(/[^a-zA-Z0-9.-]/g, "_")}`);
        await fs.copyFile(tracePath, `${prefix}.strace`);
        await fs.writeFile(`${prefix}.json`, JSON.stringify({ relative, accesses, beforeLinks: before.nlink, afterLinks: after.nlink }, null, 2), { mode: 0o600 });
      }
      expect(accesses).toEqual([]); expect(after.nlink).toBe(before.nlink);
    } finally { await held.close(); }
  });
  it.each(["container-file", "container-link", "child-file", "child-link"])("does not turn a managed directory exception into a %s waiver", async shape => {
    const f = await fixture(), container = path.join(f.remote, ".paperclip-repositories");
    const relative = shape.startsWith("child") ? ".paperclip-repositories/project_Name-123" : ".paperclip-repositories";
    if (shape.startsWith("child")) await fs.mkdir(container);
    if (shape.endsWith("file")) await fs.writeFile(path.join(f.remote, relative), "DUMMY");
    else await fs.symlink("dir", path.join(f.remote, relative));
    await expect(f.verify()).rejects.toThrow("native_workspace_seed_verification_unproved");
    const entries = new Map(f.input.baseline.entries);
    entries.set(relative, { kind: "file", mode: 0o600, hash: sha("DUMMY") });
    f.input.baseline = { ...f.input.baseline, entries };
    await expect(f.verify()).rejects.toThrow("native_workspace_seed_expectation_invalid");
  });
  it("canonical framing includes root, mode, newline and Unicode without locale sorting", () => {
    const rows = [["雪\nx", "file", "420", "abc"], ["", "dir", "493", ""], ["a:1", "symlink", "0", "雪"]] as const;
    const h = createHash("sha256").update("paperclip.seed-tree/v2");
    for (const row of [rows[1], rows[2], rows[0]]) for (const field of row) h.update(`${Buffer.byteLength(field)}:`).update(field);
    expect(nativeWorkspaceTreeDigest(rows.map(row => [...row]))).toBe(h.digest("hex"));
  });
  it("uses identical Map and disk-baseline expectations", async () => {
    const f = await fixture(); const disk = await captureDirectorySnapshot(f.local, { exclude: [".git", "node_modules", ".ignored"], diskBacked: true });
    try { expect(await nativeWorkspaceSeedExpectedTree(f.local, disk)).toBe(await nativeWorkspaceSeedExpectedTree(f.local, f.input.baseline)); }
    finally { await disposeDirectorySnapshot(disk); }
  });
  it.each(["changed", "missing", "extra", "file-mode", "dir-mode", "root-mode", "git-root-mode", "git-dir-mode", "type", "link-target"])("rejects actual %s mutation with a settled safe mismatch", async mutation => {
    const f = await fixture(); const file = path.join(f.remote, "dir", "雪\nfile");
    if (mutation === "changed") await fs.writeFile(file, "changed");
    if (mutation === "missing") await fs.rm(file);
    if (mutation === "extra") await fs.writeFile(path.join(f.remote, "extra"), "extra");
    if (mutation === "file-mode") await fs.chmod(file, 0o755);
    if (mutation === "dir-mode") await fs.chmod(path.join(f.remote, "dir"), 0o700);
    if (mutation === "root-mode") await fs.chmod(f.remote, 0o700);
    if (mutation === "git-root-mode") await fs.chmod(path.join(f.remote, ".git"), 0o700);
    if (mutation === "git-dir-mode") await fs.chmod(path.join(f.remote, ".git", "objects"), 0o700);
    if (mutation === "type") { await fs.rm(file); await fs.mkdir(file); }
    if (mutation === "link-target") { await fs.rm(file); await fs.symlink("other", file); }
    expect(await f.verify()).toMatchObject({ verified: false, reason: "content" });
  });
  const pruned = [".ignored", "node_modules", ".pnpm-store", ".npm", ".yarn", "dist", "build", "coverage", "storybook-static", "target", ".cache", ".next", ".nuxt", ".parcel-cache", ".svelte-kit", ".turbo", ".vite"];
  it.each(pruned)("does not hide extra contents/repositories in pruned %s", async name => {
    const f = await fixture(); await fs.mkdir(path.join(f.remote, name, ".git"), { recursive: true });
    await fs.writeFile(path.join(f.remote, name, "ignored-secret"), "unaccounted");
    expect(await f.verify()).toMatchObject({ verified: false });
    await fs.writeFile(path.join(f.remote, name, "ignored-secret"), "changed ignored bytes");
    expect(await f.verify()).toMatchObject({ verified: false });
  });
  it.each(["HEAD", "config", "refs/heads/private", "objects/corrupt", "objects/info/alternates", "info/exclude", "hooks/pre-commit"])("hashes every actual Git metadata byte including %s without execution", async name => {
    const f = await fixture(); const full = path.join(f.remote, ".git", name); await fs.mkdir(path.dirname(full), { recursive: true });
    await fs.writeFile(full, `#!/bin/sh\ntouch '${path.join(f.root, "hook-executed")}'\n`); await fs.chmod(full, 0o755);
    expect(await f.verify()).toMatchObject({ verified: false });
    await expect(fs.stat(path.join(f.root, "hook-executed"))).rejects.toMatchObject({ code: "ENOENT" });
  });
  it.each([".env", ".codex/sessions/retained.jsonl", ".claude/settings.json", ".pi/agent/auth.json", ".config/gh/hosts.yml", "sessions/retained.jsonl", ".ssh/id_ed25519", ".aws/credentials", ".netrc", ".git-credentials",
    ".paperclip-native-config-before", ".paperclip.json", ".paperclipfoo", "sub/.paperclip-x", ".paperclipXconfig",
  ])("does not authorize protected %s even when selected in the baseline", async relative => {
    const f = await fixture();
    const entries = new Map(f.input.baseline.entries);
    // No source file exists: refusal must be name-based, not a successful
    // read/stat of the sensitive path or a content mismatch allowing upload.
    entries.set(relative, { kind: "file", mode: 0o600, hash: sha("DUMMY") });
    f.input.baseline = { ...f.input.baseline, entries };
    let executions = 0;
    f.input.target.runner = { execute: async input => { executions++; return runner.execute(input); } };
    await expect(f.verify()).rejects.toThrow("native_workspace_seed_expectation_invalid");
    expect(executions).toBe(0);
  });
  it.each(["root-link", "ancestor-link", "runtime-link", "scratch-link", "runtime-dir", "scratch-file", "git-link", "git-pointer", "hardlink", "fifo", "escaping-link"])("fails closed without traversing %s", async mutation => {
    const f = await fixture(); const outside = path.join(f.root, "outside"); await fs.mkdir(outside); const sentinel = path.join(outside, "sentinel"); await fs.writeFile(sentinel, "untouched");
    if (mutation === "root-link") { await fs.rm(f.remote, { recursive: true }); await fs.symlink(outside, f.remote); }
    if (mutation === "ancestor-link") { const alias = path.join(f.root, "alias"); await fs.symlink(f.root, alias); f.input.candidate.remoteRoot = path.join(alias, "remote"); }
    if (mutation === "runtime-link") await fs.symlink(outside, path.join(f.remote, ".paperclip-runtime"));
    if (mutation === "scratch-link") await fs.symlink(outside, path.join(f.remote, ".paperclip-upload-old"));
    if (mutation === "runtime-dir") { await fs.mkdir(path.join(f.remote, ".paperclip-runtime")); await fs.writeFile(path.join(f.remote, ".paperclip-runtime", "session"), "conversation"); }
    if (mutation === "scratch-file") await fs.writeFile(path.join(f.remote, ".paperclip-upload-old"), "unowned");
    if (mutation === "git-link") { await fs.rm(path.join(f.remote, ".git"), { recursive: true }); await fs.symlink(outside, path.join(f.remote, ".git")); }
    if (mutation === "git-pointer") { await fs.rm(path.join(f.remote, ".git"), { recursive: true }); await fs.writeFile(path.join(f.remote, ".git"), `gitdir: ${outside}\n`); }
    if (mutation === "hardlink") await fs.link(sentinel, path.join(f.remote, "hardlink"));
    if (mutation === "fifo") await run("mkfifo", [path.join(f.remote, "fifo")]);
    if (mutation === "escaping-link") await fs.symlink(sentinel, path.join(f.remote, "link"));
    const before = await fs.stat(sentinel);
    await expect(f.verify()).rejects.toThrow(/native_workspace_seed_.*unproved/);
    const after = await fs.stat(sentinel); expect(after.atimeMs).toBe(before.atimeMs); expect(after.mtimeMs).toBe(before.mtimeMs); expect(await fs.readFile(sentinel, "utf8")).toBe("untouched");
  });
  it.each(["file-mutates", "root-swapped"])("refuses %s during the actual hash, joining the mutator and scanner", async mutation => {
    const f = await fixture(), file = path.join(f.remote, "large");
    await fs.writeFile(path.join(f.local, "large"), Buffer.alloc(64 * 1024 * 1024));
    await fs.copyFile(path.join(f.local, "large"), file);
    f.input.baseline = await captureDirectorySnapshot(f.local, { exclude: [".git"] });
    let actuated = false;
    f.input.target.runner = { execute: async input => {
      const child = spawn(input.command, input.args ?? [], { cwd: input.cwd, env: process.env, stdio: ["pipe", "pipe", "pipe"] });
      let stdout = "", stderr = "", closed = false, timedOut = false, mutationError: unknown;
      const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, input.timeoutMs ?? 20000);
      const finished = new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        child.stdout.on("data", bytes => { stdout += bytes; }); child.stderr.on("data", bytes => { stderr += bytes; });
        child.on("error", error => { closed = true; clearTimeout(timer); reject(error); });
        child.on("close", (exitCode, signal) => { closed = true; clearTimeout(timer); resolve({ stdout, stderr, timedOut, exitCode, signal, pid: child.pid ?? null, startedAt: null }); });
      });
      child.stdin.end();
      const mutator = (async () => {
        while (!closed && !actuated) {
          const fds = await fs.readdir(`/proc/${child.pid}/fd`).catch(() => []);
          for (const fd of fds) {
            if (await fs.readlink(`/proc/${child.pid}/fd/${fd}`).catch(() => "") !== file) continue;
            if (mutation === "file-mutates") await fs.writeFile(file, "changed while hashing");
            else { await fs.rename(f.remote, f.remote + "-old"); await fs.mkdir(f.remote); }
            actuated = true; break;
          }
          if (!actuated) await new Promise(resolve => setTimeout(resolve, 1));
        }
      })().catch(error => { mutationError = error; child.kill("SIGKILL"); });
      try { const result = await finished; await mutator; if (mutationError) throw mutationError; return result; }
      finally { closed = true; await mutator; }
    } };
    await expect(f.verify()).rejects.toThrow(/native_workspace_seed_.*unproved/);
    expect(actuated).toBe(true);
  });
  it("rejects an oversized argv policy before launching anything", async () => {
    const f = await fixture(); let executions = 0;
    f.input.candidate.repositories[0].path = "x".repeat(65536);
    f.input.target.runner = { execute: async input => { executions++; return runner.execute(input); } };
    await expect(f.verify()).rejects.toThrow("native_workspace_seed_input_limit"); expect(executions).toBe(0);
  });
  it.each([{ entries: 1 }, { bytes: 1 }, { fileBytes: 1 }, { depth: 1 }, { recordsBytes: 1 }, { recordBytes: 1 }, { seconds: 0.000001 }])("rejects budget exhaustion %j rather than truncated success", async limits => {
    const f = await fixture(); await expect(verifyNativeWorkspaceSeed({ ...f.input, limits })).rejects.toThrow(/native_workspace_seed_.*unproved/);
  });
  it.each(["timeout", "disconnect", "nonzero", "missing-python", "banner", "duplicate", "nonce", "partial", "trailing", "oversized", "missing-timeout-flag", "missing-signal", "missing-stderr"])("cannot upload/admit after %s launch/proof uncertainty", async mode => {
    const f = await fixture(); f.input.target.runner = { execute: async input => {
      if (mode === "disconnect") throw new Error("private provider diagnostic");
      if (mode === "missing-python") return runner.execute({ ...input, args: ["-i", "/missing-python"] });
      const result = await runner.execute(input);
      if (mode === "timeout") return { ...result, timedOut: true, exitCode: null };
      if (mode === "nonzero") return { ...result, exitCode: 1 };
      if (mode === "missing-timeout-flag") return { ...result, timedOut: undefined } as never;
      if (mode === "missing-signal") return { ...result, signal: undefined } as never;
      if (mode === "missing-stderr") return { ...result, stderr: undefined } as never;
      if (mode === "banner") return { ...result, stdout: `profile banner\n${result.stdout}` };
      if (mode === "partial") return { ...result, stdout: result.stdout.slice(0, 10) };
      if (mode === "trailing") return { ...result, stdout: result.stdout + "{}" };
      if (mode === "oversized") return { ...result, stdout: "x".repeat(65537) };
      if (mode === "duplicate") return { ...result, stdout: result.stdout.replace('{"v":1,', '{"v":1,"v":1,') };
      expect(input.stdin).toBeUndefined();
      return { ...result, stdout: result.stdout.replace(JSON.parse(input.args!.at(-1)!).nonce, "wrong-nonce") };
    } };
    await expect(f.verify()).rejects.toThrow(/native_workspace_seed_.*(unproved|unsettled)/);
  });
  it("isolates inherited Python loader variables at the executable boundary", async () => {
    const f = await fixture(); const poison = path.join(f.root, "poison"); await fs.mkdir(poison);
    await fs.writeFile(path.join(poison, "sitecustomize.py"), "raise Exception('poison')\n");
    f.input.target.runner = { execute: input => runner.execute({ ...input, env: { PYTHONPATH: poison, PYTHONHOME: "/not-python" } }) };
    expect(await f.verify()).toMatchObject({ verified: true });
  });
});

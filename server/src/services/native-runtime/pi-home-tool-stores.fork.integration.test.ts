import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { cp, mkdir, mkdtemp, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { captureNativeHarnessArchive, MAX_NATIVE_HARNESS_ENTRIES } from "./native-harness-backup-archive.js";
import { buildNativeHarnessBackupManifestStreamed, remoteHarnessBackupExcludeEntries, resolveNativeHarnessPersistenceProfile, retiredAttachDirectoryMatches,
  syncRemoteRunnerDirectoryOut, verifyNativeHarnessBackupStreamed } from "./native-session-executor.js";

const run = promisify(execFile), roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

const execution = { provider: { kind: "pi_rpc", model: "example/model" }, session: { driverKind: "pi_rpc", normalizedSessionId: "session",
  protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } } } as unknown as NativeExecutionInput;
const saved = { ...execution, binding: { companyId: "company", agentId: "agent", issueId: "task", runId: "run" }, workspace: { cwd: "/workspace" } } as unknown as NativeExecutionInput;
const session = `pi-sessions/${createHash("sha256").update("session").digest("hex")}`, home = `${session}/pi-home`;

/** The sandbox: its commands run here. `plugin` moves files itself, as a sandbox plug-in with native sync does. */
function sandbox(plugin: boolean): CommandManagedRuntimeRunner {
  const execute: CommandManagedRuntimeRunner["execute"] = async ({ command, args = [] }) => {
    const startedAt = new Date().toISOString();
    try {
      const { stdout, stderr } = await run(command, args, { maxBuffer: 64 * 1024 * 1024 });
      return { exitCode: 0, signal: null, timedOut: false, stdout, stderr, startedAt, pid: null };
    } catch (error) {
      const { code, stdout = "", stderr = String(error) } = error as { code?: number; stdout?: string; stderr?: string };
      return { exitCode: typeof code === "number" ? code : 1, signal: null, timedOut: false, stdout, stderr, startedAt, pid: null };
    }
  };
  if (!plugin) return { execute };
  const sync: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
    for (const file of operations.flatMap(operation => operation.files)) await cp(file.sourcePath, file.targetPath, { recursive: true, verbatimSymlinks: true });
    return { operations: operations.map(({ operationId, files }) => ({ operationId, filesTransferred: files.length, bytesTransferred: 0 })) };
  };
  return { execute, syncIn: sync, syncOut: sync };
}

async function box(files: Record<string, string>) {
  const root = await mkdtemp(join(tmpdir(), "pi-home-stores-"));
  roots.push(root);
  for (const [path, text] of Object.entries(files)) {
    await mkdir(dirname(join(root, "runner", path)), { recursive: true });
    await writeFile(join(root, "runner", path), text);
  }
  return root;
}

async function save(root: string, plugin: boolean) {
  const [directory] = resolveNativeHarnessPersistenceProfile(execution).directories;
  await syncRemoteRunnerDirectoryOut({ runner: sandbox(plugin), sourcePath: join(root, "runner"), targetPath: join(root, "saved/runner"), mode: 0o700,
    excludeEntries: remoteHarnessBackupExcludeEntries(directory!) });
  await captureNativeHarnessArchive(join(root, "saved"), join(root, "saved.tar"));
  return (await Promise.all((await readdir(join(root, "saved/runner"), { recursive: true, withFileTypes: true })).filter(entry => entry.isFile())
    .map(async entry => join(entry.parentPath, entry.name).slice(join(root, "saved/runner").length + 1)))).sort();
}

const conversation = { "runner-state.json": "{}", "codex-provider-state.json": "{}", [`${session}/session.jsonl`]: "{\"turn\":1}\n",
  [`${home}/agent/settings.json`]: "{}" };

describe("a Pi conversation whose home holds a tool's own store", () => {
  // Seen on a real conversation: 97,000 files of pnpm's store beside 2 MB of its own.
  it("is saved although that store alone has more files than a save may hold", async () => {
    const root = await box(conversation), store = join(root, "runner", home, ".local/share/pnpm/store/v11/files");
    await mkdir(store, { recursive: true });
    await run("sh", ["-c", `cd "$1" && seq ${MAX_NATIVE_HARNESS_ENTRIES + 1} | xargs touch`, "fill", store], { maxBuffer: 1024 });
    expect(await save(root, true)).toEqual(Object.keys(conversation).sort());
    expect((await stat(join(root, "saved.tar"))).size).toBeLessThan(64 * 1024);
    expect((await readdir(store)).length).toBe(MAX_NATIVE_HARNESS_ENTRIES + 1);
  }, 60_000);

  it.each([true, false])("leaves out exactly what a tool fetches again, nothing that only looks like it (plug-in moves the files: %s)", async plugin => {
    const kept = { ...conversation, ...Object.fromEntries(["go/src/main.go", "go/bin/tool", "scratch/go/pkg/notes.md", ".local/share/notes/a.md",
      ".local/share/pnpm/global/package.json", ".local/state/pnpm/pnpm-state.json", ".cache/other/index", ".cache/pip-tools/a", "notes/.cache/uv/a", ".bun/bin/bun", ".bun/install/global/package.json",
      ".config/tool.json", "config/go/env", "data/notes.md", ".npm/_logs/debug.log"].map(path => [`${home}/${path}`, path])) };
    const root = await box({ ...kept, ...Object.fromEntries(["go/pkg/mod/a@1.0.0/a.go", ".local/share/pnpm/store/v11/files/00/a", ".cache/node-gyp/24/node.h",
      ".cache/pnpm/metadata/a.json", ".bun/install/cache/a.npm", ".cache/ms-playwright/chromium-1/chrome", ".pnpm-store/v3/files/00/a", ".cache/npm/a", ".cache/yarn/v6/a",
      ".cache/pip/http/a", ".cache/uv/wheels/a", ".npm/_cacache/index", "data/pnpm/store/a", "agent/models.json"].map(path => [`${home}/${path}`, path])) });
    expect(await save(root, plugin)).toEqual(Object.keys(kept).sort());
  }, 30_000);

  it("leaves out every cache in a home that the product already clears when a sandbox's disk is full", async () => {
    const { HOME_CACHE_RELATIVE_PATHS } = await import("../sandbox-cache-reclaim.js");
    const [directory] = resolveNativeHarnessPersistenceProfile(execution).directories;
    expect(HOME_CACHE_RELATIVE_PATHS.filter(path => !directory!.excludeEntries.some(entry => `${home}/${path}` === entry || `${home}/${path}`.startsWith(`${entry}/`)))).toEqual([]);
  });

  // The server before this one saved the stores too. What it wrote is read by its own sums, which cover every file it holds.
  it("goes on from a save that the server before this one wrote with those stores in it", async () => {
    const stores = Object.fromEntries([".local/share/pnpm/store/v11/files/00/a", "go/pkg/mod/a@1.0.0/a.go"].map(path => [`${home}/${path}`, path]));
    const root = await box({ ...conversation, ...stores }), runnerInstanceId = "runner-instance", current = join(root, "failover-backups/current");
    await cp(join(root, "runner"), join(current, "runner"), { recursive: true });
    const manifest = await buildNativeHarnessBackupManifestStreamed({ backupRoot: current, execution: saved, runnerInstanceId,
      providerSessionIdentity: { providerSessionId: "provider-session" }, sourceProviderLeaseId: "box" });
    await writeFile(join(current, "manifest.json"), JSON.stringify(manifest));
    const read = () => verifyNativeHarnessBackupStreamed({ root, execution: saved, runnerInstanceId });
    expect(await read()).toMatchObject({ root: current, manifest, bytes: Object.values({ ...conversation, ...stores }).join("").length });

    // The box it came from is recognised too, also after that box has filled or emptied a store. A resumed box has its
    // Runner's own state set aside already.
    await rm(join(root, "runner/runner-state.json"));
    const [directory] = resolveNativeHarnessPersistenceProfile(saved).directories, sum = (text: string) => createHash("sha256").update(text).digest("hex");
    const sameAsBox = () => retiredAttachDirectoryMatches({ directory: directory!, backupRoot: current, remoteDirectory: join(root, "runner"), runner: sandbox(false),
      cut: { providerFile: "codex-provider-state.json", provider: sum("{}"), sessionHash: session.split("/")[1]!, history: sum(conversation[`${session}/session.jsonl`]!) } });
    expect(await sameAsBox()).toBe(true);
    await rm(join(root, "runner", home, "go/pkg"), { recursive: true });
    expect(await sameAsBox()).toBe(true);
    await writeFile(join(root, "runner", home, "agent/settings.json"), "{\"changed\":true}");
    expect(await sameAsBox()).toBe(false);

    // One other byte, also in a store, or another sum: it proves nothing.
    await writeFile(join(current, "runner", home, "go/pkg/mod/a@1.0.0/a.go"), "other");
    expect(await read()).toBeNull();
    await writeFile(join(current, "runner", home, "go/pkg/mod/a@1.0.0/a.go"), "go/pkg/mod/a@1.0.0/a.go");
    expect(await read()).not.toBeNull();
    await writeFile(join(current, "manifest.json"), JSON.stringify({ ...manifest, directories: manifest.directories.map(entry => ({ ...entry, sha256: sum("other") })) }));
    expect(await read()).toBeNull();
  });
});

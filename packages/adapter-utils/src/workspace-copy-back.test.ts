import fs from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { promisify } from "node:util";
import { fileURLToPath, pathToFileURL } from "node:url";
import { afterEach, describe, expect, it, vi } from "vitest";
import { captureWorkspaceCopyBack, restoreWorkspaceCopyBack, workspaceCopyBackScratchBase } from "./workspace-copy-back.js";
import { assertSyncOperationsConfined, type SandboxManagedRuntimeClient, type SandboxSyncOperation } from "./sandbox-managed-runtime.js";
import { captureDirectorySnapshot, disposeDirectorySnapshot, openDirectorySnapshot, serializeDirectorySnapshot } from "./workspace-restore-merge.js";
import { readGitWorkspaceSnapshot } from "./git-workspace-sync.js";

const exec = promisify(execFile);
const roots: string[] = [];
function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>(r => { resolve = r; });
  return { promise, resolve };
}
afterEach(async () => { vi.unstubAllEnvs(); for (const root of roots.splice(0)) await fs.rm(root, { recursive: true, force: true }); });

async function fixture(git = false) {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "copy-back-frozen-")));
  roots.push(root);
  vi.stubEnv("PAPERCLIP_HOME", path.join(root, "home"));
  const host = path.join(root, "host"), box = path.join(root, "box"), state = path.join(root, "state");
  await fs.mkdir(host); await fs.mkdir(box); await fs.mkdir(state);
  await fs.writeFile(path.join(host, "file"), "old\n");
  if (git) {
    await exec("git", ["init", "-b", "main", host]);
    await exec("git", ["-C", host, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "add", "."]);
    await exec("git", ["-C", host, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "baseline"]);
  }
  await fs.cp(host, box, { recursive: true });
  const baseline = await captureDirectorySnapshot(host, { exclude: [".git", ".paperclip-runtime"], diskBacked: true });
  const gitSnapshot = git ? await readGitWorkspaceSnapshot(host) : null;
  const transfer = async (operations: SandboxSyncOperation[], outbound = false) => {
    assertSyncOperationsConfined(operations, outbound
      ? { sourceRoots: [box, workspaceCopyBackScratchBase(box)!], targetRoots: [state] }
      : { sourceRoots: [state], targetRoots: [box, workspaceCopyBackScratchBase(box)!] });
    for (const operation of operations) for (const file of operation.files) {
      await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
      await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", dereference: false, verbatimSymlinks: true });
    }
    return { operations: operations.map(op => ({ operationId: op.operationId, bytesTransferred: 0, filesTransferred: op.files.length })) };
  };
  const client: SandboxManagedRuntimeClient = {
    makeDir: async p => { await fs.mkdir(p, { recursive: true }); },
    writeFile: async (p, b) => { await fs.mkdir(path.dirname(p), { recursive: true }); await fs.writeFile(p, Buffer.from(b)); },
    readFile: p => fs.readFile(p), listFiles: p => fs.readdir(p), remove: async p => { await fs.rm(p, { recursive: true, force: true }); },
    run: async command => { await exec("sh", ["-c", command], { maxBuffer: 32 * 1024 * 1024 }); },
    syncIn: operations => transfer(operations), syncOut: operations => transfer(operations, true),
  };
  const capture = (previous = baseline) => captureWorkspaceCopyBack({ client, spec: {
    transport: "sandbox", provider: "local-filesystem", sandboxId: "test-only", remoteCwd: box, timeoutMs: 30_000, apiKey: null,
  }, runtimeRoot: path.join(box, ".paperclip-runtime", "paperclip-runner"), workspaceRemoteDir: box,
    localRoot: state, baseline: previous, gitSnapshot, repositories: [] });
  const restore = (checkpoint: NonNullable<Awaited<ReturnType<typeof capture>>>, previous = baseline, onTransferred?: () => Promise<void>) =>
    restoreWorkspaceCopyBack({ client, capture: checkpoint, baseline: previous, workspaceLocalDir: host, gitSnapshot, repositories: [], onTransferred });
  return { root, host, box, state, baseline, client, capture, restore };
}

describe("immutable turn-end workspace copy", () => {
  it("freezes the checkpoint's own counts without scanning the payload again", async () => {
    const f = await fixture();
    try {
      await fs.writeFile(path.join(f.box, "file"), "new bytes\n");
      await fs.mkdir(path.join(f.box, "dir"));
      await fs.writeFile(path.join(f.box, "dir", "added"), "added\n");
      const checkpoint = (await f.capture())!;
      const receipt = JSON.parse(await fs.readFile(path.join(checkpoint.remoteRoot, "output", "receipt.json"), "utf8"));
      expect(checkpoint.counts).toEqual({ changedFiles: receipt.files, payloadBytes: receipt.bytes, scannedFiles: receipt.scanned });
      expect(checkpoint.counts).toEqual({ changedFiles: 2, payloadBytes: 16, scannedFiles: 3 });
      await fs.writeFile(path.join(f.box, "file"), "a later writer's different bytes\n");
      await f.restore(checkpoint);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("new bytes\n");
      expect(checkpoint.counts?.payloadBytes).toBe(16);
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it.each(["missing", "invalid", "unsafe counts"])("a %s count receipt never fails the frozen copy", async mode => {
    const f = await fixture();
    try {
      const readFile = f.client.readFile;
      f.client.readFile = async p => {
        if (!p.endsWith("/receipt.json")) return readFile(p);
        if (mode === "missing") throw new Error("injected receipt read failure");
        return Buffer.from(mode === "invalid" ? "not json" : JSON.stringify({ version: 1, files: -1, bytes: "secret/path", scanned: 1 }));
      };
      await fs.writeFile(path.join(f.box, "file"), "still saved\n");
      const checkpoint = (await f.capture())!;
      expect(checkpoint.counts).toEqual({ changedFiles: null, payloadBytes: null, scannedFiles: mode === "unsafe counts" ? 1 : null });
      await f.restore(checkpoint);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("still saved\n");
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("rf-5: overlapping writers cannot change the prior END, and the next delta uses that END rather than stale host", async () => {
    const f = await fixture();
    try {
      await fs.writeFile(path.join(f.box, "file"), "turn one\n");
      const first = (await f.capture())!;
      const nextBaseline = openDirectorySnapshot(first.snapshot as Extract<typeof first.snapshot, { version: 2 }>);
      const started = gate(), release = gate();
      const syncOut = f.client.syncOut!;
      f.client.syncOut = async operations => { started.resolve(); await release.promise; return syncOut(operations); };
      const firstCopy = f.restore(first);
      await started.promise;
      try {
        // The next provider is writing while the first transfer is held.
        await fs.writeFile(path.join(f.box, "file"), "turn two\n");
        await fs.writeFile(path.join(f.box, "second"), "only turn two\n");
        expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
      } finally { release.resolve(); await firstCopy; }
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn one\n");
      const second = (await f.capture(nextBaseline))!;
      await f.restore(second, nextBaseline);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn two\n");
      expect(await fs.readFile(path.join(f.host, "second"), "utf8")).toBe("only turn two\n");
      await disposeDirectorySnapshot(nextBaseline);
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("workspace clean/removal during a held N download cannot erase its external capture; N and N+1 reach the host", async () => {
    const f = await fixture(true);
    try {
      await fs.writeFile(path.join(f.box, "file"), "turn one\n");
      const first = (await f.capture())!;
      expect(path.relative(f.box, first.remoteRoot).startsWith("..")).toBe(true);
      expect((await fs.stat(first.remoteRoot)).dev).toBe((await fs.stat(f.box)).dev);
      const nextBaseline = openDirectorySnapshot(first.snapshot as Extract<typeof first.snapshot, { version: 2 }>);
      const started = gate(), release = gate(), original = f.client.syncOut!;
      f.client.syncOut = async operations => { started.resolve(); await release.promise; return original(operations); };
      const copying = f.restore(first);
      await started.promise;
      try {
        // Both former capture locations are removed by ordinary daily work.
        await exec("git", ["-C", f.box, "clean", "-fdx"]);
        await fs.rm(path.join(f.box, ".paperclip-runtime"), { recursive: true, force: true });
        expect((await fs.stat(first.remoteRoot)).isDirectory()).toBe(true);
        await fs.writeFile(path.join(f.box, "next-only"), "turn two\n");
      } finally { release.resolve(); await copying; f.client.syncOut = original; }
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn one\n");
      const next = (await f.capture(nextBaseline))!;
      await f.restore(next, nextBaseline);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn one\n");
      expect(await fs.readFile(path.join(f.host, "next-only"), "utf8")).toBe("turn two\n");
      await disposeDirectorySnapshot(nextBaseline);
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("keeps synchronous export if the external scratch parent is unsafe or no outside root exists", async () => {
    const f = await fixture();
    try {
      await fs.symlink(f.box, path.join(f.root, ".paperclip-copy-back"));
      expect(await f.capture()).toBeNull();
      expect(workspaceCopyBackScratchBase("/")).toBeNull();
      expect(await fs.readdir(f.state)).toEqual([]);
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("lost source during download leaves the last whole host copy untouched, and keeps remote scratch", async () => {
    const f = await fixture();
    try {
      await fs.writeFile(path.join(f.box, "file"), "unsaved\n");
      const checkpoint = (await f.capture())!;
      f.client.syncOut = async () => { throw new Error("sandbox_lost"); };
      const transferred = vi.fn(async () => {});
      await expect(f.restore(checkpoint, f.baseline, transferred)).rejects.toThrow("sandbox_lost");
      expect(transferred).not.toHaveBeenCalled();
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
      expect((await fs.stat(checkpoint.remoteRoot)).isDirectory()).toBe(true);
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("replays the durable download after the sandbox is lost and does not read the next live workspace", async () => {
    const f = await fixture();
    try {
      await fs.writeFile(path.join(f.box, "file"), "saved END\n");
      const checkpoint = (await f.capture())!;
      await expect(f.restore(checkpoint, f.baseline, async () => { throw new Error("controller_restarted"); })).rejects.toThrow("controller_restarted");
      await fs.rm(f.box, { recursive: true });
      f.client.syncOut = async () => { throw new Error("no sandbox"); };
      await f.restore(checkpoint);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("saved END\n");
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("refuses a changed manifest before host writes or releasing the provider pin", async () => {
    const f = await fixture();
    try {
      const checkpoint = (await f.capture())!;
      await fs.writeFile(path.join(checkpoint.remoteRoot, "output", "manifest.sqlite"), "corrupt");
      const transferred = vi.fn(async () => {});
      await expect(f.restore(checkpoint, f.baseline, transferred)).rejects.toThrow("workspace_copy_back_manifest_mismatch");
      expect(transferred).not.toHaveBeenCalled();
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("never overwrites a person's competing host edit", async () => {
    const f = await fixture();
    try {
      await fs.writeFile(path.join(f.box, "file"), "provider\n");
      const checkpoint = (await f.capture())!;
      await fs.writeFile(path.join(f.host, "file"), "person\n");
      await expect(f.restore(checkpoint)).rejects.toMatchObject({ code: "DIRECTORY_MERGE_CONFLICT" });
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("person\n");
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("freezes Git tip, dirty files and symlinks before a later writer", async () => {
    const f = await fixture(true);
    try {
      await fs.writeFile(path.join(f.box, "file"), "committed\n");
      await exec("git", ["-C", f.box, "add", "."]);
      await exec("git", ["-C", f.box, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-m", "turn one"]);
      const head = (await exec("git", ["-C", f.box, "rev-parse", "HEAD"])).stdout.trim();
      await fs.symlink("file", path.join(f.box, "link"));
      const checkpoint = (await f.capture())!;
      await fs.writeFile(path.join(f.box, "file"), "later writer\n");
      await f.restore(checkpoint);
      expect((await exec("git", ["-C", f.host, "rev-parse", "HEAD"])).stdout.trim()).toBe(head);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("committed\n");
      expect(await fs.readlink(path.join(f.host, "link"))).toBe("file");
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("does not follow or alter a person's symlinked Git exclude when reserving runtime scratch", async () => {
    const f = await fixture(true);
    try {
      const personal = path.join(f.box, "personal-ignore"); await fs.writeFile(personal, "my-pattern\n");
      const exclude = path.join(f.box, ".git", "info", "exclude"); await fs.rm(exclude, { force: true }); await fs.symlink(personal, exclude);
      await expect(f.capture()).rejects.toThrow("workspace_copy_back_runtime_ignore_unsafe");
      expect(await fs.readFile(personal, "utf8")).toBe("my-pattern\n");
      expect(await fs.readlink(exclude)).toBe(personal);
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });

  it("keeps the synchronous fallback when sparse checkpoints are unsupported", async () => {
    const f = await fixture();
    try {
      f.client.run = async () => { throw new Error("node_sqlite_unavailable"); };
      expect(await f.capture()).toBeNull();
      expect(await fs.readdir(f.state)).toEqual([]);
    } finally { await disposeDirectorySnapshot(f.baseline); }
  });
});

it("SIGKILL mid-merge publishes only whole old/new files and never reaches afterApply", async () => {
  const f = await fixture();
  const count = 40;
  const oldBytes = "O".repeat(128 * 1024), newBytes = "N".repeat(128 * 1024);
  const source = path.join(f.root, "incoming"); await fs.mkdir(source);
  for (let i = 0; i < count; i++) {
    await fs.writeFile(path.join(f.host, `item-${i}`), oldBytes);
    await fs.writeFile(path.join(source, `item-${i}`), newBytes);
  }
  const baseline = await captureDirectorySnapshot(f.host, { diskBacked: true });
  const script = path.join(f.root, "merge.mjs");
  await fs.writeFile(script, `import fs from 'node:fs/promises';
import { mergeDirectoryWithBaseline, openDirectorySnapshot } from ${JSON.stringify(pathToFileURL(path.resolve("packages/adapter-utils/src/workspace-restore-merge.ts")).href)};
const original = fs.rename.bind(fs); let renamed = false;
fs.rename = async (...args) => { await original(...args); if (!renamed && String(args[1]).includes('/item-')) { renamed = true; process.stdout.write('FIRST_RENAME\\n'); await new Promise(() => {}); } };
await mergeDirectoryWithBaseline({ baseline: openDirectorySnapshot(${JSON.stringify(serializeDirectorySnapshot(baseline))}), sourceDir: ${JSON.stringify(source)}, targetDir: ${JSON.stringify(f.host)}, afterApply: () => fs.writeFile(${JSON.stringify(path.join(f.root, "current"))}, 'current') });`);
  const child = spawn(process.execPath, ["--import", fileURLToPath(new URL("../node_modules/tsx/dist/loader.mjs", import.meta.url)), script], { stdio: ["ignore", "pipe", "pipe"] });
  let stderr = ""; child.stderr.on("data", c => { stderr += c; });
  const exit = once(child, "exit");
  try {
    await Promise.race([
      new Promise<void>(resolve => { child.stdout.on("data", bytes => { if (String(bytes).includes("FIRST_RENAME")) resolve(); }); }),
      exit.then(() => { throw new Error(`merge exited before pause: ${stderr}`); }),
    ]);
    child.kill("SIGKILL"); await exit;
    let old = 0, updated = 0;
    for (let i = 0; i < count; i++) {
      const bytes = await fs.readFile(path.join(f.host, `item-${i}`), "utf8");
      expect([oldBytes, newBytes]).toContain(bytes);
      if (bytes === oldBytes) old++; else updated++;
    }
    expect(old).toBeGreaterThan(0); expect(updated).toBeGreaterThan(0);
    await expect(fs.stat(path.join(f.root, "current"))).rejects.toMatchObject({ code: "ENOENT" });
  } finally { if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL"); await exit;
    await disposeDirectorySnapshot(baseline); await disposeDirectorySnapshot(f.baseline); }
}, 30_000);

import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  captureTaskDirectorySnapshot,
  checkTaskDirectorySnapshot,
  TaskDirectorySnapshotSkip,
} from "../services/isolated-task-directory-snapshot.js";

describe("task directory dry-run check", () => {
  const roots: string[] = [];
  afterEach(async () => {
    vi.restoreAllMocks();
    for (const root of roots.splice(0)) await fs.rm(root, { recursive: true, force: true });
  });

  async function directory() {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-task-directory-check-"));
    roots.push(root);
    await fs.writeFile(path.join(root, "report.md"), "final report\n");
    await fs.mkdir(path.join(root, "nested", "deeper"), { recursive: true });
    // Larger than one stream chunk, so the streamed hash covers more than one read.
    await fs.writeFile(path.join(root, "nested", "deeper", "data.bin"), Buffer.alloc(300 * 1024, 7));
    await fs.writeFile(path.join(root, "run.sh"), "#!/bin/sh\necho ok\n", { mode: 0o755 });
    await fs.symlink("report.md", path.join(root, "link"));
    await fs.writeFile(path.join(root, "package.json"), "{\"name\":\"fixture\"}\n");
    await fs.mkdir(path.join(root, "node_modules", "dep"), { recursive: true });
    await fs.writeFile(path.join(root, "node_modules", "dep", "index.js"), "module.exports = 1;\n");
    return root;
  }

  it("reports what a capture reports, without the file bodies", async () => {
    const root = await directory();
    const captured = await captureTaskDirectorySnapshot(root);
    const checked = await checkTaskDirectorySnapshot(root);
    expect(checked).toEqual({ digest: captured.digest, files: captured.files, excluded: captured.excluded });
    expect(checked).not.toHaveProperty("payload");
  });

  it("never asks for a whole file", async () => {
    const root = await directory();
    const handle = await fs.open(path.join(root, "report.md"));
    const wholeFile = vi.spyOn(Object.getPrototypeOf(handle), "readFile");
    await handle.close();
    await checkTaskDirectorySnapshot(root);
    expect(wholeFile).not.toHaveBeenCalled();
    await captureTaskDirectorySnapshot(root);
    expect(wholeFile).toHaveBeenCalled();
  });

  it.each([
    [{ maxFiles: 2, maxFileBytes: 1024 * 1024, maxTotalBytes: 1024 * 1024 }, "task_directory_too_many_files"],
    [{ maxFiles: 100, maxFileBytes: 1024, maxTotalBytes: 1024 * 1024 }, "task_directory_file_too_large"],
    [{ maxFiles: 100, maxFileBytes: 1024 * 1024, maxTotalBytes: 1024 }, "task_directory_too_large"],
  ])("skips for the reason a capture skips (%#)", async (limits, reason) => {
    const root = await directory();
    const skip = async (run: () => Promise<unknown>) => run().then(() => null, (error: unknown) =>
      error instanceof TaskDirectorySnapshotSkip ? error.reason : `unexpected: ${String(error)}`);
    expect(await skip(() => captureTaskDirectorySnapshot(root, { limits }))).toBe(reason);
    expect(await skip(() => checkTaskDirectorySnapshot(root, { limits }))).toBe(reason);
  });
});

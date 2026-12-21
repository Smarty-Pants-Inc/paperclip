import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";

const scratchDirectories: string[] = [];

afterEach(async () => {
  await Promise.all(
    scratchDirectories.splice(0).map((directory) =>
      rm(directory, { recursive: true, force: true })
    ),
  );
});

const restoredMountEvidence = "__PAPERCLIP_SOURCE_MOUNT__=fuse\n";

describe("remote checkpoint snapshot after a box restore", () => {
  it("retries the checkpoint snapshot once when the source changed during a box restore", async () => {
    const root = await mkdtemp(join(tmpdir(), "synthetic-snapshot-retry-9f3a46-"));
    scratchDirectories.push(root);
    const sourcePath = join(root, "remote-restore-9f3a46", "provider-home");
    const targetPath = join(root, "checkpoint-9f3a46", "provider-home");
    await mkdir(sourcePath, { recursive: true });
    await writeFile(join(sourcePath, "session-state-7c2e.jsonl"), "synthetic-session-row-9f3a46\n");

    let snapshotAttempts = 0;
    let restoreWaitAttempts = 0;
    const execute = vi.fn(async ({ args }: { command: string; args: string[] }) => {
      const script = String(args[1] ?? "");
      if (script.startsWith("test -d ")) {
        return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
      }
      if (script.includes(" -cf ")) {
        snapshotAttempts += 1;
        if (snapshotAttempts === 1) {
          return {
            exitCode: 2,
            timedOut: false,
            stdout: restoredMountEvidence,
            stderr: "tar: .: file changed as we read it\n",
          };
        }
        return {
          exitCode: 0,
          timedOut: false,
          stdout: "__PAPERCLIP_ARCHIVE_BYTES__=4096\n",
          stderr: "",
        };
      }
      if (script.includes("started=$(date +%s)")) {
        restoreWaitAttempts += 1;
        return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
      }
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const syncOut = vi.fn(async (operations: Array<{ files: Array<{ targetPath: string }> }>) => {
      for (const operation of operations) {
        for (const file of operation.files) {
          await mkdir(file.targetPath, { recursive: true });
          await writeFile(
            join(file.targetPath, "session-state-7c2e.jsonl"),
            await readFile(join(sourcePath, "session-state-7c2e.jsonl")),
          );
        }
      }
    });

    await syncRemoteRunnerDirectoryOut({
      runner: { execute, syncOut } as never,
      sourcePath,
      targetPath,
      mode: 0o700,
      excludeEntries: ["tmp"],
    });

    expect(snapshotAttempts).toBe(2);
    expect(restoreWaitAttempts).toBe(1);
    expect(syncOut).toHaveBeenCalledOnce();
    expect(await readFile(join(targetPath, "session-state-7c2e.jsonl"), "utf8")).toBe(
      "synthetic-session-row-9f3a46\n",
    );
  });

  it("still refuses a source that is changing after the retry", async () => {
    const root = await mkdtemp(join(tmpdir(), "synthetic-snapshot-refused-9f3a46-"));
    scratchDirectories.push(root);
    const sourcePath = join(root, "remote-restore-refused-9f3a46", "provider-home");
    const targetPath = join(root, "checkpoint-refused-9f3a46", "provider-home");
    await mkdir(sourcePath, { recursive: true });
    await writeFile(join(sourcePath, "session-state-7c2e.jsonl"), "synthetic-session-row-9f3a46\n");

    let snapshotAttempts = 0;
    const execute = vi.fn(async ({ args }: { command: string; args: string[] }) => {
      const script = String(args[1] ?? "");
      if (script.startsWith("test -d ")) {
        return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
      }
      if (script.includes(" -cf ")) {
        snapshotAttempts += 1;
        return {
          exitCode: 2,
          timedOut: false,
          stdout: restoredMountEvidence,
          stderr: "tar: .: file changed as we read it\n",
        };
      }
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const syncOut = vi.fn(async () => undefined);

    await expect(
      syncRemoteRunnerDirectoryOut({
        runner: { execute, syncOut } as never,
        sourcePath,
        targetPath,
        mode: 0o700,
        excludeEntries: ["tmp"],
      }),
    ).rejects.toThrow("runner_remote_checkpoint_snapshot_failed: source_changed");

    expect(snapshotAttempts).toBe(2);
    expect(syncOut).not.toHaveBeenCalled();
  });

  it.each([
    ["a completed non-FUSE mount", "__PAPERCLIP_SOURCE_MOUNT__=ext4\n"],
    ["no restoring-mount evidence", ""],
  ] as const)(
    "refuses a source change without restoring-mount evidence (%s)",
    async (_name, mountStdout) => {
      const root = await mkdtemp(join(tmpdir(), "synthetic-snapshot-complete-9f3a46-"));
      scratchDirectories.push(root);
      const sourcePath = join(root, "remote-restore-complete-9f3a46", "provider-home");
      const targetPath = join(root, "checkpoint-complete-9f3a46", "provider-home");
      await mkdir(sourcePath, { recursive: true });
      await writeFile(join(sourcePath, "session-state-7c2e.jsonl"), "synthetic-session-row-9f3a46\n");

      let snapshotAttempts = 0;
      let restoreWaitAttempts = 0;
      const execute = vi.fn(async ({ args }: { command: string; args: string[] }) => {
        const script = String(args[1] ?? "");
        if (script.startsWith("test -d ")) {
          return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
        }
        if (script.includes(" -cf ")) {
          snapshotAttempts += 1;
          if (snapshotAttempts === 1) {
            return {
              exitCode: 2,
              timedOut: false,
              stdout: mountStdout,
              stderr: "tar: .: file changed as we read it\n",
            };
          }
          return {
            exitCode: 0,
            timedOut: false,
            stdout: "__PAPERCLIP_ARCHIVE_BYTES__=4096\n",
            stderr: "",
          };
        }
        if (script.includes("started=$(date +%s)")) restoreWaitAttempts += 1;
        return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
      });
      const syncOut = vi.fn(async () => undefined);

      await expect(
        syncRemoteRunnerDirectoryOut({
          runner: { execute, syncOut } as never,
          sourcePath,
          targetPath,
          mode: 0o700,
          excludeEntries: ["tmp"],
        }),
      ).rejects.toThrow("runner_remote_checkpoint_snapshot_failed: source_changed");

      expect(snapshotAttempts).toBe(1);
      expect(restoreWaitAttempts).toBe(0);
      expect(syncOut).not.toHaveBeenCalled();
    },
  );

  it("does not retry when the restore wait reaches its bound", async () => {
    const root = await mkdtemp(join(tmpdir(), "synthetic-snapshot-bound-9f3a46-"));
    scratchDirectories.push(root);
    const sourcePath = join(root, "remote-restore-bound-9f3a46", "provider-home");
    const targetPath = join(root, "checkpoint-bound-9f3a46", "provider-home");
    await mkdir(sourcePath, { recursive: true });
    await writeFile(join(sourcePath, "session-state-7c2e.jsonl"), "synthetic-session-row-9f3a46\n");

    let snapshotAttempts = 0;
    let restoreWaitAttempts = 0;
    const execute = vi.fn(async ({ args }: { command: string; args: string[] }) => {
      const script = String(args[1] ?? "");
      if (script.startsWith("test -d ")) {
        return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
      }
      if (script.includes(" -cf ")) {
        snapshotAttempts += 1;
        if (snapshotAttempts === 1) {
          return {
            exitCode: 2,
            timedOut: false,
            stdout: restoredMountEvidence,
            stderr: "tar: .: file changed as we read it\n",
          };
        }
        return {
          exitCode: 0,
          timedOut: false,
          stdout: "__PAPERCLIP_ARCHIVE_BYTES__=4096\n",
          stderr: "",
        };
      }
      if (script.includes("started=$(date +%s)")) {
        restoreWaitAttempts += 1;
        return { exitCode: 3, timedOut: false, stdout: "", stderr: "" };
      }
      return { exitCode: 0, timedOut: false, stdout: "", stderr: "" };
    });
    const syncOut = vi.fn(async () => undefined);

    await expect(
      syncRemoteRunnerDirectoryOut({
        runner: { execute, syncOut } as never,
        sourcePath,
        targetPath,
        mode: 0o700,
        excludeEntries: ["tmp"],
      }),
    ).rejects.toThrow("runner_remote_checkpoint_snapshot_failed: source_changed");

    expect(snapshotAttempts).toBe(1);
    expect(restoreWaitAttempts).toBe(1);
    expect(syncOut).not.toHaveBeenCalled();
  });
});

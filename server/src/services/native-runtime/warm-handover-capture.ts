import { execFile } from "node:child_process";
import { chmod, lstat, readdir, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";

// Compare the entire suspended tree, not just the two journals. Keep names, modes, empty
// directories and link text. Never dereference symlinks. Only the checksum leaves the box.
// A missing tool, an unsupported entry (including a tar warning), or a short read is a miss.
const checksum = `set -euo pipefail
unset TAR_OPTIONS
export LC_ALL=C
test -d "$1" && test ! -L "$1" || exit 1
cd -- "$1"
shift
tar --format=gnu --sort=name --numeric-owner --owner=0 --group=0 --mtime=@0 --hard-dereference "$@" -cf - . | sha256sum`;

/** Boat normally installs a private snapshot (umask 077) with the requested mode on its
 * root and each regular file. Defer that mapping until the source-mode comparison is done.
 * Only walk the unpublished directory. Never chmod a link or its target through the link. */
export async function applyWarmSnapshotMode(root: string, mode: number): Promise<void> {
  const visit = async (dir: string) => {
    for (const entry of await readdir(dir, { withFileTypes: true })) {
      const file = join(dir, entry.name);
      if (entry.isFile()) await chmod(file, mode);
      if (entry.isDirectory()) {
        await visit(file);
        await chmod(file, (await lstat(file)).mode & 0o700);
      }
    }
  };
  if (!(await lstat(root)).isDirectory()) throw new Error("runner_harness_backup_unsupported_entry");
  await visit(root);
  await chmod(root, mode);
}

/** Consume an unpublished idle transfer. Only the normal suspended checkpoint can publish it. */
export async function tryWarmHandoverCapture(input: {
  runner: CommandManagedRuntimeRunner;
  remote: string;
  excludeArgs: string[];
  staging: string;
  publishMode?: number;
  target: string;
  suspendedJournal: string;
  current: () => boolean;
}): Promise<boolean> {
  const { runner, remote, excludeArgs, staging, target, suspendedJournal, current } = input;
  try {
    // Work only in the unpublished staging directory. On any miss the ordinary transfer
    // still has an untouched destination, even if cleanup of staging later fails.
    const source = join(staging, "runner");
    if (!(await lstat(source)).isDirectory()) return false;
    const journal = join(source, "runner-state.json");
    const ready = await lstat(journal);
    if (!ready.isFile()) return false;
    await rename(journal, join(staging, "ready.json"));
    await writeFile(journal, suspendedJournal, { flag: "wx", mode: ready.mode & 0o777 });
    // Runner retires a lineage record once the child exits. Keep the writer marker.
    // If any such record is still live, the full comparison below rejects this candidate.
    const lineage = join(source, "process-lineage");
    if (!(await lstat(lineage)).isDirectory()) return false;
    for (const name of await readdir(lineage)) {
      if (/^lineage-\d+-\d+\.json$/.test(name)) await rename(join(lineage, name), join(staging, name));
    }
    const args = ["-c", checksum, "paperclip-handover-checksum"];
    const [local, live] = await Promise.allSettled([
      promisify(execFile)("bash", [...args, source], { timeout: 10_000, maxBuffer: 4096 }),
      runner.execute({ command: "bash", args: [...args, remote, ...excludeArgs], bypassSession: true, timeoutMs: 10_000 }),
    ]);
    if (local.status !== "fulfilled" || live.status !== "fulfilled" || live.value.timedOut || live.value.exitCode !== 0
      || local.value.stderr || live.value.stderr) return false;
    const digest = local.value.stdout.trim();
    if (!/^[0-9a-f]{64}  -$/.test(digest) || live.value.stdout.trim() !== digest || !current()) return false;
    if (input.publishMode !== undefined) await applyWarmSnapshotMode(source, input.publishMode);
    if (!current()) return false;
    await rename(source, target);
    return true;
  } catch {
    return false;
  }
}

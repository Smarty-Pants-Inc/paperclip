import { mkdtempSync, rmSync } from "node:fs";
import { readFile, stat, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, posix, resolve } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { execFileBuffered } from "./off-loop-file-work.js";
import { remoteStagingFailure } from "./remote-runner-disk-reserve.js";

export type LaunchBatchAsset = { sourcePath: string; targetPath: string; mode: number };

/**
 * One command for small launch staging. Each separate provider sync costs a full
 * command round trip on the controller (and a file upload and delete), so a few
 * small launch files cost far more in round trips than on the box.
 *
 * The box result is the same as one provider sync per asset: a new directory gets
 * every file at the mapping mode and the root at the mapping mode last; a file gets
 * the mapping mode. A directory whose paths and bytes already match is kept, as the
 * separate presence check kept it. The batch never removes anything that is already
 * at a directory target: a target that exists and differs is left untouched and
 * returned, and the caller sends it through the provider's own directory sync,
 * which sets a non-plain target aside or refuses it.
 */
export const LAUNCH_BATCH_MAX_ARCHIVE_BYTES = 16 * 1024;
/**
 * The script is one `sh -c` argument; Linux refuses a single argument over 128 KiB
 * (MAX_ARG_STRLEN) however small the archive on stdin is. Stay well under it.
 */
export const LAUNCH_BATCH_MAX_SCRIPT_CHARS = 64 * 1024;

const sameContent = `const fs=require("node:fs"),p=require("node:path");function same(a,b){const x=fs.lstatSync(a),y=fs.lstatSync(b,{throwIfNoEntry:false});if(!y||y.isSymbolicLink())return false;if(x.isDirectory()){if(!y.isDirectory())return false;const n=fs.readdirSync(a).sort(),m=fs.readdirSync(b).sort();return n.length===m.length&&n.every((v,i)=>v===m[i]&&same(p.join(a,v),p.join(b,v)));}return x.isFile()&&y.isFile()&&fs.readFileSync(a).equals(fs.readFileSync(b));}try{process.exit(same(process.argv[1],process.argv[2])?0:1)}catch{process.exit(1)}`;

const q = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
const octal = (mode: number) => mode.toString(8).padStart(4, "0");

function validMode(mode: number) {
  if (!Number.isInteger(mode) || mode < 0 || mode > 0o7777) throw new Error("runner_remote_launch_batch_mode_invalid");
}

function validTarget(target: string) {
  if (!posix.isAbsolute(target) || posix.normalize(target) !== target || target.includes("\0") || target.endsWith("/")) {
    throw new Error("runner_remote_launch_batch_target_invalid");
  }
}

/**
 * Stages `directories` and `files` in one command. Returns null (nothing sent) when
 * the batch is empty, over the archive or script size bound, or a source path does
 * not exist, so the caller keeps its usual path and that path reports a missing
 * source as it did before this batch; otherwise the number of directories that were
 * already present and the directories whose existing target differs, which the batch
 * did not touch. Any other failure to prepare the batch is thrown.
 */
export async function stageRemoteLaunchBatch(input: {
  runner: CommandManagedRuntimeRunner;
  directories: readonly LaunchBatchAsset[];
  files: readonly LaunchBatchAsset[];
  maxArchiveBytes?: number;
}): Promise<{ kept: number; replace: LaunchBatchAsset[] } | null> {
  const entries = [...input.directories.map(asset => ({ ...asset, kind: "directory" as const })),
    ...input.files.map(asset => ({ ...asset, kind: "file" as const }))];
  if (entries.length === 0) return null;
  for (const entry of entries) { validMode(entry.mode); validTarget(entry.targetPath); }
  const bundleDir = mkdtempSync(join(tmpdir(), "paperclip-launch-batch-"));
  try {
    const archivePath = join(bundleDir, "batch.tar.gz");
    // Controller-owned index names are the only members; sources were checked by their callers.
    for (const [index, entry] of entries.entries()) {
      // A missing source is the one case the separate syncs already handle as before.
      const source = await stat(entry.sourcePath).catch((error: NodeJS.ErrnoException) => {
        if (error.code === "ENOENT") return null;
        throw error;
      });
      if (!source) return null;
      if (entry.kind === "directory" ? !source.isDirectory() : !source.isFile()) throw new Error("runner_remote_launch_batch_source_invalid");
      await symlink(resolve(entry.sourcePath), join(bundleDir, String(index)));
    }
    await execFileBuffered("tar", ["-h", "--hard-dereference", "--no-xattrs", "-czf", archivePath, "-C", bundleDir,
      ...entries.map((_, index) => String(index))], { maxBuffer: 1024 * 1024, env: { ...process.env, COPYFILE_DISABLE: "1" } });
    if ((await stat(archivePath)).size > (input.maxArchiveBytes ?? LAUNCH_BATCH_MAX_ARCHIVE_BYTES)) return null;
    const bytes = await readFile(archivePath);
    const steps = entries.map((entry, index) => {
      const target = q(entry.targetPath), parent = q(posix.dirname(entry.targetPath)), mode = octal(entry.mode);
      const open = `(target=${target}; mkdir -p -- ${parent}; stage=$(mktemp -d ${q(posix.join(posix.dirname(entry.targetPath), ".paperclip-launch-batch-XXXXXX"))}) || exit 1; ` +
        `trap 'chmod -R u+w -- "$stage" 2>/dev/null; rm -rf -- "$stage"' EXIT; mkdir "$stage/data"; `;
      if (entry.kind === "file") {
        return open +
          `tar -xzf "$archive" -p --no-same-owner -C "$stage/data" ${index} || exit 1; ` +
          `test -f "$stage/data/${index}" && test ! -L "$stage/data/${index}" || exit 1; ` +
          `chmod ${mode} -- "$stage/data/${index}" && mv -fT -- "$stage/data/${index}" "$target" || exit 1; echo f) || exit 1; `;
      }
      return open +
        `tar -xzf "$archive" -p --no-same-owner --strip-components=1 -C "$stage/data" ${index} || exit 1; ` +
        `if node -e ${q(sameContent)} "$stage/data" "$target"; then echo k; exit 0; fi; ` +
        // Anything already at the target (it may hold a session trace) is the provider's to replace, never ours to remove.
        `if test -e "$target" || test -L "$target"; then echo x; exit 0; fi; ` +
        `find "$stage/data" -type f -exec chmod ${mode} -- {} + || exit 1; ` +
        `mv -T -- "$stage/data" "$target" && chmod ${mode} -- "$target" || exit 1; echo d) || exit 1; `;
    });
    // paperclip-launch-batch: one staging command for small launch files.
    const script = `set -u; umask 077; unset TAR_OPTIONS; archive=$(mktemp) || exit 1; trap 'rm -f -- "$archive"' EXIT; ` +
      `base64 -d > "$archive" || exit 1; ` + steps.join("");
    if (script.length > LAUNCH_BATCH_MAX_SCRIPT_CHARS) return null;
    const result = await input.runner.execute({ command: "sh", args: ["-c", script],
      stdin: bytes.toString("base64"), bypassSession: true, timeoutMs: 30_000 });
    if (result.exitCode !== 0 || result.timedOut) throw remoteStagingFailure("runner_remote_directory_staging_failed", result);
    const receipts = result.stdout.trim().split(/\s+/);
    if (receipts.length !== entries.length || receipts.some((receipt, index) =>
      entries[index]!.kind === "file" ? receipt !== "f" : receipt !== "k" && receipt !== "d" && receipt !== "x")) {
      throw new Error("runner_remote_launch_batch_receipt_invalid");
    }
    return { kept: receipts.filter(receipt => receipt === "k").length,
      replace: entries.filter((entry, index) => receipts[index] === "x").map(({ sourcePath, targetPath, mode }) => ({ sourcePath, targetPath, mode })) };
  } finally {
    rmSync(bundleDir, { recursive: true, force: true });
  }
}

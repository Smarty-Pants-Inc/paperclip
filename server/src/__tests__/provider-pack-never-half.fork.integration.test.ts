// A pack's own list (provider-pack.json) is what later starts go by. So a pack that is not whole must not have one: whatever a
// failed unpacking or an interrupted delete leaves behind, the next start has to put the pack in again.
import { execFile, spawnSync } from "node:child_process";
import * as fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { uploadVerifiedProviderPack } from "../services/native-runtime/provider-pack-upload.js";
import { createProviderPackArchive, createProviderPackLayers } from "../../../scripts/create-provider-pack-archive.mjs";

// Real archives, a real shell, a real tar and a real rm; only the pauses between the tries are not waited out.
vi.mock("node:timers/promises", async original => {
  const real = await original<typeof import("node:timers/promises")>();
  return { ...real, setTimeout: (_ms: number, value: unknown, options?: object) => real.setTimeout(0, value, options) };
});
const exec = promisify(execFile), digest = `sha256:${"a".repeat(64)}`;
const ready = spawnSync("zstd", ["--version"]).status === 0 && String(spawnSync("tar", ["--version"]).stdout).includes("GNU tar");
const roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => fs.rm(root, { recursive: true, force: true }))); });

/** `commands`: what the sandbox runs instead of its own `tar` or `rm`; REAL is the path of the real one. */
async function sandbox(version: "v1" | "v2", commands: Record<string, string>) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "provider-never-half-")); roots.push(root);
  const pack = path.join(root, "pack"), targetPath = path.join(root, "box", "provider-pack"), bin = path.join(root, "commands");
  await fs.mkdir(path.join(pack, "bin"), { recursive: true });
  await fs.writeFile(path.join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", digest }));
  await fs.writeFile(path.join(pack, "bin", "tool"), Buffer.alloc(1024 * 1024 + 7, 7), { mode: 0o755 });
  await (version === "v1" ? createProviderPackArchive(pack) : createProviderPackLayers(pack));
  await fs.mkdir(path.dirname(targetPath), { recursive: true }); await fs.mkdir(bin);
  for (const [name, script] of Object.entries(commands)) {
    const real = (await exec("sh", ["-c", `command -v ${name}`])).stdout.trim();
    await fs.writeFile(path.join(bin, name), `#!/bin/sh\n${script.replaceAll("REAL", real)}\n`, { mode: 0o755 });
  }
  const syncIn: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => {
    for (const { files } of operations) for (const file of files) {
      await fs.mkdir(path.dirname(file.targetPath), { recursive: true }); await fs.copyFile(file.sourcePath, file.targetPath);
    }
    return { operations: operations.map(({ operationId, files }) => ({ operationId, filesTransferred: files.length, bytesTransferred: 1 })) };
  };
  const execute: CommandManagedRuntimeRunner["execute"] = async input => {
    const base = { signal: null, pid: null, startedAt: null, timedOut: false };
    try { return { ...base, exitCode: 0, ...await exec(input.command, input.args ?? [], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` } }) }; }
    catch (error) { const e = error as { code: number; stdout: string; stderr: string }; return { ...base, exitCode: e.code, stdout: e.stdout, stderr: e.stderr }; }
  };
  const upload = () => uploadVerifiedProviderPack({ root: pack, sourceDigest: digest, expectedDigest: digest, runner: { syncIn, execute }, cwd: root,
    targetPath, reuseRoots: [], verifyDirectory: () => {}, stageDirectory: async () => { throw Error("directory_was_uploaded"); }, verifyUploaded: async () => {} });
  const list = () => fs.readFile(path.join(targetPath, "provider-pack.json"), "utf8").then(() => "there", () => "gone");
  return { root, targetPath, upload, list };
}
/** tar puts everything in, the list too, and then reports that the disk was exchanged: modes and links are undone. */
const EXCHANGED = 'case " $* " in *" -xf "*) REAL "$@"; echo "tar: ./bin: Directory renamed before its status could be extracted" >&2; exit 2;; esac; exec REAL "$@"';

describe.skipIf(!ready)("a pack that is not whole has no list", () => {
  it.each(["v1", "v2"] as const)("after the last failed try (%s)", async version => {
    const box = await sandbox(version, { tar: EXCHANGED });
    await expect(box.upload()).rejects.toThrow("runner_remote_provider_archive_extract_failed");
    expect(await fs.readdir(path.join(box.targetPath, "bin"))).toEqual(["tool"]);
    expect(await box.list()).toBe("gone");
  });

  it("after a second try whose delete was ended in the middle", async () => {
    // The first try leaves the new pack with its list; the delete before the second one takes a part of it and is killed.
    const box = await sandbox("v1", { tar: EXCHANGED,
      rm: 'case " $* " in *" -rf "*"/provider-pack "*) if test -e "$3/bin/tool"; then REAL -f -- "$3/bin/tool"; exit 137; fi;; esac; exec REAL "$@"' });
    await expect(box.upload()).rejects.toThrow("stale provider pack could not be replaced");
    expect(await fs.readdir(path.join(box.targetPath, "bin"))).toEqual([]);
    expect(await box.list()).toBe("gone");
  });

  it("and a target that is a link to another pack is unlinked, that pack's list untouched", async () => {
    const box = await sandbox("v1", {}), other = path.join(box.root, "preinstalled");
    await fs.mkdir(other); await fs.writeFile(path.join(other, "provider-pack.json"), "its own"); await fs.symlink(other, box.targetPath);
    await box.upload();
    expect(await fs.readFile(path.join(other, "provider-pack.json"), "utf8")).toBe("its own");
    expect((await fs.lstat(box.targetPath)).isDirectory()).toBe(true);
    expect((await fs.readdir(box.targetPath)).sort()).toEqual(["bin", "provider-pack.json"]);
  });
});

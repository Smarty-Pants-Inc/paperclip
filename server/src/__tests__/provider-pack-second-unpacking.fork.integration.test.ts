import { execFile, spawnSync } from "node:child_process";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../middleware/logger.js";
import { PROVIDER_PACK_EXTRACTION_PAUSES_MS } from "../services/native-runtime/provider-pack-extraction-retry.fork.js";
import { uploadVerifiedProviderPack } from "../services/native-runtime/provider-pack-upload.js";
import { createProviderPackArchive, createProviderPackLayers } from "../../../scripts/create-provider-pack-archive.mjs";

// The pauses are the only thing not real here: real archives, a real shell, a real tar.
const { waited, pause } = vi.hoisted(() => ({ waited: [] as number[], pause: { during: undefined as (() => void) | undefined } }));
vi.mock("node:timers/promises", async original => {
  const real = await original<typeof import("node:timers/promises")>();
  // Node's own pause of 0 ms, so a cancelled one ends the way Node ends it.
  return { ...real, setTimeout: async (ms: number, value: unknown, options?: { signal?: AbortSignal }) => {
    waited.push(ms); pause.during?.(); return real.setTimeout(0, value, options); } };
});

const exec = promisify(execFile);
const ready = spawnSync("zstd", ["--version"]).status === 0 && String(spawnSync("tar", ["--version"]).stdout).includes("GNU tar");
const digest = `sha256:${"a".repeat(64)}`;
const FAILED = "runner_remote_provider_archive_extract_failed";
const roots: string[] = [];
afterEach(async () => { waited.length = 0; pause.during = undefined; vi.restoreAllMocks(); await Promise.all(roots.splice(0).map(root => fs.rm(root, { recursive: true, force: true }))); });

async function sandbox(version: "v1" | "v2", badTars: number, badTar = 'echo "tar: ./bin: Directory renamed before its status could be extracted" >&2; exit 2') {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "provider-second-unpacking-")); roots.push(root);
  const pack = path.join(root, "pack"), targetPath = path.join(root, "box", "provider-pack"), bin = path.join(root, "commands"), count = path.join(root, "tars");
  await fs.mkdir(path.join(pack, "bin"), { recursive: true });
  await fs.writeFile(path.join(pack, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", digest }));
  await fs.writeFile(path.join(pack, "bin", "tool"), Buffer.alloc(1024 * 1024 + 7, 7), { mode: 0o755 });
  await (version === "v1" ? createProviderPackArchive(pack) : createProviderPackLayers(pack));
  // The sandbox's old pack, and a tar that writes half of the new one and then fails, as when the disk is exchanged under it.
  await fs.mkdir(targetPath, { recursive: true }); await fs.writeFile(path.join(targetPath, "of-the-old-pack"), "old");
  await fs.mkdir(bin); await fs.writeFile(count, "");
  const real = (await exec("sh", ["-c", "command -v tar"])).stdout.trim();
  await fs.writeFile(path.join(bin, "tar"), `#!/bin/sh
case " $* " in *" -xf "*) ;; *) exec ${real} "$@" ;; esac
echo x >> ${count}
if [ "$(wc -l < ${count})" -le ${badTars} ]; then echo half > ${targetPath}/half-written; ${badTar}; fi
exec ${real} "$@"
`, { mode: 0o755 });
  const syncIn = vi.fn<NonNullable<CommandManagedRuntimeRunner["syncIn"]>>(async operations => {
    for (const { files } of operations) for (const file of files) {
      await fs.mkdir(path.dirname(file.targetPath), { recursive: true }); await fs.copyFile(file.sourcePath, file.targetPath);
    }
    return { operations: operations.map(({ operationId, files }) => ({ operationId, filesTransferred: files.length, bytesTransferred: 1 })) };
  });
  const execute = vi.fn<CommandManagedRuntimeRunner["execute"]>(async input => {
    const base = { signal: null, pid: null, startedAt: null, timedOut: false };
    try { return { ...base, exitCode: 0, ...await exec(input.command, input.args ?? [], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` } }) }; }
    catch (error) { const e = error as { code: number; stdout: string; stderr: string }; return { ...base, exitCode: e.code, stdout: e.stdout, stderr: e.stderr }; }
  });
  const verifyUploaded = vi.fn(async () => {});
  const upload = (extra: { signal?: AbortSignal; replacementLimitMs?: number } = {}) => uploadVerifiedProviderPack({ root: pack, sourceDigest: digest, expectedDigest: digest, runner: { syncIn, execute }, cwd: root,
    targetPath, reuseRoots: [], verifyDirectory: () => {}, stageDirectory: async () => { throw Error("directory_was_uploaded"); }, verifyUploaded, ...extra });
  const tars = async () => (await fs.readFile(count, "utf8")).split("\n").length - 1;
  return { root, targetPath, syncIn, execute, verifyUploaded, upload, tars };
}

describe.skipIf(!ready)("a pack that tar could not unpack while the sandbox's disk was exchanged", () => {
  it.each(["v1", "v2"] as const)("is put in again in the same run (%s): the pack is whole, and nothing of the first try or the old pack is left", async version => {
    const warn = vi.spyOn(logger, "warn");
    const box = await sandbox(version, 1);
    await box.upload();
    expect((await fs.readdir(box.targetPath)).sort()).toEqual(["bin", "provider-pack.json"]);
    expect((await fs.stat(path.join(box.targetPath, "bin/tool"))).size).toBe(1024 * 1024 + 7);
    expect(await box.tars()).toBe(2);
    expect(box.verifyUploaded).toHaveBeenCalledOnce();
    expect(waited).toEqual([PROVIDER_PACK_EXTRACTION_PAUSES_MS[0]]);
    expect((await fs.readdir(path.dirname(box.targetPath)))).toEqual(["provider-pack"]);
    expect(warn).toHaveBeenCalledOnce();
  });

  it.each(["v1", "v2"] as const)("may take as long as the caller says for the delete and for the unpacking, and two minutes otherwise (%s)", async version => {
    for (const replacementLimitMs of [undefined, 300_000]) {
      const box = await sandbox(version, 0);
      await box.upload({ replacementLimitMs });
      const limits = (words: string) => box.execute.mock.calls.filter(([order]) => order.args?.[1]?.includes(words)).map(([order]) => order.timeoutMs);
      expect([limits(`rm -rf -- '${box.targetPath}'`), limits(" -xf ")]).toEqual([[replacementLimitMs ?? 120_000], [replacementLimitMs ?? 120_000]]);
    }
  });

  it("ends the run with the same stored text after three tries", async () => {
    const box = await sandbox("v1", 9);
    await expect(box.upload()).rejects.toThrow(new Error(FAILED));
    expect(await box.tars()).toBe(3);
    expect(waited).toEqual([...PROVIDER_PACK_EXTRACTION_PAUSES_MS]);
    expect(box.verifyUploaded).not.toHaveBeenCalled();
  });

  // The command that deletes the target fails after the first unpacking has failed: the second one, or those named.
  const failingDeletes = (box: Awaited<ReturnType<typeof sandbox>>, exitCode: number, failing = [2]) => {
    const real = box.execute.getMockImplementation()!; let deletes = 0;
    box.execute.mockImplementation(async input => input.args?.[1] === `rm -rf -- '${box.targetPath}'` && failing.includes(++deletes)
      ? { exitCode, signal: null, pid: null, startedAt: null, timedOut: false, stdout: "", stderr: "rm: cannot remove 'provider-pack': Directory not empty" }
      : real(input));
    return () => deletes;
  };

  it("a delete that rm itself reports as failed after such a try counts as a failed try too, and the third one puts the pack in", async () => {
    const box = await sandbox("v1", 1), deletes = failingDeletes(box, 1);
    await box.upload();
    expect((await fs.readdir(box.targetPath)).sort()).toEqual(["bin", "provider-pack.json"]);
    expect([deletes(), await box.tars(), waited]).toEqual([3, 2, [...PROVIDER_PACK_EXTRACTION_PAUSES_MS]]);
  });

  it.each([137, 143, 255])("a delete that was killed after such a try (%i) is not followed by another", async exitCode => {
    const box = await sandbox("v1", 1), deletes = failingDeletes(box, exitCode);
    // The failure that goes out is tar's: the server takes a failed delete as final, and no later run would start by itself.
    await expect(box.upload()).rejects.toThrow(new Error(FAILED));
    expect([deletes(), await box.tars(), waited]).toEqual([2, 1, [PROVIDER_PACK_EXTRACTION_PAUSES_MS[0]]]);
  });

  it("two deletes that rm reports as failed after such a try end the run with tar's failure", async () => {
    const box = await sandbox("v1", 1), deletes = failingDeletes(box, 1, [2, 3]);
    await expect(box.upload()).rejects.toThrow(new Error(FAILED));
    expect([deletes(), await box.tars(), waited]).toEqual([3, 1, [...PROVIDER_PACK_EXTRACTION_PAUSES_MS]]);
  });

  it("logs numbers and tar's one known sentence, never the sandbox's own words", async () => {
    const warn = vi.spyOn(logger, "warn");
    const box = await sandbox("v1", 1, 'echo "tar: ./bin: Directory renamed before its status could be extracted" >&2; echo "token=made-up-value-of-the-sandbox" >&2; exit 2');
    await box.upload();
    expect(warn.mock.calls.map(call => call[0])).toEqual([{ pack: "provider-pack", attempt: 1, step: "unpack", exitCode: 2, timedOut: false, retryInMs: 3_000,
      stderrBytes: expect.any(Number), diskExchanged: 1 }]);
    expect(JSON.stringify(warn.mock.calls)).not.toContain("made-up-value");
  });

  it("the very first delete that fails ends the upload at once, as before", async () => {
    const box = await sandbox("v1", 0);
    box.execute.mockResolvedValue({ exitCode: 1, signal: null, pid: null, startedAt: null, timedOut: false, stdout: "", stderr: "" });
    await expect(box.upload()).rejects.toThrow("stale provider pack could not be replaced");
    expect(box.execute).toHaveBeenCalledOnce();
    expect(waited).toEqual([]);
  });

  it.each([["ended with another code", "exit 1"], ["was killed", "kill -9 $$"]])("is not tried again when the command %s", async (_name, badTar) => {
    const box = await sandbox("v1", 9, badTar);
    await expect(box.upload()).rejects.toThrow(FAILED);
    expect(await box.tars()).toBe(1);
    expect(waited).toEqual([]);
  });

  it.each([{ exitCode: null, timedOut: true }, { exitCode: 2, timedOut: true }, { exitCode: null, timedOut: false }])("starts nothing beside a command whose end is unknown (%o)", async answer => {
    const box = await sandbox("v1", 0), real = box.execute.getMockImplementation()!;
    box.execute.mockImplementation(async input => input.args?.[1]?.includes(" -xf ") ? { ...await real(input), ...answer } : real(input));
    await expect(box.upload()).rejects.toThrow(FAILED);
    expect(await box.tars()).toBe(1);
    expect(waited).toEqual([]);
  });

  it("stops when the run is cancelled during the pause", async () => {
    const box = await sandbox("v1", 9), stop = new AbortController(), reason = new Error("cancelled");
    pause.during = () => stop.abort(reason);
    // The run is stored as cancelled only when the reason itself comes out.
    await expect(box.upload({ signal: stop.signal })).rejects.toBe(reason);
    expect([await box.tars(), waited]).toEqual([1, [PROVIDER_PACK_EXTRACTION_PAUSES_MS[0]]]);
  });
});

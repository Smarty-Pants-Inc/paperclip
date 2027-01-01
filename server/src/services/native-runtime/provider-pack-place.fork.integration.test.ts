// Fork: what happens in the sandbox's folder when a new provider pack takes the place of the last one. Real shell, tar, mv and rm.
import { execFile, spawnSync } from "node:child_process";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { deleteLastPacksWhileOpen, layPackBeside, linkReadyPackScript } from "./provider-pack-place.fork.js";

const exec = promisify(execFile), roots: string[] = [];
const ready = process.platform === "linux" && spawnSync("mv", ["--version"]).status === 0;
afterEach(async () => { await Promise.all(roots.splice(0).map(root => fs.rm(root, { recursive: true, force: true }))); });

async function box(commands: Record<string, string> = {}) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "pack-place-")), bin = path.join(root, "commands"), home = path.join(root, "box");
  roots.push(root); await fs.mkdir(bin); await fs.mkdir(home);
  for (const [name, text] of Object.entries(commands)) await fs.writeFile(path.join(bin, name), `#!/bin/sh\n${text}\n`, { mode: 0o755 });
  const target = path.join(home, "provider-pack"), scripts: string[] = [];
  const runner = { execute: async input => {
    scripts.push(input.args?.[1] ?? "");
    const base = { signal: null, pid: null, startedAt: null, timedOut: false };
    try { return { ...base, exitCode: 0, ...await exec(input.command, input.args ?? [], { env: { ...process.env, PATH: `${bin}:${process.env.PATH}` } }) }; }
    catch (error) { const e = error as { code: number; stdout: string; stderr: string }; return { ...base, exitCode: e.code, stdout: e.stdout, stderr: e.stderr }; }
  } } as CommandManagedRuntimeRunner;
  const write = async (folder: string, name: string) => {
    await fs.mkdir(folder, { recursive: true });
    await fs.writeFile(path.join(folder, "provider-pack.json"), JSON.stringify({ digest: name }));
    await fs.writeFile(path.join(folder, `only-in-${name}`), name);
  };
  const lay = (name: string, during?: () => Promise<unknown>) => layPackBeside({ runner, cwd: home, targetPath: target, archiveBytes: 1_000,
    deleteLimitMs: 1_000, shortLimitMs: 10_000, stage: async folder => { await write(folder, name); await during?.(); return true; } });
  return { home, target, runner, scripts, write, lay, names: async () => (await fs.readdir(home)).sort(),
    now: async () => (await fs.readdir(target)).filter(name => name.startsWith("only-in-")) };
}

describe.skipIf(!ready)("the place of a provider pack", () => {
  it("takes a folder's place, then a link's, and leaves no file of the last pack in the new one", async () => {
    const b = await box();
    await b.write(b.target, "first");
    expect(await b.lay("second")).toBe(true);
    expect(await b.now()).toEqual(["only-in-second"]);
    expect(await b.lay("third")).toBe(true);
    expect(await b.now()).toEqual(["only-in-third"]);
    // Nothing waited for a delete: both packs before it are still there, whole.
    const before = (await b.names()).filter(name => name !== "provider-pack");
    expect((await Promise.all(before.map(name => fs.readdir(path.join(b.home, name))))).flat().filter(name => name.startsWith("only-in-")).sort())
      .toEqual(["only-in-first", "only-in-second", "only-in-third"]);
  });

  it("keeps the last pack when the new one can't be unpacked", async () => {
    const b = await box();
    await b.write(b.target, "first");
    await expect(layPackBeside({ runner: b.runner, cwd: b.home, targetPath: b.target, archiveBytes: 1, deleteLimitMs: 1, shortLimitMs: 10_000,
      stage: async () => { throw new Error("cut"); } })).rejects.toThrow("cut");
    expect(await b.now()).toEqual(["only-in-first"]);
  });

  it("does not let a slower start take the newer pack away, and both go on when they bring the same one", async () => {
    const b = await box();
    await b.write(b.target, "first");
    await expect(b.lay("old", () => b.lay("new"))).rejects.toThrow("runner_remote_provider_archive_extract_failed");
    expect(await b.now()).toEqual(["only-in-new"]);
    expect(await b.lay("same", () => b.lay("same"))).toBe(true);
    expect(await b.now()).toEqual(["only-in-same"]);
  });

  it("changes nothing when a switch that got no answer runs once more, also after a newer start", async () => {
    const b = await box();
    await b.write(b.target, "first");
    await b.lay("second");
    const late = b.scripts.at(-1)!, again = () => b.runner.execute({ command: "sh", args: ["-c", late] });
    expect((await again()).exitCode).toBe(0);
    expect(await b.now()).toEqual(["only-in-second"]);
    await b.lay("third");
    expect((await again()).exitCode).toBe(75);
    expect(await b.now()).toEqual(["only-in-third"]);
  });

  it("deletes the last packs first when there is no room for two", async () => {
    const b = await box({ df: `printf 'Filesystem 1024-blocks Used Available Capacity Mounted\\n/dev/x 100 99 1 99%% /\\n'` });
    await b.write(b.target, "first");
    await b.lay("second"); await b.lay("third");
    expect(await b.now()).toEqual(["only-in-third"]);
    expect(await b.names()).toEqual(["provider-pack", await fs.readlink(b.target)]);
  });

  it("takes the place although the moved folder can still be seen under its old name, also when the first try was cut there", async () => {
    // The sandbox's own mv moves the folder, and a part of it is back under the old name. The first rm is cut half way.
    const b = await box({ mv: `/usr/bin/mv "$@" || exit 1\ncase "$*" in *.old-*) mkdir -p "$3/dist"; echo ghost > "$3/dist/only-in-the-old-one.js";; esac`,
      rm: `n="$(dirname "$0")/cut"; if [ -e "$n" ]; then exec /usr/bin/rm "$@"; fi; : > "$n"; exit 1` });
    await b.write(b.target, "first");
    await expect(b.lay("second")).rejects.toThrow("runner_remote_provider_archive_extract_failed");
    const again = await b.runner.execute({ command: "sh", args: ["-c", b.scripts.at(-1)!] });
    expect(again.exitCode, again.stderr).toBe(0);
    expect([await b.now(), await fs.readlink(b.target)]).toEqual([["only-in-second"], expect.stringMatching(/^provider-pack\.v\d+-[0-9a-f]{8}$/)]);
    expect((await fs.readdir(b.target)).includes("dist")).toBe(false);
    // The last pack is whole under its other name, and the next one takes the place at once.
    expect(await fs.readdir(path.join(b.home, (await b.names()).find(name => name.includes(".old-"))!))).toContain("only-in-first");
    await b.lay("third");
    expect(await b.now()).toEqual(["only-in-third"]);
  });

  it("links a pack that lies ready and puts the last one aside", async () => {
    const b = await box(), lies = path.join(b.home, "ready");
    await b.write(b.target, "first"); await b.write(lies, "ready");
    expect((await b.runner.execute({ command: "sh", args: ["-c", linkReadyPackScript(lies, b.target)] })).exitCode).toBe(0);
    expect([await fs.readlink(b.target), await b.now()]).toEqual([lies, ["only-in-ready"]]);
  });

  const old = (age: number) => `provider-pack.v${Date.now() - age}-0123abcd`;
  it("deletes later what no longer counts, but not a pack that another start may still be unpacking", async () => {
    const b = await box(), before = old(60 * 60_000), atWork = old(60_000);
    await b.write(b.target, "first"); await b.lay("second");
    await b.write(path.join(b.home, before), "before"); await b.write(path.join(b.home, atWork), "at-work");
    const session = { close: async () => undefined };
    deleteLastPacksWhileOpen({ runner: b.runner, cwd: b.home, target: b.target }, session, 10);
    await expect.poll(b.names, { timeout: 10_000 }).toEqual(["provider-pack", atWork, await fs.readlink(b.target)].sort());
    expect(await b.now()).toEqual(["only-in-second"]);
  });

  it("waits while the disk is still coming back, and ends with the session", async () => {
    const b = await box({ stat: "echo fuseblk" });
    await b.write(b.target, "first"); await b.lay("second");
    const names = await b.names(), session = { close: async () => "closed" }, asked = b.scripts.length;
    deleteLastPacksWhileOpen({ runner: b.runner, cwd: b.home, target: b.target }, session, 60);
    await expect.poll(() => b.scripts.length, { timeout: 10_000 }).toBeGreaterThan(asked + 1);
    expect(await session.close()).toBe("closed");
    await new Promise(resolve => setTimeout(resolve, 150));
    const ended = b.scripts.length;
    await new Promise(resolve => setTimeout(resolve, 300));
    expect([b.scripts.length, await b.names()]).toEqual([ended, names]);
  });
});

// Fork: a save packs the session's folder in its sandbox first. When nobody can confirm the end of that command, or it is cut off,
// what it had made stayed there: 3.4 GB were found beside one conversation. Real files and the real command.
import { execFile } from "node:child_process";
import { mkdir, mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { afterEach, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";

const run = promisify(execFile), roots: string[] = [];
afterEach(async () => { await Promise.all(roots.splice(0).map(root => rm(root, { recursive: true, force: true }))); });

it.each(["nobody can confirm its end", "its time is over"])("leaves nothing of a package in the sandbox when %s", async how => {
  const root = await mkdtemp(join(tmpdir(), "half-made-")); roots.push(root);
  await mkdir(join(root, "runner/cache"), { recursive: true });
  for (const name of ["runner-state.json", "cache/a"]) await writeFile(join(root, "runner", name), "{}");
  let packed: string[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async ({ command, args = [] }) => {
    const packs = args[1]?.includes(" -cf ");
    // Cut off after the archive: the shell never got to its own cleanup.
    const script = packs ? args[1]!.replace(/trap "[^"]*" EXIT; /, "").replace(/; tar (?:--no-overwrite-dir -xpf|-xf) .*$/s, "") : args[1]!;
    const { stdout, stderr } = await run(command, [args[0]!, script, ...args.slice(2)]);
    if (packs) {
      packed = (await readdir(root)).filter(name => name.startsWith(".paperclip-checkpoint-"));
      if (how.startsWith("nobody")) throw new Error("Boat command result_unconfirmed, evidence=unknown (possibly ran).");
    }
    return { exitCode: packs ? null : 0, signal: null, timedOut: Boolean(packs), stdout, stderr, startedAt: new Date().toISOString(), pid: null };
  };
  await expect(syncRemoteRunnerDirectoryOut({ runner: { execute, syncOut: async () => { throw new Error("not reached"); } } as unknown as CommandManagedRuntimeRunner,
    sourcePath: join(root, "runner"), targetPath: join(root, "saved"), mode: 0o700, excludeEntries: ["cache"] })).rejects.toThrow(/result_unconfirmed|timeout/);
  expect(packed.some(name => name.endsWith(".tar")), "it had made one").toBe(true);
  expect(await readdir(root)).toEqual(["runner"]);
});

// Main-thread time per child process start, from a process with a large resident
// memory. Run it on two revisions to compare:
//
//   BALLAST_GB=2 node --import ./server/node_modules/tsx/dist/loader.mjs scripts/benchmark-sync-spawn.ts
//
// `createTarballFromDirectory` is the workspace sync call that starts tar and
// `runLocalGit` the one that starts most Git commands. The two `execFile` rows
// start the same commands in-process, as a reference; the `execFileInHelper`
// row is the form `runGit` (execution-workspaces.ts) and `git check-ref-format`
// have once they go through the helper.
import { execFile as execFileCallback } from "node:child_process";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { monitorEventLoopDelay, performance } from "node:perf_hooks";
import { promisify } from "node:util";
import { execFileInHelper } from "../packages/adapter-utils/src/exec-file-helper.js";
import { runLocalGit } from "../packages/adapter-utils/src/git-workspace-sync.js";
import { createTarballFromDirectory } from "../packages/adapter-utils/src/sandbox-managed-runtime.js";

const execFile = promisify(execFileCallback);
const ballastGb = Number(process.env.BALLAST_GB ?? 2), samples = Number(process.env.N ?? 40);
// Touched anonymous memory stands in for a server heap: the cost of a fork
// follows the resident page count, whatever holds the pages.
const ballast: Buffer[] = [];
for (let index = 0; index < ballastGb * 16; index++) {
  const block = Buffer.allocUnsafe(64 * 1024 * 1024);
  for (let offset = 0; offset < block.length; offset += 4096) block[offset] = 1;
  ballast.push(block);
}

const root = await fs.mkdtemp(path.join(os.tmpdir(), "sync-spawn-benchmark-"));
try {
  const source = path.join(root, "source");
  await fs.mkdir(path.join(source, "nested"), { recursive: true });
  for (let index = 0; index < 20; index++) await fs.writeFile(path.join(source, "nested", `file-${index}.txt`), `${index}\n`.repeat(200));
  await execFile("git", ["-C", source, "init", "-q"]);

  const measure = async (name: string, run: () => Promise<unknown>) => {
    // Event-loop active time is the main thread's busy time: a blocking fork
    // counts, waiting for the child does not. The first call is reported apart:
    // it is the one that starts a helper process, where there is one.
    const cold = performance.eventLoopUtilization();
    await run();
    const firstCallBusyMs = performance.eventLoopUtilization(cold).active;
    const before = performance.eventLoopUtilization();
    const stalls = monitorEventLoopDelay({ resolution: 1 });
    stalls.enable();
    for (let sample = 0; sample < samples; sample++) await run();
    stalls.disable();
    const busyMs = performance.eventLoopUtilization(before).active / samples;
    return { name, firstCallBusyMs: Number(firstCallBusyMs.toFixed(2)), mainThreadBusyMsPerCall: Number(busyMs.toFixed(2)),
      longestStallMs: Number((stalls.max / 1e6).toFixed(2)) };
  };
  const rows = [
    await measure("createTarballFromDirectory", () => createTarballFromDirectory({ localDir: source, archivePath: path.join(root, "archive.tar"), exclude: [".git"] })),
    await measure("runLocalGit rev-parse", () => runLocalGit(source, ["rev-parse", "--is-inside-work-tree"], { timeout: 10_000, maxBuffer: 16 * 1024 })),
    await measure("execFileInHelper git rev-parse, cwd only (runGit form)", () => execFileInHelper("git", ["-C", source, "rev-parse", "--is-inside-work-tree"], { cwd: source })),
    await measure("execFile tar -cf (in-process reference)", () => execFile("tar", ["-cf", path.join(root, "reference.tar"), "-C", source, "--exclude", ".git", "nested"])),
    await measure("execFile git rev-parse (in-process reference)", () => execFile("git", ["-C", source, "rev-parse", "--is-inside-work-tree"])),
  ];
  console.log(JSON.stringify({ node: process.version, residentGb: Number((process.memoryUsage().rss / 2 ** 30).toFixed(2)), ballastBlocks: ballast.length, samples, rows }, null, 2));
} finally {
  await fs.rm(root, { recursive: true, force: true });
}

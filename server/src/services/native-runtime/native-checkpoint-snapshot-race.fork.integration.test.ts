import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { cp, mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { syncRemoteRunnerDirectoryOut } from "./native-session-executor.js";

const STATE_PADDING_BYTES = 64 * 1024;

function runnerStateBytes(revision: string): string {
  const prefix = `{"schema":"paperclip.test.runner-state.v1","revision":"${revision}","padding":"`;
  const suffix = '"}\n';
  return prefix + "x".repeat(STATE_PADDING_BYTES - Buffer.byteLength(prefix) - Buffer.byteLength(suffix)) + suffix;
}

function shellQuote(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}

function localRunner(options: {
  env?: NodeJS.ProcessEnv;
  fileSizeLimitBlocks?: number;
} = {}): CommandManagedRuntimeRunner & { commands: string[] } {
  const commands: string[] = [];
  const execute: CommandManagedRuntimeRunner["execute"] = async ({ command, args = [], cwd, env, stdin, timeoutMs }) => {
    commands.push(args.join(" "));
    const launch = options.fileSizeLimitBlocks === undefined
      ? { command, args }
      : {
          command: "sh",
          args: ["-c", `ulimit -c 0; ulimit -f ${options.fileSizeLimitBlocks}; exec "$@"`, "sh", command, ...args],
        };
    const child = spawn(launch.command, launch.args, {
      cwd,
      env: { ...process.env, ...env, ...options.env },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let timedOut = false;
    child.stdout.setEncoding("utf8").on("data", (chunk: string) => { stdout += chunk; });
    child.stderr.setEncoding("utf8").on("data", (chunk: string) => { stderr += chunk; });
    child.stdin.on("error", () => undefined);
    child.stdin.end(stdin);
    const startedAt = new Date().toISOString();
    const timer = setTimeout(() => {
      timedOut = true;
      child.kill("SIGKILL");
    }, Math.min(timeoutMs ?? 30_000, 30_000));
    try {
      return await new Promise<Awaited<ReturnType<CommandManagedRuntimeRunner["execute"]>>>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut, startedAt, pid: child.pid ?? null }));
      });
    } finally {
      clearTimeout(timer);
    }
  };
  const syncOut: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        const excluded = (file.exclude ?? []).map(pattern => pattern.replace(/^\.\//, ""));
        const filter = (source: string) => {
          const entry = relative(file.sourcePath, source).replaceAll("\\", "/");
          if (!entry) return true;
          return !excluded.some(pattern =>
            entry === pattern || entry.startsWith(`${pattern}/`) || entry.endsWith(`/${pattern}`) || entry.includes(`/${pattern}/`));
        };
        await mkdir(dirname(file.targetPath), { recursive: true });
        await cp(file.sourcePath, file.targetPath, {
          recursive: file.kind === "directory",
          verbatimSymlinks: true,
          filter: file.exclude ? filter : undefined,
        });
        if (file.kind === "file") bytesTransferred += (await stat(file.targetPath)).size;
      }
      results.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: results };
  };
  return { execute, syncOut, commands };
}

async function writeSource(root: string, runnerState: string, extraFiles: Record<string, string> = {}) {
  const source = join(root, "sessions", "session", "runner");
  await mkdir(source, { recursive: true });
  await writeFile(join(source, "runner-state.json"), runnerState);
  await writeFile(join(source, "notes.txt"), "kept alongside the state\n");
  for (const [path, content] of Object.entries(extraFiles)) {
    const target = join(source, path);
    await mkdir(dirname(target), { recursive: true });
    await writeFile(target, content);
  }
  return source;
}

async function treeContents(root: string): Promise<Record<string, string>> {
  const files = await readdir(root, { recursive: true, withFileTypes: true });
  const contents: Record<string, string> = {};
  for (const file of files) {
    if (!file.isFile()) continue;
    const path = join(file.parentPath, file.name);
    contents[relative(root, path).replaceAll("\\", "/")] = await readFile(path, "utf8");
  }
  return contents;
}

const temporaryRoots: string[] = [];
afterEach(async () => {
  await Promise.all(temporaryRoots.splice(0).map(root => rm(root, { recursive: true, force: true })));
});

describe("remote checkpoint snapshot race", () => {
  it("retries a state file rewritten during tar and saves a consistent conversation", async () => {
    const root = await mkdtemp(join(tmpdir(), "checkpoint-snapshot-race-"));
    temporaryRoots.push(root);
    const before = runnerStateBytes("before");
    const after = runnerStateBytes("after1");
    expect(Buffer.byteLength(after)).toBe(Buffer.byteLength(before));
    const source = await writeSource(root, before);
    const target = join(root, "backup", "runner");
    const replacement = join(root, "replacement.json");
    await writeFile(replacement, after);

    const startFifo = join(root, "start.fifo");
    const doneFifo = join(root, "done.fifo");
    execFileSync("mkfifo", [startFifo, doneFifo]);
    const hook = join(root, "checkpoint-hook.sh");
    await writeFile(hook,
      "#!/bin/sh\nset -eu\n" +
      `if mkdir ${shellQuote(join(root, "triggered"))} 2>/dev/null; then\n` +
      `  exec 3>${shellQuote(startFifo)}\n` +
      "  printf x >&3\n" +
      "  exec 3>&-\n" +
      `  exec 4<${shellQuote(doneFifo)}\n` +
      "  IFS= read -r _ <&4 || true\n" +
      "  exec 4<&-\n" +
      "fi\n",
      { mode: 0o700 });

    const writerScript =
      "const fs=require('node:fs');" +
      "const [start,done,state,replacement]=process.argv.slice(1);" +
      "const one=Buffer.alloc(1);" +
      "const startFd=fs.openSync(start,'r');fs.readSync(startFd,one,0,1,null);fs.closeSync(startFd);" +
      "const bytes=fs.readFileSync(replacement);" +
      "const stateFd=fs.openSync(state,'w');fs.writeSync(stateFd,bytes);fs.closeSync(stateFd);" +
      "const doneFd=fs.openSync(done,'w');fs.writeSync(doneFd,Buffer.from('x'));fs.closeSync(doneFd);";
    const writer: ChildProcess = spawn(process.execPath,
      ["-e", writerScript, startFifo, doneFifo, join(source, "runner-state.json"), replacement],
      { stdio: ["ignore", "ignore", "pipe"] });
    let writerStderr = "";
    writer.stderr!.setEncoding("utf8").on("data", (chunk: string) => { writerStderr += chunk; });
    const writerExit = new Promise<number | null>((resolve, reject) => {
      writer.once("error", reject);
      writer.once("close", code => resolve(code));
    });

    try {
      const runner = localRunner({
        env: { TAR_OPTIONS: `--checkpoint=1 --checkpoint-action=exec=${hook}` },
      });
      await syncRemoteRunnerDirectoryOut({
        runner,
        sourcePath: source,
        targetPath: target,
        mode: 0o700,
        excludeEntries: ["tmp"],
      });
      expect(await writerExit, writerStderr).toBe(0);
      expect(await treeContents(target)).toEqual({
        "runner-state.json": after,
        "notes.txt": "kept alongside the state\n",
      });
      expect(runner.commands.filter(command => command.includes(" -cf ")).length).toBeGreaterThan(1);
      expect(await readdir(dirname(source))).toEqual(["runner"]);
    } finally {
      if (writer.exitCode === null && writer.signalCode === null) writer.kill("SIGKILL");
      await writerExit.catch(() => undefined);
    }
  }, 60_000);

  it("never saves a state file that changed while the rest of the source was archived on a retry", async () => {
    const root = await mkdtemp(join(tmpdir(), "checkpoint-snapshot-sibling-race-"));
    temporaryRoots.push(root);
    const before = runnerStateBytes("before");
    const first = runnerStateBytes("after1");
    const second = runnerStateBytes("after2");
    const source = await writeSource(root, before, { "history.log": "h".repeat(96 * 1024) });
    const target = join(root, "backup", "runner");
    await writeFile(join(root, "first.json"), first);
    await writeFile(join(root, "second.json"), second);
    const state = join(source, "runner-state.json");
    // tar runs this hook at its checkpoints and waits for it. The first rewrite lands while the first try reads the
    // state file; the second lands only once a retry has taken its copy of the state file, i.e. while that retry
    // archives the files beside it. Each rewrite happens once (mkdir is the one-shot latch).
    const hook = join(root, "checkpoint-hook.sh");
    await writeFile(hook,
      "#!/bin/sh\nset -eu\n" +
      `if mkdir ${shellQuote(join(root, "rewrite-1"))} 2>/dev/null; then cat ${shellQuote(join(root, "first.json"))} > ${shellQuote(state)}; exit 0; fi\n` +
      `for copy in ${shellQuote(dirname(source))}/.paperclip-checkpoint-*.runner-state.json; do\n` +
      `  [ -f "$copy" ] || continue\n` +
      `  if mkdir ${shellQuote(join(root, "rewrite-2"))} 2>/dev/null; then cat ${shellQuote(join(root, "second.json"))} > ${shellQuote(state)}; fi\n` +
      "done\n",
      { mode: 0o700 });
    const runner = localRunner({ env: { TAR_OPTIONS: `--checkpoint=1 --checkpoint-action=exec=${hook}` } });
    await syncRemoteRunnerDirectoryOut({ runner, sourcePath: source, targetPath: target, mode: 0o700, excludeEntries: ["tmp"] });
    // Both rewrites happened, and what was saved is the state file as it stands after them, with the files beside it.
    expect((await readdir(root)).filter(name => name.startsWith("rewrite-")).sort()).toEqual(["rewrite-1", "rewrite-2"]);
    expect(await readFile(state, "utf8")).toBe(second);
    const saved = await treeContents(target);
    expect(saved["runner-state.json"]).toBe(second);
    expect(saved["history.log"]).toBe("h".repeat(96 * 1024));
    expect(runner.commands.filter(command => command.includes(" -cf ")).length).toBe(3);
    expect(await readdir(dirname(source))).toEqual(["runner"]);
  }, 60_000);

  it("snapshots an untouched source on the first try with the same bytes", async () => {
    const root = await mkdtemp(join(tmpdir(), "checkpoint-snapshot-untouched-"));
    temporaryRoots.push(root);
    const state = runnerStateBytes("before");
    const source = await writeSource(root, state);
    const target = join(root, "backup", "runner");
    const runner = localRunner();
    await syncRemoteRunnerDirectoryOut({
      runner,
      sourcePath: source,
      targetPath: target,
      mode: 0o700,
      excludeEntries: ["tmp"],
    });
    expect(await treeContents(target)).toEqual({
      "runner-state.json": state,
      "notes.txt": "kept alongside the state\n",
    });
    expect(runner.commands.filter(command => command.includes(" -cf ")).length).toBe(1);
    expect(await readdir(dirname(source))).toEqual(["runner"]);
  }, 60_000);

  it("keeps the disk-full fallback branch", async () => {
    const root = await mkdtemp(join(tmpdir(), "checkpoint-snapshot-disk-full-"));
    temporaryRoots.push(root);
    const state = runnerStateBytes("before");
    const source = await writeSource(root, state, {
      "kept/large.bin": "k".repeat(64 * 1024),
      "tmp/excluded.bin": "excluded\n",
    });
    const target = join(root, "backup", "runner");
    const runner = localRunner({ fileSizeLimitBlocks: 16 });
    await syncRemoteRunnerDirectoryOut({
      runner,
      sourcePath: source,
      targetPath: target,
      mode: 0o700,
      excludeEntries: ["tmp"],
    });
    const saved = await treeContents(target);
    expect(saved["runner-state.json"]).toBe(state);
    expect(saved["notes.txt"]).toBe("kept alongside the state\n");
    expect(saved["kept/large.bin"]).toBe("k".repeat(64 * 1024));
    expect(saved["tmp/excluded.bin"]).toBeUndefined();
    expect(await readFile(join(source, "tmp", "excluded.bin"), "utf8")).toBe("excluded\n");
    expect(runner.commands.filter(command => command.includes(" -cf ")).length).toBe(1);
    expect(await readdir(dirname(source))).toEqual(["runner"]);
  }, 60_000);
});

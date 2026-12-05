import { execFile as execFileCallback, spawn } from "node:child_process";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, expect, it, vi } from "vitest";
import { execFileInHelper } from "./exec-file-helper.js";
import { runLocalGit } from "./git-workspace-sync.js";
import { createTarballFromDirectory } from "./sandbox-managed-runtime.js";

const execFile = promisify(execFileCallback);
const roots: string[] = [];
const temporaryDirectory = async () => {
  const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-exec-file-helper-")));
  roots.push(root);
  return root;
};
afterEach(async () => { for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true }); });

const outcome = async (run: () => Promise<{ stdout: string; stderr: string }>) => {
  try { return { result: await run() }; } catch (error) {
    const failure = error as Error;
    return { error: { type: failure.constructor.name, message: failure.message, fields: { ...failure } } };
  }
};

it("starts the command from the helper process, not from this process", async () => {
  const direct = await execFile("sh", ["-c", "echo $PPID"]);
  const first = await execFileInHelper("sh", ["-c", "echo $PPID"]);
  const second = await execFileInHelper("sh", ["-c", "echo $PPID"]);
  expect(Number(direct.stdout)).toBe(process.pid);
  expect(Number(first.stdout)).not.toBe(process.pid);
  // One long-lived helper serves every command.
  expect(second.stdout).toBe(first.stdout);
  const helperParent = await execFile("ps", ["-o", "ppid=", "-p", first.stdout.trim()]);
  expect(Number(helperParent.stdout)).toBe(process.pid);
});

it.each([
  ["output on both streams", "sh", ["-c", "printf out; printf err >&2"], {}],
  ["a failing exit code", "sh", ["-c", "printf out; printf err >&2; exit 3"], {}],
  ["a missing program", "paperclip-no-such-program", ["x"], {}],
  ["a timeout", "sh", ["-c", "sleep 5"], { timeout: 100 }],
  ["output over the limit", "sh", ["-c", "head -c 4096 /dev/zero | tr '\\0' x"], { maxBuffer: 16 }],
] as const)("returns what an in-process execFile returns for %s", async (_name, file, args, options) => {
  const expected = await outcome(() => execFile(file, [...args], options));
  const actual = await outcome(() => execFileInHelper(file, args, options));
  expect(actual).toEqual(expected);
});

// The Git call sites that go through the helper, each beside the in-process
// form it had before. `update-ref --stdin` is not one of them: it writes to
// Git's stdin in two steps and decides the second from Git's output while Git
// holds the ref lock, which a helper that answers once at the end cannot do.
type GitOptions = { timeout?: number; maxBuffer?: number; env?: NodeJS.ProcessEnv };
type GitCase = { directory: string; args: string[]; options?: GitOptions };
const routedGitShapes = {
  // packages/adapter-utils/src/git-workspace-sync.ts, runLocalGit
  runLocalGit: {
    routed: (input: GitCase) => runLocalGit(input.directory, input.args, input.options),
    before: (input: GitCase) => new Promise<{ stdout: string; stderr: string }>((resolve, reject) => {
      execFileCallback("git", ["-C", input.directory, ...input.args], {
        timeout: input.options?.timeout ?? 15_000,
        maxBuffer: input.options?.maxBuffer ?? 1024 * 128,
        env: input.options?.env ?? process.env,
      }, (error, stdout, stderr) => {
        if (error) reject(Object.assign(error, { stdout: stdout ?? "", stderr: stderr ?? "" }));
        else resolve({ stdout: stdout ?? "", stderr: stderr ?? "" });
      });
    }),
  },
  // server/src/services/execution-workspaces.ts, runGit: working directory only, default limits.
  runGit: {
    routed: (input: GitCase) => execFileInHelper("git", ["-C", input.directory, ...input.args], { cwd: input.directory }),
    before: (input: GitCase) => execFile("git", ["-C", input.directory, ...input.args], { cwd: input.directory }),
  },
  // packages/adapter-utils/src/sandbox-managed-runtime.ts, `git check-ref-format`: no options at all.
  checkRefFormat: {
    routed: (input: GitCase) => execFileInHelper("git", input.args),
    before: (input: GitCase) => execFile("git", input.args),
  },
} as const;

const gitRepository = async () => {
  const root = await temporaryDirectory();
  const repository = path.join(root, "repository"), emptyPath = path.join(root, "empty-path");
  await execFile("mkdir", [repository, emptyPath]);
  const git = (...args: string[]) => execFile("git", ["-C", repository, "-c", "user.name=Test", "-c", "user.email=test@example.test", ...args]);
  await git("init", "--quiet", "--initial-branch=main");
  await writeFile(path.join(repository, "a.txt"), "a\n");
  await git("add", "."); await git("commit", "--quiet", "-m", "first");
  const first = (await git("rev-parse", "HEAD")).stdout.trim();
  await writeFile(path.join(repository, "a.txt"), "b\n");
  await git("commit", "--quiet", "-am", "second");
  return { root, repository, emptyPath, first, second: (await git("rev-parse", "HEAD")).stdout.trim() };
};
const bigOutput = ["-c", "alias.big=!head -c 1100000 /dev/zero | tr '\\0' x", "big"];

it.each([
  ["runLocalGit", "success", (r) => ({ directory: r.repository, args: ["rev-parse", "HEAD"] })],
  ["runLocalGit", "a failing exit code", (r) => ({ directory: r.repository, args: ["rev-parse", "--verify", "refs/heads/none"] })],
  ["runLocalGit", "a missing program", (r) => ({ directory: r.repository, args: ["rev-parse", "HEAD"], options: { env: { PATH: r.emptyPath } } })],
  ["runLocalGit", "a timeout", (r) => ({ directory: r.repository, args: ["-c", "alias.wait=!sleep 2", "wait"], options: { timeout: 150 } })],
  ["runLocalGit", "output over the limit", (r) => ({ directory: r.repository, args: ["rev-parse", "HEAD"], options: { maxBuffer: 16 } })],
  ["runLocalGit", "output over the default limit", (r) => ({ directory: r.repository, args: bigOutput })],
  ["runGit", "success", (r) => ({ directory: r.repository, args: ["rev-parse", "--show-toplevel"] })],
  ["runGit", "a failing exit code", (r) => ({ directory: r.repository, args: ["merge-base", "--is-ancestor", r.second, r.first] })],
  ["runGit", "a missing working directory", (r) => ({ directory: path.join(r.root, "missing"), args: ["rev-parse", "HEAD"] })],
  ["runGit", "output over the default limit", (r) => ({ directory: r.repository, args: bigOutput })],
  ["checkRefFormat", "success", () => ({ directory: "", args: ["check-ref-format", "--branch", "feature/a"] })],
  ["checkRefFormat", "a failing exit code", () => ({ directory: "", args: ["check-ref-format", "--branch", "a..b"] })],
] as Array<[keyof typeof routedGitShapes, string, (r: Awaited<ReturnType<typeof gitRepository>>) => GitCase]>)(
  "%s through the helper returns what its in-process form returned for %s", async (shape, name, build) => {
    const input = build(await gitRepository());
    const expected = await outcome(() => routedGitShapes[shape].before(input));
    const actual = await outcome(() => routedGitShapes[shape].routed(input));
    expect(actual).toEqual(expected);
    // Each case is the kind it is named for, not two equal surprises.
    const fields = (expected.error?.fields ?? {}) as Record<string, unknown>;
    if (name === "success") expect(expected.result?.stdout).not.toBe("");
    else if (name === "a failing exit code") expect(typeof fields.code === "number" && fields.code > 0).toBe(true);
    else if (name === "a timeout") expect(fields).toMatchObject({ killed: true, signal: "SIGTERM" });
    else if (name.startsWith("output over")) expect(fields.code).toBe("ERR_CHILD_PROCESS_STDIO_MAXBUFFER");
    else expect(fields.code).toBe("ENOENT");
  }, 30_000);

it("returns what an in-process execFile returns when no git is on PATH and no environment is given", async () => {
  // The check-ref-format shape inherits the caller's environment.
  const { emptyPath } = await gitRepository();
  const previousPath = process.env.PATH;
  const input = { directory: "", args: ["check-ref-format", "--branch", "feature/a"] };
  // Start the helper first: a missing PATH must fail the command, not the helper.
  await execFileInHelper("true", []);
  process.env.PATH = emptyPath;
  let expected, actual;
  try {
    expected = await outcome(() => routedGitShapes.checkRefFormat.before(input));
    actual = await outcome(() => routedGitShapes.checkRefFormat.routed(input));
  } finally { process.env.PATH = previousPath; }
  expect(actual).toEqual(expected);
  expect(expected.error?.fields).toMatchObject({ code: "ENOENT" });
}, 30_000);

it("starts runLocalGit's git from the helper process", async () => {
  const { repository } = await gitRepository();
  const helperPid = (await execFileInHelper("sh", ["-c", "echo $PPID"])).stdout.trim();
  // The alias runs under git, so its parent's parent is whoever started git.
  const startedBy = (await runLocalGit(repository, ["-c", "alias.parent=!ps -o ppid= -p $PPID #", "parent"])).stdout.trim();
  expect(Number(startedBy)).not.toBe(process.pid);
  expect(startedBy).toBe(helperPid);
}, 30_000);

it("runs the command in the caller's working directory and environment", async () => {
  const root = await temporaryDirectory();
  const marker = "PAPERCLIP_EXEC_FILE_HELPER_TEST";
  process.env[marker] = "inherited";
  try {
    expect((await execFileInHelper("sh", ["-c", `pwd; printf %s "$${marker}"`], { cwd: root })).stdout).toBe(`${root}\ninherited`);
    expect((await execFileInHelper("sh", ["-c", `printf %s "$${marker}"`], { env: { PATH: process.env.PATH, [marker]: "given" } })).stdout).toBe("given");
    expect((await execFileInHelper("pwd", [])).stdout.trim()).toBe(await realpath(process.cwd()));
    // The helper's own channel variables must not reach a command.
    expect((await execFileInHelper("sh", ["-c", "printf %s \"${NODE_CHANNEL_FD-unset}\""])).stdout).toBe(process.env.NODE_CHANNEL_FD ?? "unset");
  } finally { delete process.env[marker]; }
});

it("starts the workspace tar from the helper and builds the same archive", async () => {
  const root = await temporaryDirectory();
  const source = path.join(root, "source");
  await execFile("mkdir", ["-p", path.join(source, "nested")]);
  await writeFile(path.join(source, "a.txt"), "a\n");
  await writeFile(path.join(source, "nested", "b.txt"), "b\n");
  await writeFile(path.join(source, "._skipped"), "resource fork\n");
  const archivePath = path.join(root, "archive.tar");
  // A tar on PATH that records which process started it, then runs the real one.
  const realTar = (await execFile("sh", ["-c", "command -v tar"])).stdout.trim();
  const shims = path.join(root, "shims"), startedBy = path.join(root, "started-by");
  await execFile("mkdir", [shims]);
  await writeFile(path.join(shims, "tar"), `#!/bin/sh\necho $PPID > ${startedBy}\nexec ${realTar} "$@"\n`, { mode: 0o755 });
  const previousPath = process.env.PATH;
  process.env.PATH = `${shims}${path.delimiter}${previousPath}`;
  try { await createTarballFromDirectory({ localDir: source, archivePath }); } finally { process.env.PATH = previousPath; }
  expect(Number(await readFile(startedBy, "utf8"))).not.toBe(process.pid);
  const listed = (await execFile("tar", ["-tf", archivePath])).stdout.split("\n").filter(Boolean).sort();
  expect(listed).toEqual(["a.txt", "nested/", "nested/b.txt"]);
  const extracted = path.join(root, "extracted");
  await execFile("mkdir", [extracted]);
  await execFile("tar", ["-xf", archivePath, "-C", extracted]);
  expect(await readFile(path.join(extracted, "nested", "b.txt"), "utf8")).toBe("b\n");
  await expect(createTarballFromDirectory({ localDir: path.join(root, "missing"), archivePath })).rejects.toMatchObject({ code: "ENOENT" });
});

const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
const gone = async (pid: number) => {
  for (let attempt = 0; attempt < 100 && alive(pid); attempt++) await new Promise((resolve) => setTimeout(resolve, 50));
  return !alive(pid);
};

it("uses the same helper when the module is loaded a second time", async () => {
  const first = (await execFileInHelper("sh", ["-c", "echo $PPID"])).stdout;
  vi.resetModules();
  const reloaded = await import("./exec-file-helper.js");
  expect(reloaded.execFileInHelper).not.toBe(execFileInHelper);
  expect((await reloaded.execFileInHelper("sh", ["-c", "echo $PPID"])).stdout).toBe(first);
});

it("fails the commands in flight when the helper dies, and does not run them again", async () => {
  const root = await temporaryDirectory();
  const helperPid = Number((await execFileInHelper("sh", ["-c", "echo $PPID"])).stdout);
  const marker = path.join(root, "runs");
  const inFlight = execFileInHelper("sh", ["-c", `echo run >> ${marker}; sleep 5`]);
  const settled = inFlight.then(() => "resolved", (error: Error) => error.message);
  while (!(await readFile(marker, "utf8").catch(() => ""))) await new Promise((resolve) => setTimeout(resolve, 20));
  process.kill(helperPid, "SIGKILL");
  expect(await settled).toMatch(/^Child process helper stopped before the command finished/);
  // The next command gets a new helper; the failed one was started once only.
  const nextHelperPid = Number((await execFileInHelper("sh", ["-c", "echo $PPID"])).stdout);
  expect(nextHelperPid).not.toBe(helperPid);
  expect(nextHelperPid).not.toBe(process.pid);
  expect(await readFile(marker, "utf8")).toBe("run\n");
});

// A shell that starts a sleep and waits for it: a child of the helper with a
// child of its own, as git and tar have. It records both pids.
const shellWithChild = (pidFile: string) => `sleep 30 & echo $$ $! > ${pidFile}.part; mv ${pidFile}.part ${pidFile}; wait`;
const recordedPids = async (pidFile: string) => {
  let recorded = "";
  while (!(recorded = await readFile(pidFile, "utf8").catch(() => ""))) await new Promise((resolve) => setTimeout(resolve, 20));
  return recorded.trim().split(" ").map(Number);
};

it("leaves nothing running of a command when the helper is killed, before the command fails", async () => {
  const root = await temporaryDirectory();
  const helperPid = Number((await execFileInHelper("sh", ["-c", "echo $PPID"])).stdout);
  const pidFile = path.join(root, "pids");
  let pids: number[] = [];
  let aliveAtFailure: boolean[] | null = null;
  // The rejection handler runs as the failure is handed to the caller.
  const settled = execFileInHelper("sh", ["-c", shellWithChild(pidFile)]).then(() => "resolved", (error: Error) => {
    aliveAtFailure = pids.map(alive);
    return error.message;
  });
  pids = await recordedPids(pidFile);
  expect(pids).toHaveLength(2);
  expect(pids.map(alive)).toEqual([true, true]);
  // SIGKILL: the helper gets no chance to stop anything itself.
  process.kill(helperPid, "SIGKILL");
  expect(await settled).toBe("Child process helper stopped before the command finished (disconnected)");
  expect(aliveAtFailure).toEqual([false, false]);
  expect(alive(helperPid)).toBe(false);
  // The next command gets a new helper, and that one is not touched.
  expect((await execFileInHelper("sh", ["-c", "printf ok"])).stdout).toBe("ok");
}, 30_000);

it("leaves nothing running of a command when the calling process is killed", async () => {
  const root = await temporaryDirectory();
  const pidFile = path.join(root, "pids");
  const script = `import { execFileInHelper } from ${JSON.stringify(new URL("./exec-file-helper.ts", import.meta.url).href)};
    console.log((await execFileInHelper("sh", ["-c", "echo $PPID"])).stdout.trim());
    await execFileInHelper("sh", ["-c", ${JSON.stringify(shellWithChild(pidFile))}]);`;
  const caller = spawn(process.execPath, ["--import", "tsx", "--input-type=module", "-e", script],
    { cwd: path.dirname(new URL(import.meta.url).pathname), stdio: ["ignore", "pipe", "inherit"] });
  try {
    let output = "";
    caller.stdout.on("data", (chunk) => { output += chunk; });
    const pids = await recordedPids(pidFile);
    const helperPid = Number(output);
    expect(helperPid).toBeGreaterThan(0);
    expect([helperPid, ...pids].map(alive)).toEqual([true, true, true]);
    // Only the caller is killed: the helper and its commands get no signal.
    caller.kill("SIGKILL");
    expect(await gone(helperPid)).toBe(true);
    expect(await Promise.all(pids.map(gone))).toEqual([true, true]);
  } finally { caller.kill("SIGKILL"); }
}, 60_000);

it("keeps a process alive only while a command is in flight, and leaves with it", async () => {
  const script = `import { execFileInHelper } from ${JSON.stringify(new URL("./exec-file-helper.ts", import.meta.url).href)};
    console.log((await execFileInHelper("sh", ["-c", "sleep 0.3; echo $PPID"])).stdout.trim());`;
  const started = Date.now();
  const { stdout } = await execFile(process.execPath, ["--import", "tsx", "--input-type=module", "-e", script],
    { cwd: path.dirname(new URL(import.meta.url).pathname), timeout: 30_000 });
  const helperPid = Number(stdout);
  expect(helperPid).toBeGreaterThan(0);
  expect(Date.now() - started).toBeLessThan(30_000);
  expect(await gone(helperPid)).toBe(true);
});

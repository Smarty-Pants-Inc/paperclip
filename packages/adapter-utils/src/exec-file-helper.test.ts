import { execFile as execFileCallback } from "node:child_process";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterEach, expect, it, vi } from "vitest";
import { execFileInHelper } from "./exec-file-helper.js";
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

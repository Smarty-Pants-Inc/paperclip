import { promisify } from "node:util";
import { beforeEach, expect, it, vi } from "vitest";

type Spawn = typeof import("node:child_process").spawn;
const state = vi.hoisted(() => ({ helperStarts: 0, start: null as null | ((spawn: Spawn, ...args: Parameters<Spawn>) => ReturnType<Spawn>) }));
vi.mock("node:child_process", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:child_process")>();
  return { ...actual, spawn: (...args: Parameters<Spawn>) => { state.helperStarts++; return state.start!(actual.spawn, ...args); } };
});

// The helper state is one per process, so each case starts from a process that never tried.
beforeEach(() => { state.helperStarts = 0; delete (globalThis as Record<symbol, unknown>)[Symbol.for("paperclip.execFileHelper")]; vi.resetModules(); });

it.each([
  ["the start throws", () => { throw Object.assign(new Error("spawn EAGAIN"), { code: "EAGAIN" }); }],
  ["the program is missing", (spawn: Spawn, _file: string, args: readonly string[], options: object) => spawn("/paperclip-no-such-node", args, options)],
  ["the helper exits before it is ready", (spawn: Spawn, file: string, _args: readonly string[], options: object) => spawn(file, ["-e", "process.exit(3)"], options)],
] as const)("runs every command in-process, as before, when %s", async (_name, start) => {
  state.start = start as typeof state.start;
  const { execFileInHelper } = await import("./exec-file-helper.js");
  // Two commands wait on the same start; each runs once, in this process.
  const [first, second] = await Promise.all([
    execFileInHelper("sh", ["-c", "echo $PPID"]),
    execFileInHelper("sh", ["-c", "echo $PPID"]),
  ]);
  expect([first.stdout.trim(), second.stdout.trim()]).toEqual([String(process.pid), String(process.pid)]);
  await expect(execFileInHelper("sh", ["-c", "printf err >&2; exit 4"])).rejects.toMatchObject({ code: 4, stdout: "", stderr: "err" });
  // One failed start is enough: later commands do not try again.
  expect(state.helperStarts).toBe(1);
});

const alive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
const outcome = async (run: () => Promise<{ stdout: string; stderr: string }>) => {
  try { return { result: await run() }; } catch (error) {
    const failure = error as Error;
    return { error: { type: failure.constructor.name, message: failure.message, fields: { ...failure } } };
  }
};

it("stops a helper that never reports ready and runs the commands it held in-process, within the bound", async () => {
  // A helper that starts, keeps its channel open and never says it is ready.
  let hungPid = 0;
  state.start = ((spawn: Spawn, file: string, _args: readonly string[], options: object) => {
    const hung = spawn(file, ["-e", "process.on('message', () => {}); setInterval(() => {}, 1000);"], options);
    hungPid = hung.pid!;
    return hung;
  }) as typeof state.start;
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  try {
    const { execFile: execFileCallback } = await import("node:child_process");
    const execFile = promisify(execFileCallback);
    const { execFileInHelper, HELPER_READY_BOUND_MS } = await import("./exec-file-helper.js");
    expect(HELPER_READY_BOUND_MS).toBe(5_000);
    const failing = ["-c", "printf out; printf err >&2; exit 3"] as const;
    const started = Date.now();
    const [first, second, third] = await Promise.all([
      outcome(() => execFileInHelper("sh", ["-c", "echo $PPID"])),
      outcome(() => execFileInHelper("sh", failing)),
      // Held too, though it arrives later in the wait.
      new Promise((resolve) => setTimeout(resolve, 1_000)).then(() => outcome(() => execFileInHelper("sh", ["-c", "echo $PPID"]))),
    ]);
    const waited = Date.now() - started;
    // The wait ends at the bound, counted from the helper's start: not before, and not long after.
    expect(waited).toBeGreaterThanOrEqual(HELPER_READY_BOUND_MS - 100);
    expect(waited).toBeLessThan(HELPER_READY_BOUND_MS + 2_500);
    // Each held command ran once, in this process, with the result an in-process execFile gives.
    expect(first).toEqual({ result: { stdout: `${process.pid}\n`, stderr: "" } });
    expect(third).toEqual(first);
    expect(second).toEqual(await outcome(() => execFile("sh", [...failing])));
    expect(second.error?.fields).toMatchObject({ code: 3, stdout: "out", stderr: "err" });
    // The hung helper is stopped.
    expect(hungPid).toBeGreaterThan(0);
    for (let attempt = 0; attempt < 100 && alive(hungPid); attempt++) await new Promise((resolve) => setTimeout(resolve, 20));
    expect(alive(hungPid)).toBe(false);
    // Later commands run in-process at once; no second helper, and one log line.
    const later = Date.now();
    expect((await execFileInHelper("sh", ["-c", "echo $PPID"])).stdout.trim()).toBe(String(process.pid));
    expect(Date.now() - later).toBeLessThan(2_000);
    expect(state.helperStarts).toBe(1);
    expect(warn).toHaveBeenCalledTimes(1);
    expect(String(warn.mock.calls[0]![0])).toContain("not ready 5000 ms after its start");
  } finally { warn.mockRestore(); }
}, 30_000);

it("sends a command only after the helper reported ready", async () => {
  // A helper that reports ready late, and counts what it was sent before that.
  const lateHelper = `
    const { execFile } = require("node:child_process");
    let early = 0, ready = false;
    process.on("disconnect", () => process.exit(0));
    process.on("message", (message) => {
      if (!ready) early++;
      execFile(message.file, message.args, message.options, (error, stdout, stderr) => process.send({ id: message.id, error: null, stdout: stdout + early, stderr }));
    });
    setTimeout(() => { ready = true; process.send({ ready: true }); }, 400);`;
  state.start = ((spawn: Spawn, file: string, _args: readonly string[], options: object) => spawn(file, ["-e", lateHelper], options)) as typeof state.start;
  const { execFileInHelper } = await import("./exec-file-helper.js");
  const started = Date.now();
  const [first, second] = await Promise.all([execFileInHelper("printf", ["a"]), execFileInHelper("printf", ["b"])]);
  expect(Date.now() - started).toBeGreaterThanOrEqual(350);
  // Both ran in the helper, in order, and none reached it before it was ready.
  expect([first.stdout, second.stdout]).toEqual(["a0", "b0"]);
  expect(state.helperStarts).toBe(1);
});

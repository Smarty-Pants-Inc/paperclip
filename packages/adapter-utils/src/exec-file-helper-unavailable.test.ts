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

import { execFile as execFileCallback, spawn, type ChildProcess } from "node:child_process";
import { promisify } from "node:util";

// Starting a child process blocks the calling thread: on Linux node forks, then
// waits until the child has replaced its image. Both steps cost time in
// proportion to the caller's resident memory (measured: about 50 ms at 1 GB),
// so every `execFile` from a large server stalls its main thread. This module
// starts one small node process once and asks it to run `execFile` instead.
// The server then forks once for the helper, not once per command, and each
// command is started from a process of a few tens of megabytes.
//
// The helper runs the same `execFile` with the same file, arguments, working
// directory, environment and limits, and its result or error comes back with
// the same fields. If the helper cannot start in this process, every command
// runs in-process as before. A command the helper already accepted is never run
// a second time: if the helper dies with commands in flight, they fail.
//
// The helper leads its own process group, and what it starts stays in that
// group. A helper that dies cannot stop what it started, so this process does:
// it kills the helper's group and fails the commands only when the group is
// gone. A failed command therefore has nothing left running. When this process
// goes away instead, the helper kills its group itself.
//
// A command is sent only after the helper reported ready; until then it is
// held here. So a helper that is not ready has run nothing, and its held
// commands can run in-process without any of them running twice.

const execFile = promisify(execFileCallback);

export interface HelperExecFileOptions {
  cwd?: string;
  env?: NodeJS.ProcessEnv;
  timeout?: number;
  maxBuffer?: number;
  killSignal?: NodeJS.Signals | number;
}

export interface HelperExecFileResult { stdout: string; stderr: string }

interface HelperReply {
  ready?: true;
  id?: number;
  error?: { name: string; message: string; fields: Record<string, unknown> } | null;
  stdout?: string;
  stderr?: string;
}

/**
 * How long a started helper may take to report ready, counted from its start.
 * It bounds that one wait and nothing else: no command is delayed by it and
 * nothing is tried again. A helper that is not ready by then is killed, the
 * commands it held run in-process, and so does every later command.
 */
export const HELPER_READY_BOUND_MS = 5_000;

/**
 * How long the process group of a dead helper may take to disappear after it
 * was killed, before its commands fail anyway. A killed process is gone once
 * its new parent has collected it, which takes a moment and nothing more; the
 * bound is for a system that never collects it.
 */
export const HELPER_GROUP_GONE_BOUND_MS = 5_000;

interface PendingCommand {
  /** Hands the command to the helper. Called once, when the helper is ready. */
  send: () => void;
  settle: (reply: HelperReply) => void;
  fail: (error: Error) => void;
  runInProcess: () => void;
}

interface Helper {
  child: ChildProcess;
  ready: boolean;
  closed: boolean;
  pending: Map<number, PendingCommand>;
}

// Plain CommonJS for `node -e`: it must not depend on a file beside this
// module, because the server ships as one bundle.
const HELPER_SOURCE = `
const { execFile } = require("node:child_process");
// The calling process is gone: take everything this helper started with it.
// The group exists only when the helper leads it, and the helper is in it.
process.on("disconnect", () => {
  try { process.kill(-process.pid, "SIGKILL"); } catch {}
  process.exit(0);
});
process.on("message", (message) => {
  const reply = (error, stdout, stderr) => process.send({
    id: message.id,
    error: error ? { name: error.name, message: error.message, fields: { ...error } } : null,
    stdout,
    stderr,
  });
  try { execFile(message.file, message.args, message.options, reply); } catch (error) { reply(error); }
});
process.send({ ready: true });
`;

// One helper per process, also when this module is loaded more than once.
const shared = ((globalThis as Record<symbol, unknown>)[Symbol.for("paperclip.execFileHelper")] ??= {
  helper: null, unavailable: false, nextCommandId: 0,
}) as { helper: Helper | null; unavailable: boolean; nextCommandId: number };

function reviveError(reply: HelperReply): Error {
  const source = reply.error!;
  const Constructor = source.name === "RangeError" ? RangeError : source.name === "TypeError" ? TypeError : Error;
  const error = Object.assign(new Constructor(source.message), source.fields);
  // `promisify(execFile)` attaches the output to a failed command's error.
  return reply.stdout === undefined ? error : Object.assign(error, { stdout: reply.stdout, stderr: reply.stderr ?? "" });
}

/**
 * Kills every process in the helper's group: the helper, when it is still
 * there, and whatever it started. False when no process of the group is left.
 */
function killHelperGroup(child: ChildProcess): boolean {
  // Windows has no process groups; a pid of 0 would name this process's own.
  if (process.platform === "win32" || !child.pid) return false;
  try { return process.kill(-child.pid, "SIGKILL"); } catch { return false; }
}

function startHelper(): Helper {
  const child = spawn(process.execPath, ["-e", HELPER_SOURCE], {
    // The helper's own environment only starts node. Each command carries the
    // caller's environment, so nothing here reaches the commands it runs.
    env: { ...process.env, NODE_OPTIONS: "" },
    stdio: ["ignore", "ignore", "ignore", "ipc"],
    windowsHide: true,
    // Its own process group, with the helper's pid as the group's id. The id
    // is known here before any command is sent, and every process the helper
    // starts is in the group from its first moment.
    detached: process.platform !== "win32",
  });
  const started: Helper = { child, ready: false, closed: false, pending: new Map() };
  const close = (reason: string) => {
    if (started.closed) return;
    started.closed = true;
    clearTimeout(readyBound);
    if (shared.helper === started) shared.helper = null;
    // A helper that never reported ready ran nothing: start those commands
    // in-process, and stop trying to use a helper in this process.
    if (!started.ready) shared.unavailable = true;
    const pending = [...started.pending.values()];
    started.pending.clear();
    if (!started.ready) {
      for (const command of pending) command.runInProcess();
      return;
    }
    // The helper is gone but what it started is not: kill its group, and fail
    // the commands only when no process of the group is left, so that a caller
    // that sees the failure cannot meet a command that is still writing.
    const deadline = Date.now() + HELPER_GROUP_GONE_BOUND_MS;
    const failWhenGroupIsGone = () => {
      const left = killHelperGroup(child);
      if (left && pending.length > 0 && Date.now() < deadline) {
        setTimeout(failWhenGroupIsGone, 10);
        return;
      }
      const state = left ? `; its process group ${child.pid} was still there ${HELPER_GROUP_GONE_BOUND_MS} ms after it was killed` : "";
      for (const command of pending) command.fail(new Error(`Child process helper stopped before the command finished (${reason}${state})`));
    };
    failWhenGroupIsGone();
  };
  child.on("message", (reply: HelperReply) => {
    if (reply.ready) {
      if (started.ready || started.closed) return;
      started.ready = true;
      clearTimeout(readyBound);
      for (const command of [...started.pending.values()]) command.send();
      return;
    }
    const command = started.pending.get(reply.id!);
    if (!command) return;
    started.pending.delete(reply.id!);
    if (started.pending.size === 0) child.channel?.unref();
    command.settle(reply);
  });
  child.on("error", (error) => close(error.message));
  // "disconnect" follows every reply the helper sent, so it decides `ready`.
  child.once("disconnect", () => close("disconnected"));
  child.once("exit", (code, signal) => { if (!child.connected) close(`exit ${signal ?? code}`); });
  // A helper that started but never reports ready would hold its commands for
  // ever. Nothing was sent to it, so stop it and run them here.
  const readyBound = setTimeout(() => {
    if (started.ready || started.closed) return;
    console.warn(`[paperclip] The child process helper was not ready ${HELPER_READY_BOUND_MS} ms after its start. It is stopped; commands run in-process for the rest of this process.`);
    try { child.kill("SIGKILL"); } catch { /* already gone */ }
    close("not ready in time");
    try { if (child.connected) child.disconnect(); } catch { /* already closed */ }
  }, HELPER_READY_BOUND_MS);
  // The wait matters only while a command is held, and a held command keeps
  // the channel referenced. The timer alone must not keep this process alive.
  readyBound.unref();
  // An idle helper must not keep this process alive. The channel is held open
  // only while a command is in flight.
  child.unref();
  child.channel?.unref();
  return started;
}

function currentDirectory(): string | undefined {
  try { return process.cwd(); } catch { return undefined; }
}

/**
 * `promisify(execFile)` for text output, started by a small helper process so
 * the calling process does not fork. Same result and same error fields.
 */
export function execFileInHelper(
  file: string,
  args: readonly string[],
  options: HelperExecFileOptions = {},
): Promise<HelperExecFileResult> {
  const runInProcess = () => execFile(file, [...args], options);
  if (shared.unavailable) return runInProcess();
  return new Promise<HelperExecFileResult>((resolve, reject) => {
    let target: Helper;
    try {
      target = shared.helper ??= startHelper();
    } catch {
      shared.unavailable = true;
      resolve(runInProcess());
      return;
    }
    const id = shared.nextCommandId++;
    // `execFile` inherits the caller's working directory and environment when
    // none is given. The helper has its own, so send the caller's, as they
    // are now and not as they are when a held command is sent.
    const message = {
      id, file, args,
      options: { ...options, cwd: options.cwd ?? currentDirectory(), env: options.env ?? { ...process.env } },
    };
    target.pending.set(id, {
      send: () => {
        target.child.send(message, (error) => {
          if (!error || !target.pending.delete(id)) return;
          if (target.pending.size === 0) target.child.channel?.unref();
          // The message never left this process, so the command did not start.
          resolve(runInProcess());
        });
      },
      settle: (reply) => {
        if (reply.error) reject(reviveError(reply));
        else resolve({ stdout: reply.stdout ?? "", stderr: reply.stderr ?? "" });
      },
      fail: reject,
      runInProcess: () => resolve(runInProcess()),
    });
    if (target.pending.size === 1) target.child.channel?.ref();
    if (target.ready) target.pending.get(id)!.send();
  });
}

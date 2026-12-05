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

interface PendingCommand {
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
process.on("disconnect", () => process.exit(0));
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

function startHelper(): Helper {
  const child = spawn(process.execPath, ["-e", HELPER_SOURCE], {
    // The helper's own environment only starts node. Each command carries the
    // caller's environment, so nothing here reaches the commands it runs.
    env: { ...process.env, NODE_OPTIONS: "" },
    stdio: ["ignore", "ignore", "ignore", "ipc"],
    windowsHide: true,
  });
  const started: Helper = { child, ready: false, closed: false, pending: new Map() };
  const close = (reason: string) => {
    if (started.closed) return;
    started.closed = true;
    if (shared.helper === started) shared.helper = null;
    // A helper that never reported ready ran nothing: start those commands
    // in-process, and stop trying to use a helper in this process.
    if (!started.ready) shared.unavailable = true;
    const pending = [...started.pending.values()];
    started.pending.clear();
    for (const command of pending) {
      if (started.ready) command.fail(new Error(`Child process helper stopped before the command finished (${reason})`));
      else command.runInProcess();
    }
  };
  child.on("message", (reply: HelperReply) => {
    if (reply.ready) { started.ready = true; return; }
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
    target.pending.set(id, {
      settle: (reply) => {
        if (reply.error) reject(reviveError(reply));
        else resolve({ stdout: reply.stdout ?? "", stderr: reply.stderr ?? "" });
      },
      fail: reject,
      runInProcess: () => resolve(runInProcess()),
    });
    if (target.pending.size === 1) target.child.channel?.ref();
    // `execFile` inherits the caller's working directory and environment when
    // none is given. The helper has its own, so send the caller's.
    target.child.send({
      id, file, args,
      options: { ...options, cwd: options.cwd ?? currentDirectory(), env: options.env ?? process.env },
    }, (error) => {
      if (!error || !target.pending.delete(id)) return;
      if (target.pending.size === 0) target.child.channel?.unref();
      // The message never left this process, so the command did not start.
      resolve(runInProcess());
    });
  });
}

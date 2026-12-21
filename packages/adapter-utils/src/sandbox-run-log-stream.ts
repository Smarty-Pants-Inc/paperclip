import path from "node:path";
import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { preferredShellForSandbox, shellCommandArgs } from "./sandbox-shell.js";
import { shellQuote } from "./ssh.js";
// Fork: the sandbox run-log tail backs off when quiet, drains durable log
// delivery at once on completion or worker loss, surfaces sink failures without
// advancing past undelivered bytes, bounds each decoded emission to the chunk
// cap, and keeps one producer order across stdout and stderr.

// Sandbox providers execute commands through batch RPCs, so agent CLI output
// normally only reaches the host when the process exits. This module streams
// that output during the run instead: `wrapCommand` tees the CLI's
// stdout/stderr into log files under the bridge runtime directory inside the
// sandbox, and a host-side poll loop tails those files (byte offsets +
// base64 transport, mirroring the callback-bridge queue client) and emits
// incremental `onLog` chunks through the existing run-log pipeline.

const SANDBOX_EXEC_CHANNEL_ENV = "PAPERCLIP_SANDBOX_EXEC_CHANNEL";
const SANDBOX_EXEC_CHANNEL_BRIDGE = "bridge";

const DEFAULT_TAIL_POLL_INTERVAL_MS = 250;
const DEFAULT_TAIL_MAX_POLL_INTERVAL_MS = 2_000;
const DEFAULT_TAIL_MAX_CHUNK_BYTES = 64 * 1024;
const DEFAULT_TAIL_TICK_TIMEOUT_MS = 15_000;
const DEFAULT_TAIL_MAX_CONSECUTIVE_FAILURES = 3;
const MAX_EVENT_RECORD_BYTES = 4 * 1024;

const TAIL_MARKER_EVENTS = "__PAPERCLIP_RUN_LOG_EVENTS__";
const TAIL_MARKER_STDOUT = "__PAPERCLIP_RUN_LOG_STDOUT__";
const TAIL_MARKER_STDERR = "__PAPERCLIP_RUN_LOG_STDERR__";
const TAIL_MARKER_END = "__PAPERCLIP_RUN_LOG_END__";

export type SandboxRunLogSink = (stream: "stdout" | "stderr", chunk: string) => Promise<void>;

export interface SandboxRunLogTailHandle {
  /**
   * Wrap the agent CLI invocation in a shell script that tees stdout/stderr
   * into tailable log files while preserving the original streams (the
   * provider result must keep the full stdout for adapter parsing) and the
   * original exit code.
   */
  wrapCommand(command: string, args: string[]): { command: string; args: string[] };
  /** Start the host-side poll loop that tails the log files via the runner. */
  start(onLog: SandboxRunLogSink): void;
  /**
   * Stop the poll loop, drain any bytes already written to the log files, and
   * emit any bytes of the final batched output that were not already streamed.
   * Emitting the suffix past the streamed byte offset both dedupes the final
   * batch and guarantees full coverage when the tail loop degraded mid-run.
   */
  finish(finalBatch: { stdout: string; stderr: string }): Promise<void>;
  /**
   * Stop the poll loop and drain any bytes already written to the log files
   * (worker-loss/error path), without waiting for the next poll interval.
   */
  abort(): Promise<void>;
}

export interface SandboxRunLogTailFactory {
  create(): SandboxRunLogTailHandle;
}

export interface SandboxRunLogTailFactoryOptions {
  runner: CommandManagedRuntimeRunner;
  remoteCwd: string;
  /** Remote directory the log files live in (bridge queue `logs/` dir). */
  logsDir: string;
  shellCommand?: "bash" | "sh" | null;
  pollIntervalMs?: number | null;
  maxChunkBytesPerTick?: number | null;
  tickTimeoutMs?: number | null;
  maxConsecutiveFailures?: number | null;
}

function normalizePositiveInt(value: number | null | undefined, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) && value > 0
    ? Math.trunc(value)
    : fallback;
}

interface TailStreamState {
  stream: "stdout" | "stderr";
  logFile: string;
  /** Raw stream bytes accepted from the log up to the last accepted sink write. */
  offset: number;
  /** Trailing incomplete UTF-8 bytes not yet decoded or emitted. */
  pending: Buffer;
}

class RunLogReadError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "RunLogReadError";
  }
}

function decodeBase64Section(lines: string[]): Buffer {
  const joined = lines.join("").replace(/\s+/g, "");
  if (joined.length === 0) return Buffer.alloc(0);
  return Buffer.from(joined, "base64");
}

function splitUtf8Trailing(input: Buffer): { complete: Buffer; carry: Buffer } {
  if (input.length === 0) return { complete: input, carry: Buffer.alloc(0) };
  const last = input[input.length - 1]!;
  if ((last & 0x80) === 0) return { complete: input, carry: Buffer.alloc(0) };
  const maxBack = Math.min(4, input.length);
  for (let back = 1; back <= maxBack; back += 1) {
    const byte = input[input.length - back]!;
    if ((byte & 0x80) === 0) return { complete: input, carry: Buffer.alloc(0) };
    if ((byte & 0xc0) === 0x80) continue;
    let expected = 1;
    if ((byte & 0xe0) === 0xc0) expected = 2;
    else if ((byte & 0xf0) === 0xe0) expected = 3;
    else if ((byte & 0xf8) === 0xf0) expected = 4;
    if (back < expected) {
      const splitAt = input.length - back;
      return { complete: input.subarray(0, splitAt), carry: input.subarray(splitAt) };
    }
    return { complete: input, carry: Buffer.alloc(0) };
  }
  return { complete: input, carry: Buffer.alloc(0) };
}

interface ParsedEventsTick {
  kind: "events";
  lines: string[];
}

interface ParsedLegacyTick {
  kind: "legacy";
  stdout: Buffer;
  stderr: Buffer;
}

type ParsedTick = ParsedEventsTick | ParsedLegacyTick;

function parseTickOutput(stdout: string): ParsedTick | null {
  const eventPrefix = `${TAIL_MARKER_EVENTS}\n`;
  const eventStart = stdout.indexOf(eventPrefix);
  const endToken = `\n${TAIL_MARKER_END}`;
  const eventEnd = stdout.lastIndexOf(endToken);
  if (eventStart >= 0 && eventEnd >= eventStart + eventPrefix.length) {
    const body = stdout.slice(eventStart + eventPrefix.length, eventEnd);
    const lines: string[] = [];
    let cursor = 0;
    while (true) {
      const newline = body.indexOf("\n", cursor);
      if (newline < 0) break;
      lines.push(body.slice(cursor, newline));
      cursor = newline + 1;
    }
    return { kind: "events", lines };
  }

  const lines = stdout.split(/\r?\n/);
  const stdoutIndex = lines.indexOf(TAIL_MARKER_STDOUT);
  const stderrIndex = lines.indexOf(TAIL_MARKER_STDERR);
  const endIndex = lines.indexOf(TAIL_MARKER_END);
  if (stdoutIndex < 0 || stderrIndex < stdoutIndex || endIndex < stderrIndex) {
    return null;
  }
  return {
    kind: "legacy",
    stdout: decodeBase64Section(lines.slice(stdoutIndex + 1, stderrIndex)),
    stderr: decodeBase64Section(lines.slice(stderrIndex + 1, endIndex)),
  };
}

export function createSandboxRunLogTailFactory(
  options: SandboxRunLogTailFactoryOptions,
): SandboxRunLogTailFactory {
  const shellCommand = preferredShellForSandbox(options.shellCommand);
  const pollIntervalMs = normalizePositiveInt(options.pollIntervalMs, DEFAULT_TAIL_POLL_INTERVAL_MS);
  const maxPollIntervalMs = Math.max(pollIntervalMs, DEFAULT_TAIL_MAX_POLL_INTERVAL_MS);
  const maxChunkBytes = normalizePositiveInt(options.maxChunkBytesPerTick, DEFAULT_TAIL_MAX_CHUNK_BYTES);
  const tickTimeoutMs = normalizePositiveInt(options.tickTimeoutMs, DEFAULT_TAIL_TICK_TIMEOUT_MS);
  const maxConsecutiveFailures = normalizePositiveInt(
    options.maxConsecutiveFailures,
    DEFAULT_TAIL_MAX_CONSECUTIVE_FAILURES,
  );
  // Leave room for up to three carried UTF-8 bytes so one record's decoded
  // emission (carry included) stays within maxChunkBytes.
  const eventRecordBytes = Math.max(1, Math.min(MAX_EVENT_RECORD_BYTES, maxChunkBytes - 3));
  const transportReadBytes = Math.max(64 * 1024, eventRecordBytes * 2 + 256);

  let sequence = 0;

  function createHandle(): SandboxRunLogTailHandle {
    sequence += 1;
    const baseName = `run-${sequence}`;
    const stdoutLog = path.posix.join(options.logsDir, `${baseName}-stdout.log`);
    const stderrLog = path.posix.join(options.logsDir, `${baseName}-stderr.log`);
    const eventsLog = path.posix.join(options.logsDir, `${baseName}-events.log`);
    const statusFile = path.posix.join(options.logsDir, `${baseName}-status`);
    const stdoutFifo = path.posix.join(options.logsDir, `${baseName}-stdout.fifo`);
    const stderrFifo = path.posix.join(options.logsDir, `${baseName}-stderr.fifo`);

    const streams: [TailStreamState, TailStreamState] = [
      { stream: "stdout", logFile: stdoutLog, offset: 0, pending: Buffer.alloc(0) },
      { stream: "stderr", logFile: stderrLog, offset: 0, pending: Buffer.alloc(0) },
    ];

    let sink: SandboxRunLogSink | null = null;
    let stopped = false;
    let degraded = false;
    let loopPromise: Promise<void> | null = null;
    let wakeSleep: (() => void) | null = null;
    let sinkError: unknown = null;
    let eventOffset = 0;

    function streamState(stream: "stdout" | "stderr"): TailStreamState {
      return stream === "stdout" ? streams[0] : streams[1];
    }

    function sleep(ms: number): Promise<void> {
      return new Promise((resolve) => {
        const timer = setTimeout(() => {
          wakeSleep = null;
          resolve();
        }, ms);
        wakeSleep = () => {
          clearTimeout(timer);
          wakeSleep = null;
          resolve();
        };
      });
    }

    function buildTickScript(): string {
      const stdoutState = streamState("stdout");
      const stderrState = streamState("stderr");
      // Fork: keep the legacy two-stream tick as a fallback for callers that have
      // no event journal yet, such as mocked runners in upstream tests. When
      // the journal exists, the ordered event path always wins.
      return [
        `if [ ! -f ${shellQuote(eventsLog)} ]; then`,
        `  printf '%s\\n' ${shellQuote(TAIL_MARKER_STDOUT)}`,
        `  if [ -f ${shellQuote(stdoutState.logFile)} ]; then tail -c +${stdoutState.offset + 1} ${shellQuote(stdoutState.logFile)} | head -c ${maxChunkBytes} | base64; fi`,
        `  printf '%s\\n' ${shellQuote(TAIL_MARKER_STDERR)}`,
        `  if [ -f ${shellQuote(stderrState.logFile)} ]; then tail -c +${stderrState.offset + 1} ${shellQuote(stderrState.logFile)} | head -c ${maxChunkBytes} | base64; fi`,
        `  printf '%s\\n' ${shellQuote(TAIL_MARKER_END)}`,
        `else`,
        `  printf '%s\\n' ${shellQuote(TAIL_MARKER_EVENTS)}`,
        `  tail -c +${eventOffset + 1} ${shellQuote(eventsLog)} | head -c ${transportReadBytes}`,
        `  printf '\\n%s\\n' ${shellQuote(TAIL_MARKER_END)}`,
        `fi`,
      ].join("\n");
    }

    async function emitStreamBytes(state: TailStreamState, bytes: Buffer): Promise<void> {
      if (bytes.length === 0) return;
      const combined = state.pending.length > 0 ? Buffer.concat([state.pending, bytes]) : bytes;
      const { complete, carry } = splitUtf8Trailing(combined);
      const text = complete.length > 0 ? complete.toString("utf8") : "";
      if (Buffer.byteLength(text, "utf8") > maxChunkBytes) {
        throw new RunLogReadError("Decoded run log chunk exceeds the emission cap.");
      }
      if (text.length > 0 && sink) {
        // Advance only after the sink accepts: a failed write stays pending.
        await sink(state.stream, text);
      }
      state.pending = carry;
      state.offset += bytes.length;
    }

    async function emitRawSource(state: TailStreamState, source: Buffer): Promise<void> {
      let cursor = 0;
      while (cursor < source.length) {
        const room = Math.max(1, maxChunkBytes - state.pending.length);
        const next = Math.min(cursor + room, source.length);
        await emitStreamBytes(state, source.subarray(cursor, next));
        cursor = next;
      }
    }

    async function flushPending(state: TailStreamState): Promise<void> {
      if (state.pending.length === 0) return;
      const text = state.pending.toString("utf8");
      if (text.length > 0 && sink) {
        await sink(state.stream, text);
      }
      state.pending = Buffer.alloc(0);
    }

    function parseEventLine(line: string): { stream: "stdout" | "stderr"; bytes: Buffer; byteLength: number } {
      const separator = line.indexOf(" ");
      const tag = separator > 0 ? line.slice(0, separator) : "";
      const encoded = separator > 0 ? line.slice(separator + 1) : "";
      if ((tag !== "O" && tag !== "E") || encoded.length === 0 || encoded.length % 4 !== 0
        || !/^[A-Za-z0-9+/]*={0,2}$/.test(encoded)) {
        throw new RunLogReadError("Run log tail tick returned an invalid event record.");
      }
      return {
        stream: tag === "O" ? "stdout" : "stderr",
        bytes: Buffer.from(encoded, "base64"),
        byteLength: Buffer.byteLength(`${line}\n`, "utf8"),
      };
    }

    async function processEventsTick(lines: string[]): Promise<boolean> {
      let receivedBytes = false;
      for (const line of lines) {
        if (line.length === 0) {
          eventOffset += 1;
          continue;
        }
        const record = parseEventLine(line);
        receivedBytes = true;
        await emitStreamBytes(streamState(record.stream), record.bytes);
        eventOffset += record.byteLength;
      }
      return receivedBytes;
    }

    async function tick(): Promise<boolean> {
      let result;
      try {
        result = await options.runner.execute({
          command: shellCommand,
          args: shellCommandArgs(buildTickScript()),
          cwd: options.remoteCwd,
          env: { [SANDBOX_EXEC_CHANNEL_ENV]: SANDBOX_EXEC_CHANNEL_BRIDGE },
          timeoutMs: tickTimeoutMs,
        });
      } catch (error) {
        throw new RunLogReadError("Run log tail tick failed.", { cause: error });
      }
      if (result.timedOut || (result.exitCode ?? 1) !== 0) {
        throw new RunLogReadError(
          `Run log tail tick failed (exit ${result.exitCode ?? "null"}${result.timedOut ? ", timed out" : ""}).`,
        );
      }
      const parsed = parseTickOutput(result.stdout);
      if (!parsed) {
        throw new RunLogReadError("Run log tail tick returned unparseable output.");
      }
      if (parsed.kind === "events") {
        return processEventsTick(parsed.lines);
      }
      // Compatibility with a tick output that still carries separate base64
      // stream sections.
      let received = false;
      if (parsed.stdout.length > 0) {
        received = true;
        await emitRawSource(streams[0], parsed.stdout);
      }
      if (parsed.stderr.length > 0) {
        received = true;
        await emitRawSource(streams[1], parsed.stderr);
      }
      return received;
    }

    async function loop(): Promise<void> {
      let consecutiveFailures = 0;
      let currentPollIntervalMs = pollIntervalMs;
      while (!stopped) {
        await sleep(currentPollIntervalMs);
        if (stopped) break;
        try {
          const receivedBytes = await tick();
          consecutiveFailures = 0;
          currentPollIntervalMs = receivedBytes
            ? pollIntervalMs
            : Math.min(currentPollIntervalMs * 2, maxPollIntervalMs);
        } catch (error) {
          if (!(error instanceof RunLogReadError)) {
            sinkError = error;
            break;
          }
          consecutiveFailures += 1;
          if (consecutiveFailures >= maxConsecutiveFailures) {
            degraded = true;
            break;
          }
        }
      }
    }

    async function stopLoop(): Promise<void> {
      stopped = true;
      wakeSleep?.();
      if (loopPromise) {
        await loopPromise.catch((error) => {
          if (sinkError === null) sinkError = error;
        });
        loopPromise = null;
      }
    }

    function takeSinkError(): unknown {
      const error = sinkError;
      sinkError = null;
      return error;
    }

    async function drainFinishedLog(): Promise<void> {
      // A finished run can leave several chunks unread while the poll loop is
      // backed off. Drain through the same capped tick until the files end.
      while (await tick()) {
        // tick() emits at most the bounded emission per record.
      }
    }

    return {
      wrapCommand(command, args) {
        const quotedInvocation = [command, ...args].map(shellQuote).join(" ");
        // Tee stdout/stderr into tailable log files while keeping both
        // streams flowing to the provider result. fd 3 carries the real
        // stdout out of the inner group so stderr can ride the inner pipe
        // into its own tee. The exit status survives the pipeline through
        // the status file. Both tees also copy into stream FIFOs whose
        // single event journal records one producer sequence across streams.
        const script = [
          `out_log=${shellQuote(stdoutLog)}`,
          `err_log=${shellQuote(stderrLog)}`,
          `events_log=${shellQuote(eventsLog)}`,
          `status_file=${shellQuote(statusFile)}`,
          `out_fifo=${shellQuote(stdoutFifo)}`,
          `err_fifo=${shellQuote(stderrFifo)}`,
          `mkdir -p ${shellQuote(options.logsDir)}`,
          `: > "$out_log"`,
          `: > "$err_log"`,
          `: > "$events_log"`,
          `rm -f "$status_file" "$out_fifo" "$err_fifo"`,
          `mkfifo "$out_fifo" "$err_fifo"`,
          `tag_stream() {`,
          `  stream="$1"`,
          `  fifo="$2"`,
          `  exec 4< "$fifo"`,
          `  while :; do`,
          `    chunk=$(dd bs=${eventRecordBytes} count=1 <&4 2>/dev/null | base64 | tr -d '\\n')`,
          `    [ -n "$chunk" ] || break`,
          `    printf '%s %s\\n' "$stream" "$chunk" >> "$events_log"`,
          `  done`,
          `  exec 4<&-`,
          `}`,
          `tag_stream O "$out_fifo" &`,
          `out_tag_pid=$!`,
          `tag_stream E "$err_fifo" &`,
          `err_tag_pid=$!`,
          `{`,
          `  { ${quotedInvocation} 3>&-; printf '%s' "$?" > "$status_file"; } 2>&1 1>&3 | tee -a "$err_log" "$err_fifo" >&2`,
          `} 3>&1 | tee -a "$out_log" "$out_fifo"`,
          `wait "$out_tag_pid" "$err_tag_pid"`,
          `rm -f "$out_fifo" "$err_fifo"`,
          `if [ -s "$status_file" ]; then exit "$(cat "$status_file")"; fi`,
          `exit 1`,
        ].join("\n");
        return { command: shellCommand, args: shellCommandArgs(script) };
      },
      start(onLog) {
        if (loopPromise || stopped) return;
        sink = onLog;
        loopPromise = loop();
      },
      async finish(finalBatch) {
        await stopLoop();
        const loopError = takeSinkError();
        if (loopError !== null) throw loopError;
        if (!sink) return;
        if (!degraded) {
          try {
            await drainFinishedLog();
          } catch (error) {
            if (error instanceof RunLogReadError) degraded = true;
            else throw error;
          }
        }
        for (const state of streams) {
          const finalBytes = Buffer.from(
            state.stream === "stdout" ? finalBatch.stdout : finalBatch.stderr,
            "utf8",
          );
          if (finalBytes.length > state.offset) {
            await emitRawSource(state, finalBytes.subarray(state.offset));
          }
          await flushPending(state);
        }
        if (degraded) {
          await sink(
            "stderr",
            "[paperclip] Run log streaming degraded during the run; remaining output was delivered at completion.\n",
          );
        }
      },
      async abort() {
        await stopLoop();
        const loopError = takeSinkError();
        if (loopError !== null) throw loopError;
        if (!sink) return;
        if (!degraded) {
          try {
            await drainFinishedLog();
          } catch (error) {
            if (error instanceof RunLogReadError) degraded = true;
            else throw error;
          }
        }
        for (const state of streams) {
          await flushPending(state);
        }
      },
    };
  }

  return { create: createHandle };
}

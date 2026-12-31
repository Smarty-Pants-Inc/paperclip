// Fork wrapper around the deterministic Codex protocol fixture used by the
// composer-stop native arm. The upstream config passes --hold-turn to every
// fixture process, including the agent setup hello probe. That probe runs its
// own Codex process and waits for turn.completed (see the "Respond only with
// hello" turn in packages/paperclip-runner/src/live/runnerd-codex-transport.ts),
// so holding it leaves the agent in setup verification and the
// queued run is never claimed.
//
// This wrapper answers the setup probe normally and applies --hold-turn only
// to the run's real turn. It tells the two apart from the turn/start prompt:
// the probe sends exactly that text from runnerd-codex-transport.ts in
// params.input[].text (constructed by codex-harness-session.ts startTurn),
// while real run turns carry the task text. Until the first turn/start arrives
// the protocol only has startup handshake traffic, which this wrapper forwards
// through a normal fixture; when a real turn starts it replays that recorded
// handshake into a fixture launched with --hold-turn and switches over.
import { spawn } from "node:child_process";
import fs from "node:fs";

const PROBE_PROMPT =
  "Respond only with hello. Do not use tools or inspect files.";

const [fixture, stateFile, logPath, releasePath, ...runnerArgs] =
  process.argv.slice(2);
if (!fixture || !stateFile || !logPath) {
  process.stderr.write(
    "composer-stop-codex-wrapper.fork.mjs requires <fixture> <state-file> <call-log> <release-file> [runner args]\n",
  );
  process.exit(2);
}

const history = [];
let child = null;
let childHoldsTurn = false;
let generation = 0;
let replay = null;
let inputQueue = Promise.resolve();
let currentExited = false;

function keyOf(id) {
  return JSON.stringify(id);
}

function parseLine(line) {
  try {
    return JSON.parse(line);
  } catch {
    return null;
  }
}

function isRequest(message) {
  return (
    message !== null &&
    typeof message === "object" &&
    typeof message.method === "string" &&
    message.id !== undefined &&
    message.id !== null
  );
}

function promptTexts(message) {
  const input = message?.params?.input;
  if (!Array.isArray(input)) return [];
  return input
    .map((item) => {
      if (typeof item === "string") return item;
      if (item && typeof item === "object" && typeof item.text === "string") {
        return item.text;
      }
      return null;
    })
    .filter((text) => text !== null);
}

function isSetupHelloProbeTurn(message) {
  return promptTexts(message).some((text) => text === PROBE_PROMPT);
}

function spawnFixture(holdsTurn) {
  const args = [
    "--state-file",
    stateFile,
    "--call-log",
    logPath,
    ...(holdsTurn ? ["--hold-turn"] : []),
    ...runnerArgs,
  ];
  const proc = spawn(fixture, args, { stdio: ["pipe", "pipe", "pipe"] });
  const gen = ++generation;
  child = proc;
  childHoldsTurn = holdsTurn;
  let outputBuffer = "";

  proc.stdout.setEncoding("utf8");
  proc.stdout.on("data", (chunk) => {
    outputBuffer += chunk;
    let newline;
    while ((newline = outputBuffer.indexOf("\n")) >= 0) {
      const line = outputBuffer.slice(0, newline);
      outputBuffer = outputBuffer.slice(newline + 1);
      if (gen !== generation) continue;
      if (replay) {
        const message = parseLine(line);
        if (message && message.id !== undefined && message.id !== null) {
          replay.pending.delete(keyOf(message.id));
          if (replay.pending.size === 0 && replay.resolve) {
            replay.resolve();
            replay.resolve = null;
          }
        }
        continue;
      }
      process.stdout.write(`${line}\n`);
    }
  });
  proc.stderr.pipe(process.stderr);
  proc.on("error", (error) => {
    process.stderr.write(`composer-stop fixture failed to start: ${error.message}\n`);
    if (gen === generation) fail(error);
  });
  proc.on("close", (code, signal) => {
    if (gen !== generation || currentExited) return;
    currentExited = true;
    process.exitCode = code ?? (signal ? 1 : 0);
    process.stdin.destroy();
  });
  return proc;
}

function fail(error) {
  process.stderr.write(`${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
  try {
    child?.kill("SIGKILL");
  } catch {}
  process.exit(1);
}

async function stopChild(proc) {
  if (!proc || proc.exitCode !== null || proc.signalCode !== null) return;
  const closed = new Promise((resolve) => proc.once("close", resolve));
  try {
    proc.stdin.end();
  } catch {}
  try {
    proc.kill("SIGTERM");
  } catch {}
  const timeout = new Promise((resolve) => setTimeout(resolve, 2000));
  await Promise.race([closed, timeout]);
  if (proc.exitCode === null && proc.signalCode === null) {
    try {
      proc.kill("SIGKILL");
    } catch {}
    await closed;
  }
}

async function switchFixture(holdsTurn, replayLines) {
  const previous = child;
  if (previous) {
    generation += 1; // Stop forwarding the replaced fixture's output.
    await stopChild(previous);
  }
  spawnFixture(holdsTurn);
  const active = child;
  const requestIds = new Set();
  for (const line of replayLines) {
    const message = parseLine(line);
    if (isRequest(message)) requestIds.add(keyOf(message.id));
  }
  if (requestIds.size > 0) {
    let resolveReplay;
    const done = new Promise((resolve) => {
      resolveReplay = resolve;
    });
    replay = { pending: requestIds, resolve: resolveReplay };
    let timeoutTimer;
    const timeout = new Promise((resolve) => {
      timeoutTimer = setTimeout(() => {
        process.stderr.write(
          `composer-stop fixture replay did not answer: ${[...replay.pending].join(", ")}\n`,
        );
        resolve();
      }, 10_000);
    });
    for (const line of replayLines) active.stdin.write(`${line}\n`);
    await Promise.race([done, timeout]);
    clearTimeout(timeoutTimer);
    if (replay) {
      replay.resolve = null;
      replay = null;
    }
  } else {
    for (const line of replayLines) active.stdin.write(`${line}\n`);
  }
}

async function waitForRealTurnRelease() {
  // Fork spec coordination: keep the run's real turn from becoming the active
  // provider turn until the spec has queued its composer follow-up, so the
  // queue/steering read is deterministic.
  const release =
    releasePath || process.env.PAPERCLIP_STOP_CODEX_RELEASE;
  if (!release) return;
  while (!fs.existsSync(release)) {
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
}

async function handleInputLine(line) {
  history.push(line);
  const message = parseLine(line);
  if (message && message.method === "turn/start") {
    const wantsHold = !isSetupHelloProbeTurn(message);
    if (wantsHold) await waitForRealTurnRelease();
    if (wantsHold !== childHoldsTurn) {
      // Replay the startup handshake without the current turn/start line.
      const replayed = history.slice(0, -1);
      await switchFixture(wantsHold, replayed);
      if (!currentExited && child) child.stdin.write(`${line}\n`);
      return;
    }
  }
  if (!currentExited && child) child.stdin.write(`${line}\n`);
}

let inputBuffer = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk) => {
  inputBuffer += chunk;
  let newline;
  while ((newline = inputBuffer.indexOf("\n")) >= 0) {
    const line = inputBuffer.slice(0, newline);
    inputBuffer = inputBuffer.slice(newline + 1);
    if (!line) continue;
    inputQueue = inputQueue.then(() => handleInputLine(line)).catch(fail);
  }
});
process.stdin.on("end", () => {
  inputQueue = inputQueue
    .then(() => {
      try {
        child?.stdin.end();
      } catch {}
    })
    .catch(fail);
});

for (const signal of ["SIGTERM", "SIGINT", "SIGHUP"]) {
  process.on(signal, () => {
    try {
      child?.kill(signal);
    } catch {}
  });
}

spawnFixture(false);

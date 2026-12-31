// Fork: a start sends many small commands into the agent's computer. The provider can leave one of them without an answer although
// nothing is wrong there, and the whole start used to fall with it. A command that does no harm when it runs twice, late, or beside
// itself is sent once more instead: it only reads, or it leaves the same behind each time. The caller says so with `repeatAfterMs`
// (command-managed-runtime.ts). Every other command goes out once, as before. The provider looks at the computer anew before each
// command, so the second one never wakes a computer that somebody has stopped meanwhile.
import { setTimeout as sleep } from "node:timers/promises";
import { logger } from "../middleware/logger.js";
import { runPreparationSignal } from "./adapter-execution-control.js";
import { boatCommandUnconfirmedEvidence } from "./native-runtime/remote-provider-pack.js";

/** Nobody can say whether the command ran, or the provider's own server did not respond. It says nothing about the computer or its files.
 * A computer that was archived meanwhile has said something: a command would wake it. */
export function sandboxGaveNoAnswer(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  return boatCommandUnconfirmedEvidence(error) !== null ? !error.message.endsWith("Boat box archived.")
    : /^Boat API call failed \((?:unavailable|408|5\d\d)\)/.test(error.message);
}

/** Says whether the run is over, by a Stop or in another way. To be asked for at the first sending: the end of a run takes its signal off the
 * list, so whoever looks it up only then finds none. Without a run, as when saved files are brought home later, it never says so. */
export function watchRun(runId: string | null): () => boolean {
  const signal = runId ? runPreparationSignal(runId) : undefined, startup = runId ? startupStop(runId) : undefined;
  return () => startup?.aborted === true || (signal !== undefined && (signal.aborted || runPreparationSignal(runId!) !== signal));
}

/** While a session starts, a Stop sets the run's own signal only when it is through. The session's signal is there from the Stop's first moment. */
let startupStop: (runId: string) => AbortSignal | undefined = () => undefined;
export function readStartupStopFrom(read: typeof startupStop): void { startupStop = read; }

const PAUSE_MS = 1_000;
/** Who bounds the whole wait himself gives it two limits and 15 seconds (sandbox-callback-bridge.ts). An answer that comes later than this after
 * the first one's limit leaves no time for a second sending, and nobody may send for somebody who has given up. */
const LATEST_AFTER_LIMIT_MS = 14_000;

/**
 * Sends the command, and once more when no answer came or it was cut off at its limit. The first sending has `repeatAfterMs`, the second one
 * what is left of the command's own limit, and at least as long as the first. If the second one has no answer either, or fails in another way,
 * the caller gets the first one's end: nothing ends worse than with a single sending. Once the run is over nothing is sent again.
 */
export async function sendRepeatableCommand<T extends { timedOut: boolean }>(command: {
  runId: string | null; label?: string | null; repeatAfterMs: number; timeoutMs: number | undefined;
}, send: (timeoutMs: number) => Promise<T>): Promise<T> {
  const limitMs = command.timeoutMs ?? command.repeatAfterMs, firstMs = Math.min(command.repeatAfterMs, limitMs);
  const startedAt = Date.now(), runIsOver = watchRun(command.runId);
  let first: () => T;
  try {
    const result = await send(firstMs);
    if (!result.timedOut) return result;
    first = () => result;
  } catch (error) {
    if (!sandboxGaveNoAnswer(error)) throw error;
    first = () => { throw error; };
  }
  await sleep(PAUSE_MS);
  const waitedMs = Date.now() - startedAt;
  if (runIsOver() || waitedMs > firstMs + LATEST_AFTER_LIMIT_MS) return first();
  logger.warn({ runId: command.runId, label: command.label ?? null, waitedMs },
    "a start's command got no answer from the sandbox; sending it once more");
  const second = await send(Math.max(firstMs, limitMs - waitedMs)).catch(() => null);
  return second && !second.timedOut ? second : first();
}

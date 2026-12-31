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

const PAUSE_MS = 1_000;

/**
 * Sends the command, and once more when no answer came or it was cut off at its limit. The first sending has `repeatAfterMs`, the second one
 * the command's whole limit. If the second one has no answer either, or fails in another way, the caller gets the first one's end: nothing
 * ends worse than with a single sending. After a Stop of the run nothing is sent again.
 */
export async function sendRepeatableCommand<T extends { timedOut: boolean }>(command: {
  runId: string | null; label?: string | null; repeatAfterMs: number; timeoutMs: number | undefined;
}, send: (timeoutMs: number) => Promise<T>): Promise<T> {
  const limitMs = command.timeoutMs ?? command.repeatAfterMs, startedAt = Date.now();
  let first: () => T;
  try {
    const result = await send(Math.min(command.repeatAfterMs, limitMs));
    if (!result.timedOut) return result;
    first = () => result;
  } catch (error) {
    if (!sandboxGaveNoAnswer(error)) throw error;
    first = () => { throw error; };
  }
  await sleep(PAUSE_MS);
  if (command.runId && runPreparationSignal(command.runId)?.aborted) return first();
  logger.warn({ runId: command.runId, label: command.label ?? null, waitedMs: Date.now() - startedAt },
    "a start's command got no answer from the sandbox; sending it once more");
  const second = await send(limitMs).catch(() => null);
  return second && !second.timedOut ? second : first();
}

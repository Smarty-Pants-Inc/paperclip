// Fork: a start asks the sandbox for the state of the conversation's last Runner, and the file is not there. That alone proves nothing: a
// sandbox that was just woken can hide a file for a while. So the start looks for it for a minute. Is it there again, the start goes
// on. When the disk answered at every look and the file stayed away, it is gone for good, and each later start would fall at the same
// place. The start then writes that down before it ends, and the next one begins a new conversation (pre-turn-session.ts).
import { posix } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, eq, isNull } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../../middleware/logger.js";

type Asked = { runner: Pick<CommandManagedRuntimeRunner, "execute">; statePath: string };
const asked = new WeakMap<object, Asked>();
/** Remembers where the state was asked for when it could not be read. The error itself stays as it is. */
export function stateNotRead<T extends Error>(error: T, where: Asked): T {
  asked.set(error, where);
  return error;
}

export const RUNNER_STATE_LOOK = { forMs: 60_000, everyMs: 2_000 };

// The folder of the task answers for the disk. A state that a start has put aside, and an entry of any kind in its place, is not gone.
const LOOK = 'test -d "$1" && test -r "$1" && test -x "$1" || exit 3; if test -e "$2" || test -L "$2"; then echo there; exit 0; fi; '
  + 'for aside in "$3"/authority-epochs/*/runner-state.json; do if test -e "$aside" || test -L "$aside"; then echo aside; exit 0; fi; done; echo gone';

/** Null: no answer, too late, or the disk is not there itself. That counts for nothing. */
async function look({ runner, statePath }: Asked): Promise<"there" | "aside" | "gone" | null> {
  const folder = statePath.slice(0, statePath.lastIndexOf("/.paperclip-runtime/"));
  if (!folder || folder === statePath) return null;
  const seen = await runner.execute({ command: "sh", args: ["-c", LOOK, "paperclip-runner-state-look", folder, statePath, posix.resolve(statePath, "../..")],
    bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
  const word = seen?.exitCode === 0 && !seen.timedOut ? seen.stdout.trim() : null;
  return word === "there" || word === "aside" || word === "gone" ? word : null;
}

/** Runs what a start reads before it claims its conversation, and once more when a state that was missing is there after all. */
export async function lookingForRunnerState(input: { db: Db; run: { companyId: string; runId: string }; diskRestoring: boolean; signal?: AbortSignal },
  read: () => Promise<void>): Promise<void> {
  try { return await read(); } catch (error) {
    const where = error instanceof Error ? asked.get(error) : undefined;
    if (!where) throw error;
    const until = Date.now() + RUNNER_STATE_LOOK.forMs;
    for (let every = true; ;) {
      const seen = await look(where);
      if (seen === "there") return read();
      every &&= seen === "gone";
      // One look without that word is enough to leave it open, and then there is nothing to wait for.
      if (!every || input.signal?.aborted) throw error;
      if (Date.now() >= until) break;
      await delay(RUNNER_STATE_LOOK.everyMs, undefined, { signal: input.signal }).catch(() => { throw error; });
    }
    // While its files still come back, the disk says nothing for good.
    if (!input.diskRestoring && await noteRunnerStateGone(input.db, input.run)) {
      logger.warn({ companyId: input.run.companyId, runId: input.run.runId }, "The sandbox no longer has the state of the conversation's last Runner; the task goes on in a new conversation");
    }
    throw error;
  }
}

async function noteRunnerStateGone(db: Db, run: { companyId: string; runId: string }): Promise<boolean> {
  const noted = await db.update(nativeRunFinalizations).set({ failureDetail: { runnerStateInSandbox: "gone" }, updatedAt: new Date() }).where(and(
    eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.runId), eq(nativeRunFinalizations.phase, "observed"),
    eq(nativeRunFinalizations.attempt, 0), isNull(nativeRunFinalizations.resultId))).returning({ runId: nativeRunFinalizations.runId });
  return noted.length === 1;
}

import { spawnSync } from "node:child_process";
import { appendFileSync } from "node:fs";
import { expect, vi } from "vitest";

/** What fake-acpx-sidecar writes into its journal in `--mode source-reconcile`. */
type JournalEntry = { processStart?: number; livePredecessors?: number[]; childPid?: number; command?: string };

/**
 * Counts sidecar starts without the one that an idle Runner makes after each turn: it ends that turn's sidecar and
 * opens the next turn's (`restart_session_after_turn`). Whether a test counts before or after that depends on the machine.
 * Left out is only a start that follows the suspend of a sidecar that ran a turn and is gone. Every other start counts.
 */
export function sidecarStarts(journal: JournalEntry[]): number {
  let starts = 0, sidecar = 0, ranTurn = false, last = "";
  for (const entry of journal) {
    if (entry.childPid) continue;
    if (entry.processStart) {
      const replacesFinishedTurn = ranTurn && last === "session.suspend" && !entry.livePredecessors?.includes(sidecar);
      if (!replacesFinishedTurn) starts++;
      sidecar = entry.processStart; ranTurn = false;
    } else if (entry.command === "turn.start") ranTurn = true;
    last = entry.command ?? "";
  }
  return starts;
}

/**
 * Waits until no sidecar of a killed Runner is left, then marks the loss in the journal. The Runner may have opened one
 * that is not in the journal yet, so this looks for the fixture's path in command lines. It asks only yes or no:
 * pgrep's status is 1 when nothing matches, and no command line of another program gets into a test log.
 */
export async function lostRunnerSidecarsGone(root: string, journalPath: string): Promise<void> {
  await vi.waitFor(() => expect(spawnSync("pgrep", ["-f", root], { stdio: "ignore" }).status).toBe(1));
  appendFileSync(journalPath, `${JSON.stringify({ lostRunner: true })}\n`);
}

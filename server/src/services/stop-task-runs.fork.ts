import { and, eq, gt, notInArray, or, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { conflict, HttpError } from "../errors.js";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "./heartbeat/run-terminal-statuses.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

// Before a person's delete of a task, the agents on it stop. A run can't end without its task: it would go on, or its end
// would never be saved. So the task goes only once each of its runs is over. Runs on other tasks aren't touched.

type Task = { id: string; companyId: string };

/** The runs on a task that aren't over: waiting, at work, or ended while somebody still saves them. */
async function unfinishedRuns(db: Pick<Db, "select">, task: Task): Promise<string[]> {
  return (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, task.companyId), eq(boundRunIssueIdSql(), task.id), or(
      notInArray(heartbeatRuns.status, [...HEARTBEAT_RUN_TERMINAL_STATUSES]),
      and(notInArray(nativeRunFinalizations.phase, ["committed", "terminal_failure"]), gt(nativeRunFinalizations.leaseExpiresAt, sql`now()`)),
    )))).map((run) => run.id);
}

const stillFinishing = (runIds: string[]) =>
  conflict("An agent is still finishing its work on this task. Try again in a moment.", { code: "task_run_stopping", runIds });

/** Call this in the delete's own transaction, after it has locked the task's row: no run can begin on the task then. */
export async function assertRunsAreOver(tx: Pick<Db, "select">, task: Task): Promise<void> {
  const left = await unfinishedRuns(tx, task);
  if (left.length > 0) throw stillFinishing(left);
}

/** Stop every run on the task, one that starts meanwhile too, and wait until each is over. If one doesn't end, the caller's delete is refused. */
export async function stopTaskRuns(db: Db, task: Task, stop: (runId: string) => Promise<unknown>, waitMs = 30_000): Promise<void> {
  const stopped = new Set<string>(), deadline = Date.now() + waitMs;
  for (;;) {
    const left = await unfinishedRuns(db, task);
    if (left.length === 0) return;
    if (Date.now() >= deadline) throw stillFinishing(left);
    for (const runId of left.filter((id) => !stopped.has(id))) {
      try {
        await stop(runId);
        stopped.add(runId);
      } catch (error) {
        // The run or its task is busy for a moment: the next round asks again.
        if (!(error instanceof HttpError) || error.status >= 500) throw error;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
}

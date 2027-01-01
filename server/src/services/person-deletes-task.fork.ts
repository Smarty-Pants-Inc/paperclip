import { and, eq, isNotNull, ne, notInArray, or, sql } from "drizzle-orm";
import { issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { conflict } from "../errors.js";

// What a person's delete of a whole task needs beyond the delete itself, once its runs are over (stop-task-runs.fork.ts): its
// subtasks are let go, and no run is taken up again. The runs' own records stay.

type Task = { id: string; companyId: string };

/** The subtasks right below a task. */
export async function subtaskIds(db: Pick<Db, "select">, task: Task): Promise<string[]> {
  return (await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, task.companyId), eq(issues.parentId, task.id)))).map((row) => row.id);
}

/**
 * Subtasks are tasks of their own: they stay when the task above them is deleted. Who may see a private one is decided by
 * the private task above it, so a private subtask holds the delete up. Call this in the delete's own transaction.
 */
export async function releaseSubtasks(tx: Pick<Db, "select" | "update">, task: Task): Promise<void> {
  const below = or(eq(issues.parentId, task.id), eq(issues.privacyParentIssueId, task.id));
  const [held] = await tx.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, task.companyId), ne(issues.id, task.id),
    or(eq(issues.privacyRootIssueId, task.id), and(below, or(eq(issues.visibility, "private"), isNotNull(issues.privacyRootIssueId)))),
  )).limit(1);
  if (held) {
    throw conflict("This task has private subtasks, and who may see them depends on it. Delete or move them first.", { code: "task_private_subtasks" });
  }
  await tx.update(issues).set({ parentId: null, updatedAt: new Date() }).where(and(eq(issues.companyId, task.companyId), eq(issues.parentId, task.id)));
}

/** A run that failed and waits to be taken up again has nothing to go on with once its task is gone. Close it for good. */
export async function closeWaitingRuns(tx: Pick<Db, "update">, task: Task): Promise<void> {
  await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure", nextAttemptAt: null, updatedAt: new Date(),
    failureCode: sql`coalesce(${nativeRunFinalizations.failureCode}, 'task_deleted')` }).where(and(
    eq(nativeRunFinalizations.companyId, task.companyId), eq(nativeRunFinalizations.issueId, task.id),
    notInArray(nativeRunFinalizations.phase, ["committed", "terminal_failure"]),
  ));
}

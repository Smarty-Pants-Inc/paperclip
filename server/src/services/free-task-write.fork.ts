import { and, eq } from "drizzle-orm";
import { issues, type Db } from "@paperclipai/db";
import { conflict, notFound } from "../errors.js";

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];

/** Fork: tells a run what somebody else did to a task that the run was about to change without holding it. */
export function changedSinceRead(issueId: string, changed: string, now: Pick<typeof issues.$inferSelect, "status" | "assigneeAgentId" | "assigneeUserId">) {
  const { status, assigneeAgentId, assigneeUserId } = now;
  return conflict(changed === "status"
    ? `This task is ${status.replaceAll("_", " ")} now. Nothing was saved. You can still comment on it.`
    : changed.startsWith("assignee")
      ? `This task was handed on to ${assigneeUserId ? "a person" : assigneeAgentId ? "another agent" : "nobody"}. Nothing was saved. You can still comment on it.`
      : `Somebody changed this task in the meantime (${changed}). Nothing was saved; read it again first.`, {
    code: "issue_changed_since_read", issueId, changed,
  });
}

/**
 * Fork: a run may add a file or save a document on another task of its agent without holding that task (`leaveFree`). So the task can be closed or
 * handed on before the save. This is asked first in the save's own transaction, before it reads what it relies on, and keeps the task as it is
 * until the save is over. The task's own run may have begun in between: it goes on, and a document that it has changed is refused by its revision.
 */
export async function assertTaskStillWithAgent(tx: Tx, task: { id: string; companyId: string }, agentId: string) {
  const [now] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId }).from(issues)
    .where(and(eq(issues.id, task.id), eq(issues.companyId, task.companyId))).for("update");
  if (!now) throw notFound("Issue not found");
  const changed = now.assigneeAgentId !== agentId || now.assigneeUserId !== null ? "assigneeAgentId" : now.status !== "in_progress" ? "status" : null;
  if (changed) throw changedSinceRead(task.id, changed, now);
}

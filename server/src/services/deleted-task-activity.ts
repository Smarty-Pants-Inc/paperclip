import { sql } from "drizzle-orm";
import { activityLog, issues, type Db } from "@paperclipai/db";
import { canActorReadIssuePrivacy } from "./authorization.js";
import { dashboardConversationReadable } from "./responsibility-privacy.js";
import { isLowTrustQuarantined } from "./source-trust.js";

// Fork: a deleted task takes everything with it. The record of its deletion is what is left, so it says which task it was:
// by its number, never by its title. A title is what somebody wrote, and a delete removes that for good.

export type DeletedTask = { issueIdentifier: string };

/**
 * The number for the record of a deletion. With it, the company's list shows that record to everyone, and once the task is
 * gone nobody can check any more who could read it. So only a task that everyone there could read gives its number. A private
 * task, a chat, a hidden task, a quarantined one and the output of a skill test give none. Call it with the task's row locked.
 */
export async function deletedTaskForActivity(db: Db, task: typeof issues.$inferSelect): Promise<DeletedTask | null> {
  const everyoneReads = !task.hiddenAt && !task.harnessKind && task.scope !== "chat" && !task.conversationAgentId
    && task.originKind !== "skill_test" && !isLowTrustQuarantined(task.sourceTrust)
    && dashboardConversationReadable({ type: "none" }, task)
    && await canActorReadIssuePrivacy(db, { type: "none" }, task);
  return everyoneReads && task.identifier ? { issueIdentifier: task.identifier } : null;
}

/** What a stored deletion says about its task. One without a number, or from before numbers were kept, gives null. */
export function deletedTask(details: Record<string, unknown> | null): DeletedTask | null {
  return typeof details?.issueIdentifier === "string" ? { issueIdentifier: details.issueIdentifier } : null;
}

/**
 * The deletion of a task that is gone, if its record holds the number. One without stays out of the company's list.
 * For queries that left-join `issues` on the entry's task.
 */
export const deletedTaskActivityCondition = sql<boolean>`(${activityLog.action} = 'issue.deleted' and ${issues.id} is null
  and coalesce(jsonb_typeof(${activityLog.details}->'issueIdentifier') = 'string', false))`;

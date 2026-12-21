import { createHash } from "node:crypto";
import type { Db, issues } from "@paperclipai/db";
export const CONTINUATION_REFUSAL_EXHAUSTED_CAUSE = "automatic_continuation_refused";

/** The recipient's readers can change. Never copy a prerequisite's identity,
 * status or refusal history into the thread, including its visible request id. */
export function dependencyStopKey(issueId: string, sourceId: string, episode: string) {
  return `dependency-stop:${createHash("sha256").update(JSON.stringify([issueId, sourceId, episode])).digest("hex")}`;
}

export async function canReceiveDependencyStop(db: Db, issue: Pick<typeof issues.$inferSelect,
  "companyId" | "id" | "assigneeAgentId" | "assigneeUserId" | "responsibleUserId" | "projectId" | "parentId" | "status">,
  agentId: string) {
  if (issue.assigneeAgentId !== agentId || issue.assigneeUserId || ["done", "cancelled"].includes(issue.status)) return false;
  const { companyId, id, projectId, parentId, status, responsibleUserId } = issue;
  const { authorizationService } = await import("../authorization.js");
  return (await authorizationService(db).decide({
    actor: { type: "agent", companyId, agentId, onBehalfOfUserId: responsibleUserId },
    action: "issue:read", resource: { type: "issue", companyId, issueId: id, projectId, parentIssueId: parentId,
      status, assigneeAgentId: agentId, assigneeUserId: null },
  })).allowed;
}

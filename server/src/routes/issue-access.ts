import type { Request } from "express";
import type { accessService } from "../services/index.js";

/** The fields of a task that a decision about it looks at. */
export type DecidedIssue = {
  id: string;
  companyId: string;
  projectId: string | null;
  parentId: string | null;
  assigneeAgentId: string | null;
  assigneeUserId: string | null;
  status: string;
  originKind?: string | null;
  originId?: string | null;
  responsibleUserId?: string | null;
};

/** What a route under a task asks before it reads or changes it. One place, so every such route asks the same. */
export function decideIssueAccess(
  access: Pick<ReturnType<typeof accessService>, "decide">,
  req: Request,
  issue: DecidedIssue,
  action: "issue:comment" | "issue:read" | "issue:mutate",
) {
  return access.decide({
    actor: req.method === "DELETE" ? { ...req.actor, ignoreOwnerPrimary: true } : req.actor,
    action,
    resource: {
      type: "issue",
      companyId: issue.companyId,
      issueId: issue.id,
      projectId: issue.projectId,
      parentIssueId: issue.parentId,
      assigneeAgentId: issue.assigneeAgentId,
      assigneeUserId: issue.assigneeUserId,
      originKind: issue.originKind,
      originId: issue.originId,
      responsibleUserId: issue.responsibleUserId,
      status: issue.status,
    },
    scope: {
      issueId: issue.id,
      projectId: issue.projectId,
      parentIssueId: issue.parentId,
      assigneeAgentId: issue.assigneeAgentId,
      assigneeUserId: issue.assigneeUserId,
    },
  });
}

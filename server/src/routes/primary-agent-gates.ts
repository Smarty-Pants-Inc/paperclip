import type { Request } from "express";
import type { Db } from "@paperclipai/db";
import { forbidden, notFound } from "../errors.js";
import { authorizationDeniedDetails, authorizationService } from "../services/authorization.js";
import { hasCompanyAccess } from "./authz.js";

/** The issue fields the conversation write gate decides on. */
export type GatedConversationIssue = {
  id: string;
  companyId: string;
  projectId: string | null;
  parentId: string | null;
  assigneeAgentId: string | null;
  assigneeUserId: string | null;
  status: string;
  conversationAgentId: string | null;
  conversationUserId: string | null;
};

/**
 * Another person's primary agent: only its owner and instance admins change, pause, wake or assign work to
 * it. For routes whose own checks do not reach access.decide's agent actions (routines, budgets, plugins...).
 * `action` names what is asked, for the denial record. A missing agent passes: the route answers for it.
 */
export async function assertMayControlPrimaryAgent(
  db: Db,
  req: Request,
  target: { companyId: string; agentId: string | null | undefined },
  action: "agent_config:update" | "agent:wake" | "tasks:assign" = "agent_config:update",
) {
  if (!target.agentId) return;
  const denial = await authorizationService(db).decidePrimaryAgentControl({
    actor: req.actor, action, companyId: target.companyId, agentId: target.agentId,
  });
  if (denial) throw forbidden(denial.explanation, authorizationDeniedDetails(denial));
}

/**
 * A person's conversation with their own primary agent is readable by the company (subject to the ordinary
 * read and privacy checks) and writable only by that person and instance admins. A chat with another person's
 * primary agent is not writable either: a message there would wake that agent. Every route that writes to a
 * chat issue, its files or its holds calls this. Throws 403 when the actor may read the chat, and the routes'
 * own 404 when it may not (a private chat is never revealed, nor whose it is). Other issues pass unchanged.
 */
export async function assertMayWriteConversation(db: Db, req: Request, issue: GatedConversationIssue | null) {
  // The route itself answers for an unknown issue or another company's.
  if (!issue?.conversationAgentId || !hasCompanyAccess(req, issue.companyId)) return;
  const authorization = authorizationService(db);
  const denial = await authorization.decidePrimaryConversationWrite(req.actor, issue)
    ?? await authorization.decidePrimaryAgentControl({ actor: req.actor, action: "issue:comment",
      companyId: issue.companyId, agentId: issue.conversationAgentId });
  if (!denial) return;
  const read = await authorization.decide({ actor: req.actor, action: "issue:read", resource: {
    type: "issue", companyId: issue.companyId, issueId: issue.id, projectId: issue.projectId, parentIssueId: issue.parentId,
    assigneeAgentId: issue.assigneeAgentId, assigneeUserId: issue.assigneeUserId, status: issue.status,
  } });
  if (!read.allowed) throw notFound("Issue not found");
  throw forbidden(denial.explanation, authorizationDeniedDetails(denial));
}

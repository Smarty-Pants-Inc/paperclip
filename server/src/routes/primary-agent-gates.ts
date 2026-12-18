import { Router, type Request } from "express";
import { eq, type SQL } from "drizzle-orm";
import { issues, type Db } from "@paperclipai/db";
import { isUuidLike, normalizeIssueIdentifier, type DecisionOption } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import {
  authorizationDeniedDetails,
  authorizationService,
  primaryAgentRuleAlwaysAllows,
  type AuthorizationActor,
} from "../services/authorization.js";

export { primaryAgentRuleAlwaysAllows };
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

const gatedConversationColumns = {
  id: issues.id,
  companyId: issues.companyId,
  projectId: issues.projectId,
  parentId: issues.parentId,
  assigneeAgentId: issues.assigneeAgentId,
  assigneeUserId: issues.assigneeUserId,
  status: issues.status,
  conversationAgentId: issues.conversationAgentId,
  conversationUserId: issues.conversationUserId,
};

async function loadGatedIssue(db: Db, where: SQL): Promise<GatedConversationIssue | null> {
  return db.select(gatedConversationColumns).from(issues).where(where).then((rows) => rows[0] ?? null);
}

/** The issue an `/issues/:id` reference names (a UUID or an identifier such as PAP-12), or null. */
export async function gatedIssueByReference(db: Db, raw: string): Promise<GatedConversationIssue | null> {
  const ref = raw.trim();
  if (isUuidLike(ref)) return loadGatedIssue(db, eq(issues.id, ref.toLowerCase()));
  const identifier = normalizeIssueIdentifier(ref);
  return identifier ? loadGatedIssue(db, eq(issues.identifier, identifier)) : null;
}

export async function gatedIssueById(db: Db, issueId: string): Promise<GatedConversationIssue | null> {
  return isUuidLike(issueId) ? loadGatedIssue(db, eq(issues.id, issueId)) : null;
}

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
 * An agent may hand new work to its own manager even when that manager is a person's primary agent, so naming a
 * person's primary agent as an agent's manager is that person's or an instance admin's choice. Every writer of an
 * agent's reportsTo calls this with the manager it would set (create, hire, update, revision rollback, import,
 * invitations). No manager, the agent's current manager, or an agent that is no one's primary agent passes.
 */
export async function assertMayReportToPrimaryAgent(
  db: Db,
  actor: AuthorizationActor,
  target: { companyId: string; managerAgentId: string | null | undefined; currentManagerAgentId?: string | null },
) {
  const denial = await primaryAgentManagerDenial(db, actor, target);
  if (denial) throw forbidden(denial.explanation, authorizationDeniedDetails(denial));
}

/**
 * For the import writers (company import, catalog team install): why this request's actor may not make an agent
 * report to a manager, or null. Undefined for the actors the rule always lets through, so nothing is looked up.
 */
export function primaryAgentManagerRefusal(db: Db, req: Request) {
  if (primaryAgentRuleAlwaysAllows(req.actor)) return undefined;
  return async (companyId: string, managerAgentId: string) =>
    (await primaryAgentManagerDenial(db, req.actor, { companyId, managerAgentId }))?.explanation ?? null;
}

/** The refusal assertMayReportToPrimaryAgent throws, or null; for writers that skip a link rather than fail. */
export async function primaryAgentManagerDenial(
  db: Db,
  actor: AuthorizationActor,
  target: { companyId: string; managerAgentId: string | null | undefined; currentManagerAgentId?: string | null },
) {
  if (!target.managerAgentId || target.managerAgentId === target.currentManagerAgentId) return null;
  return authorizationService(db).decidePrimaryAgentManager({
    actor, companyId: target.companyId, managerAgentId: target.managerAgentId,
  });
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

/**
 * Answering, dismissing or withdrawing a decision card directs its origin agent (each wakes it), and an answer writes
 * the chosen option's effects as the person answering. For another person's primary agent, or into a person's chat
 * with their primary agent, or assigning to such an agent, that is theirs to decide.
 */
export async function assertMayAnswerDecision(
  db: Db,
  req: Request,
  decision: { companyId: string; originAgentId: string; options: DecisionOption[] },
  optionId?: string,
) {
  if (primaryAgentRuleAlwaysAllows(req.actor)) return;
  await assertMayControlPrimaryAgent(db, req, { companyId: decision.companyId, agentId: decision.originAgentId }, "agent:wake");
  for (const effect of decision.options.find((option) => option.id === optionId)?.effects ?? []) {
    const written = [effect.targetIssueId, ...(effect.type === "create_issue" && effect.draft.parentId ? [effect.draft.parentId] : [])];
    for (const issueId of written) await assertMayWriteConversation(db, req, await gatedIssueByReference(db, issueId));
    const assigneeAgentId = effect.type === "assign_issue" ? effect.assigneeAgentId
      : effect.type === "create_issue" ? effect.draft.assigneeAgentId : null;
    await assertMayControlPrimaryAgent(db, req, { companyId: decision.companyId, agentId: assigneeAgentId }, "tasks:assign");
  }
}

/**
 * Resolving an approval another person's primary agent requested (approve, reject, ask for a revision, withdraw) answers
 * that agent and wakes it: theirs to decide. A hire request is the company's approval gate and stays as it is.
 */
export async function assertMayResolveApproval(
  db: Db,
  req: Request,
  approval: { companyId: string; type: string; requestedByAgentId: string | null },
) {
  if (approval.type === "hire_agent" || primaryAgentRuleAlwaysAllows(req.actor)) return;
  await assertMayControlPrimaryAgent(db, req, { companyId: approval.companyId, agentId: approval.requestedByAgentId }, "agent:wake");
}

/** POSTs under /issues/:id that only read, and the reader's own read and inbox state. */
const READ_OR_OWN_STATE_PATHS = /^\/(read|inbox-archive|file-resources\/availability|tree-control\/preview)\/?$/i;

/**
 * The conversation's own person narrowing who can see it: making it private, or revoking an access grant. That
 * stays theirs even when the agent has since become another person's primary agent; the routes' own creator
 * checks decide it.
 */
function narrowsOwnConversation(req: Request, issue: GatedConversationIssue): boolean {
  const person = req.actor.type === "board" ? req.actor.userId ?? null
    : req.actor.type === "agent" ? req.actor.onBehalfOfUserId?.trim() || null : null;
  if (!person || person !== issue.conversationUserId) return false;
  if (req.method === "POST" && /^\/access-grants\/[^/]+\/revoke\/?$/i.test(req.path)) return true;
  const body = req.body as Record<string, unknown> | undefined;
  return req.method === "PATCH" && /^\/?$/.test(req.path) && !!body && typeof body === "object"
    && Object.keys(body).length === 1 && body.visibility === "private";
}

/**
 * One gate for every write under /issues/:id to a person's conversation with their primary agent (see
 * assertMayWriteConversation), mounted on the API router before every router, so each router that serves an
 * /issues/:id path, now or later, sits behind it. It is bound to the route parameter, and so matches paths the
 * way Express matches the routes (in any letter case). The actors the rule always lets through are decided from
 * the actor alone, with no read.
 */
export function primaryConversationWriteGate(db: Db) {
  const router = Router();
  router.use("/issues/:id", async (req, _res, next) => {
    if (req.method === "GET" || req.method === "HEAD" || req.method === "OPTIONS") return next();
    if (READ_OR_OWN_STATE_PATHS.test(req.path)) return next();
    if (primaryAgentRuleAlwaysAllows(req.actor)) return next();
    const issue = await gatedIssueByReference(db, req.params.id as string);
    if (issue && narrowsOwnConversation(req, issue)) return next();
    await assertMayWriteConversation(db, req, issue);
    next();
  });
  return router;
}


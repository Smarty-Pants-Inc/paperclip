import { Router, type Request } from "express";
import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { isUuidLike, normalizeIssueIdentifier, type DecisionOption } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import { authorizationDeniedDetails, authorizationService, ownerPrimaryAccess, primaryAgentRuleAlwaysAllows } from "../services/authorization.js";
import { beforeChatChange, beforeKeyChange, credentialMayAnswer, messageCredentialOf } from "../services/message-credential.js";
import { primaryAgentService } from "../services/primary-agent.js";
import { hasCompanyAccess } from "./authz.js";

export { primaryAgentRuleAlwaysAllows };

/** The app supplies the same ownership policy to the preference and routine routers. */
export function primaryAgentPolicy(db: Db) {
  const authorization = authorizationService(db);
  const preferences = primaryAgentService(db);
  // A recurring assignment needs management. A one-off run still uses ordinary task contact.
  const checkRoutineAssignment = (req: Request, companyId: string, agentId: string | null, txDb = db) =>
    assertMayControlPrimaryAgent(txDb, req, { companyId, agentId, recurringAssignment: true }, "tasks:assign");
  return {
    checkRoutineAssignment,
    async checkChoice(req: Request, agent: { id: string; companyId: string; createdByUserId: string | null }) {
      const { companyId, id: agentId } = agent;
      // Claiming someone else's primary agent would make the caller a co-owner.
      const takeover = await authorization.decidePrimaryAgentControl({ actor: req.actor, action: "agent_config:update", companyId, agentId });
      if (takeover) throw forbidden(`${takeover.explanation} Choose an agent of your own as your primary.`);
      const current = (await preferences.get(companyId, req.actor.userId!)).primaryAgentId;
      const refusal = await authorization.decidePrimaryAgentChoice({ actor: req.actor, agent, currentPrimaryAgentId: current });
      if (refusal) throw forbidden(refusal.explanation, authorizationDeniedDetails(refusal));
      // The service checks this value again under the preference lock.
      return { whileCurrent: current };
    },
    async checkRoutineTargets(req: Request, companyId: string, ...agentIds: Array<string | null | undefined>) {
      for (const agentId of new Set(agentIds)) await assertMayControlPrimaryAgent(db, req, { companyId, agentId }, "tasks:assign");
    },
    restoreOptions(req: Request, companyId: string) {
      if (primaryAgentRuleAlwaysAllows(req.actor)) return undefined;
      // A restored revision can target a different agent. Decide inside the restore transaction.
      return {
        assertMayRestoreAssignee: (agentId: string | null, txDb: Db) =>
          checkRoutineAssignment(req, companyId, agentId, txDb),
      };
    },
  };
}

export type PrimaryAgentPolicy = ReturnType<typeof primaryAgentPolicy>;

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

export const gatedConversationColumns = {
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
  const named = namedByReference(raw);
  return named ? loadGatedIssue(db, named) : null;
}

export async function gatedIssueById(db: Db, issueId: string): Promise<GatedConversationIssue | null> {
  return isUuidLike(issueId) ? loadGatedIssue(db, eq(issues.id, issueId)) : null;
}

function namedByReference(raw: string): SQL | null {
  const ref = raw.trim();
  if (isUuidLike(ref)) return eq(issues.id, ref.toLowerCase());
  const identifier = normalizeIssueIdentifier(ref);
  return identifier ? eq(issues.identifier, identifier) : null;
}

/** Fork: the same, read only in these companies. */
async function gatedIssueWithin(db: Db, companyIds: string[], raw: string): Promise<GatedConversationIssue | null> {
  const named = namedByReference(raw);
  return named ? loadGatedIssue(db, and(inArray(issues.companyId, companyIds), named)!) : null;
}

/**
 * Another person's primary agent: only its owner and instance admins change, pause, wake or assign work to
 * it. For routes whose own checks do not reach access.decide's agent actions (routines, budgets, plugins...).
 * `action` names what is asked, for the denial record. A missing agent passes: the route answers for it.
 */
export async function assertMayControlPrimaryAgent(
  db: Db,
  req: Request,
  target: { companyId: string; agentId: string | null | undefined; recurringAssignment?: true },
  action: "agent_config:update" | "agent:wake" | "tasks:assign" = "agent_config:update",
) {
  if (!target.agentId) return;
  const denial = await authorizationService(db).decidePrimaryAgentControl({
    actor: req.actor, action, companyId: target.companyId, agentId: target.agentId,
    recurringAssignment: target.recurringAssignment,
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
export async function assertMayWriteConversation(db: Db, req: Request, issue: GatedConversationIssue | null, postingComment = false) {
  // The route itself answers for an unknown issue or another company's.
  if (!issue?.conversationAgentId || !hasCompanyAccess(req, issue.companyId)) return;
  const authorization = authorizationService(db);
  const denial = await authorization.decidePrimaryConversationWrite(req.actor, issue, postingComment)
    ?? await authorization.decidePrimaryAgentControl({ actor: req.actor,
      action: postingComment ? "issue:comment" : "issue:mutate",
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

/**
 * Fork: what a key can take back or decide under the person's name, wherever it stands: a comment, a waiting message, a card, an
 * approval, a hire, a secret, a decision, a record's review, a whole task. Such a write can remove the person's newer word, or put a Yes in its place.
 */
const TAKES_BACK_OR_DECIDES = /^\/(issues\/[^/]+\/(comments\/[^/]+|queued-comments|interactions|(routine-suggestions|automation-proposals|bar-proposals|dashboard-changes)\/[^/]+|stalled-review-decision|approve|reject|respond)|approvals\/[^/]+\/(?!comments)[^/]+|decisions\/[^/]+|agents\/[^/]+\/approve|companies\/[^/]+\/(record-requirements\/[^/]+\/review-decision|secret-proposals\/[^/]+)|tool-gateway\/action-requests\/[^/]+)(\/|$)/i;
const changesWithKey = (req: Request) => !["GET", "HEAD", "OPTIONS"].includes(req.method) && req.actor.type === "board"
  && messageCredentialOf(req.actor) === "board_key";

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
  router.use("/issues/:id", async (req, res, next) => {
    if (req.method === "GET" || req.method === "HEAD" || req.method === "OPTIONS") return next();
    if (READ_OR_OWN_STATE_PATHS.test(req.path)) return next();
    if (primaryAgentRuleAlwaysAllows(req.actor)) return next();
    const issue: GatedConversationIssue | null = res.locals.gatedIssue ?? await gatedIssueByReference(db, req.params.id as string); // Fork: taskReaderGate has read it.
    if (issue && narrowsOwnConversation(req, issue)) return next();
    // The grant routes still verify the issue and the grant subject under company scope.
    if (issue && req.method === "POST" && /^\/access-grants(?:\/[^/]+\/revoke)?\/?$/i.test(req.path)
        && await ownerPrimaryAccess(db, req.actor, issue.companyId)) return next();
    // Peer messaging does not grant PATCH, file, document or hold changes.
    await assertMayWriteConversation(db, req, issue, req.method === "POST" && /^\/comments\/?$/i.test(req.path));
    next();
  });
  // Fork: a full board key speaks for the person here, but not for an act over a link (beforeKeyChange, message-credential.ts).
  router.use(async (req, _res, next) => {
    if (changesWithKey(req) && req.actor.userId && (req.method === "DELETE" || TAKES_BACK_OR_DECIDES.test(req.path))) {
      await beforeKeyChange(db, req.actor.companyIds ?? [], { userId: req.actor.userId });
    }
    next();
  });
  // Fork: after the gate, for every write there but a message that is sent (it carries its own sender's mark): when a sign-in
  // that may not answer for the person makes it, no message that is in the chat by then counts as the person's own any more.
  router.use("/issues/:id", async (req, _res, next) => {
    if (["GET", "HEAD", "OPTIONS"].includes(req.method) || READ_OR_OWN_STATE_PATHS.test(req.path)
      || (req.method === "POST" && /^\/comments\/?$/i.test(req.path))
      || req.actor.type !== "board" || (credentialMayAnswer(messageCredentialOf(req.actor)) && !changesWithKey(req))) return next();
    const chat = await gatedIssueWithin(db, req.actor.companyIds ?? [], req.params.id as string);
    if (chat?.conversationUserId && hasCompanyAccess(req, chat.companyId)) {
      if (changesWithKey(req)) await beforeKeyChange(db, [chat.companyId], { chatId: chat.id });
      else await beforeChatChange(db, req.actor, chat);
    }
    next();
  });
  // Fork: and for every write on a run of the chat. A Stop can take back what waits there, and the answer to a question that
  // the agent asks goes straight into its turn.
  router.use("/heartbeat-runs/:runId", async (req, _res, next) => {
    const runId = req.params.runId as string;
    if (["GET", "HEAD", "OPTIONS"].includes(req.method) || req.actor.type !== "board"
      || (credentialMayAnswer(messageCredentialOf(req.actor)) && !changesWithKey(req)) || !isUuidLike(runId)) return next();
    const [run] = await db.select({ companyId: heartbeatRuns.companyId, nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
      contextIssueId: sql<string | null>`${heartbeatRuns.contextSnapshot} ->> 'issueId'` }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, runId.toLowerCase()), inArray(heartbeatRuns.companyId, req.actor.companyIds ?? [])));
    const chat = run && hasCompanyAccess(req, run.companyId)
      ? await gatedIssueWithin(db, [run.companyId], run.nativeIssueId ?? run.issueId ?? run.contextIssueId ?? "") : null;
    if (chat?.conversationUserId && chat.companyId === run!.companyId) {
      if (changesWithKey(req)) await beforeKeyChange(db, [chat.companyId], { chatId: chat.id });
      else await beforeChatChange(db, req.actor, chat);
    }
    next();
  });
  return router;
}

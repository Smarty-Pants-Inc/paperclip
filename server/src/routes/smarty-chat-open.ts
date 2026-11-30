import { Router, type Request, type Response } from "express";
import type { Db } from "@paperclipai/db";
import type { Agent, IssueChatBootstrapItem } from "@paperclipai/shared";
import { agentService } from "../services/agents.js";
import { issueService } from "../services/issues.js";
import { conflict, forbidden, notFound } from "../errors.js";
import { assertCompanyAccess, getAccessibleResource, issueNotFoundBody } from "./authz.js";

export type ChatOpenAgent = Pick<Agent, "id" | "companyId" | "name" | "urlKey" | "adapterType">;
export interface ChatOpenResponse {
  viewerUserId: string;
  agent: ChatOpenAgent;
  bootstrap: IssueChatBootstrapItem | null;
}

type ChatIssue = NonNullable<Awaited<ReturnType<ReturnType<typeof issueService>["getById"]>>>;
type ConversationIssue = NonNullable<Awaited<ReturnType<ReturnType<typeof issueService>["getConversation"]>>>;
type AgentReadGuard = (req: Request, res: Response, agent: { id: string; companyId: string }) => Promise<boolean>;
type IssueReadGuard = (req: Request, res: Response, issue: ConversationIssue, options?: { finalForAgents?: boolean }) => Promise<boolean>;
const path = "/companies/:companyId/chats/:agentRef/open";
const selectedChat = "__smartyChatOpenSelection";
type Selection = { viewerUserId: string; agent: ChatOpenAgent };

/**
 * Two registrations, one endpoint. Paperclip's agent router precedes its issue
 * router. Inject their existing lexical guards / bootstrap reader at those
 * registrations: no copied authorization, read fan-out, or global registry.
 * This first stage only supplies request-local state, then falls through to
 * the issue stage. Mount both, in the existing agent -> issue router order.
 */
export function smartyChatOpenAgentRoutes(db: Db, reads: { assertAgentReadAllowed: AgentReadGuard }) {
  const router = Router();
  router.get(path, async (req, res, next) => {
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    if (req.actor.type !== "board" || !req.actor.userId) throw forbidden("Board user access required");
    const resolved = await agentService(db).resolveByReference(companyId, req.params.agentRef as string);
    if (resolved.ambiguous) throw conflict("Agent reference is ambiguous");
    if (!resolved.agent) throw notFound("Agent not found");
    if (!(await reads.assertAgentReadAllowed(req, res, resolved.agent))) return;
    // The five public identity fields read by AgentChat / its conversation
    // surface. Never serialize adapterConfig, runtimeConfig, metadata, or keys.
    const { id, name, urlKey, adapterType } = resolved.agent;
    const selection: Selection = { viewerUserId: req.actor.userId, agent: { id, companyId, name, urlKey, adapterType } };
    res.locals[selectedChat] = selection;
    next();
  });
  return router;
}

export function smartyChatOpenIssueRoutes(db: Db, reads: {
  assertIssueReadAllowed: IssueReadGuard;
  // Upstream's unannotated bootstrap infers DB enums as string rather than the
  // shared wire unions. Require every existing payload key; narrow only at the
  // unchanged response boundary below (real-route parity covers its values).
  readChatBootstrapPayload: (req: Request, issue: ChatIssue) => Promise<Record<Exclude<keyof IssueChatBootstrapItem, "ref">, unknown>>;
}) {
  const router = Router();
  router.get(path, async (req, res, next) => {
    const selection = res.locals[selectedChat] as Selection | undefined;
    if (!selection) return next();
    const { viewerUserId, agent } = selection;
    const issues = issueService(db);
    // Same per-user lookup as GET chats/:agentRef. Never ensure/create/wake.
    const existing = await issues.getConversation(agent.companyId, agent.id, viewerUserId);
    if (existing && !(await reads.assertIssueReadAllowed(req, res, existing))) return;
    let bootstrap: ChatOpenResponse["bootstrap"] = null;
    if (existing) {
      // getConversation returns a raw row. Re-read through the same exported
      // service as the existing single bootstrap, preserving its enrichment.
      const issue = await getAccessibleResource(req, res, issues.getById(existing.id), "Issue not found", issueNotFoundBody(req));
      if (!issue || !(await reads.assertIssueReadAllowed(req, res, issue, { finalForAgents: true }))) return;
      bootstrap = { ref: issue.id, ...await reads.readChatBootstrapPayload(req, issue) } as IssueChatBootstrapItem;
    }
    res.setHeader("Cache-Control", "private, no-store");
    const response: ChatOpenResponse = { viewerUserId, agent, bootstrap };
    res.json(response);
  });
  return router;
}

import { Router } from "express";
import { agents, authUsers, companies, companyMemberships, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { and, eq, inArray, isNotNull, ne } from "drizzle-orm";
import { updatePrimaryAgentSchema } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { accessService } from "../services/access.js";
import { authorizationDeniedDetails, authorizationService } from "../services/authorization.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { primaryAgentService } from "../services/primary-agent.js";
import { assertBoard, assertCompanyAccess, hasCompanyAccess, isProfileLockedBoardKey } from "./authz.js";

/** Sign-up saves the email as the display name when none is given: never show that, or an address-like name. */
function displayNameOrNull(name: string | null, email: string | null): string | null {
  const trimmed = name?.trim() ?? "";
  if (!trimmed || trimmed.includes("@")) return null;
  if (email && trimmed.toLowerCase() === email.trim().toLowerCase()) return null;
  return trimmed;
}

/** The implicit account of a local-trusted deployment (server/src/index.ts, board-claim.ts): never a person. */
const LOCAL_BOARD_USER_ID = "local-board";

export function primaryAgentRoutes(db: Db) {
  const router = Router();
  const svc = primaryAgentService(db);
  const access = accessService(db);
  /** The owner's one conversation with their primary agent, when the caller may read it (a private one stays hidden). */
  async function readableConversationId(req: Express.Request, companyId: string, agentId: string, ownerId: string) {
    const [conversation] = await db.select({
      id: issues.id, projectId: issues.projectId, parentId: issues.parentId, assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId, status: issues.status,
    }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.conversationAgentId, agentId), eq(issues.conversationUserId, ownerId)))
      .limit(1);
    if (!conversation) return null;
    const decision = await access.decide({ actor: req.actor, action: "issue:read", resource: {
      type: "issue", companyId, issueId: conversation.id, projectId: conversation.projectId, parentIssueId: conversation.parentId,
      assigneeAgentId: conversation.assigneeAgentId, assigneeUserId: conversation.assigneeUserId, status: conversation.status,
    } });
    return decision.allowed ? conversation.id : null;
  }
  router.use("/companies/:companyId/primary-agent/me", async (req, _res, next) => {
    assertBoard(req);
    const companyId = req.params.companyId as string;
    if (!hasCompanyAccess(req, companyId)) throw forbidden("User does not have access to this company");
    if (!req.actor.userId) throw forbidden("User access required");
    // Personal preferences follow the same self-service rules as stars and
    // resource memberships: viewers may choose their own primary too.
    if (req.actor.source !== "local_implicit" && !req.actor.isInstanceAdmin
      && !req.actor.memberships?.some(membership => membership.companyId === companyId && membership.status === "active")) {
      throw forbidden("User does not have active company access");
    }
    if (!await db.query.companies.findFirst({ where: eq(companies.id, req.params.companyId as string) })) {
      throw notFound("Company not found");
    }
    next();
  });
  router.get("/companies/:companyId/primary-agent/me", async (req, res) => {
    const preference = await svc.get(req.params.companyId as string, req.actor.userId!);
    if (preference.primaryAgentId) {
      const decision = await access.decide({ actor: req.actor, action: "agent:read",
        resource: { type: "agent", companyId: preference.companyId, agentId: preference.primaryAgentId } });
      if (!decision.allowed) preference.primaryAgentId = null;
    }
    res.json(preference);
  });
  // Other people's main agents, for the sidebar's read-only list: the agent and its owner's display name only.
  // People only: the owner must be an ACTIVE 'user' member of this company with a user record (a former member's
  // preference outlives their membership), and not the implicit local board account (the product marks no other
  // setup or service account). An email is never returned as a name, and an agent the actor may not read is left out.
  // Audience: a signed-in company member or a full board key. assertCompanyAccess refuses a channel-scoped or
  // action-restricted key; a profile-locked key is refused here, with or without a wildcard action.
  // When the operator has set experimental.principalAgentIds, only the listed agents are other people's Smarties.
  router.get("/companies/:companyId/primary-agents", async (req, res) => {
    assertBoard(req);
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    if (isProfileLockedBoardKey(req)) {
      throw forbidden("Profile-locked board API keys cannot list other people's primary agents", { code: "scope_denied" });
    }
    const listed = (await instanceSettingsService(db).getExperimental()).principalAgentIds;
    // Two people can pick the same agent: leave out the caller's own agent, not only the caller's own row.
    const mine = req.actor.userId ? await svc.get(companyId, req.actor.userId) : null;
    const rows = await db.select({
      userId: userCompanyPreferences.userId, userName: authUsers.name, userEmail: authUsers.email, agentId: agents.id,
    }).from(userCompanyPreferences)
      .innerJoin(agents, and(eq(agents.id, userCompanyPreferences.primaryAgentId), eq(agents.companyId, userCompanyPreferences.companyId)))
      .innerJoin(companyMemberships, and(eq(companyMemberships.companyId, userCompanyPreferences.companyId),
        eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, userCompanyPreferences.userId),
        eq(companyMemberships.status, "active")))
      .innerJoin(authUsers, eq(authUsers.id, userCompanyPreferences.userId))
      .where(and(eq(userCompanyPreferences.companyId, companyId), isNotNull(userCompanyPreferences.primaryAgentId),
        ne(agents.status, "terminated"), ne(userCompanyPreferences.userId, req.actor.userId ?? ""),
        ne(userCompanyPreferences.userId, LOCAL_BOARD_USER_ID),
        mine?.primaryAgentId ? ne(agents.id, mine.primaryAgentId) : undefined, listed ? inArray(agents.id, listed) : undefined))
      .orderBy(agents.name, userCompanyPreferences.userId);
    const visible: Array<{ userId: string; userName: string | null; agentId: string; conversationIssueId: string | null }> = [];
    for (const row of rows) {
      const decision = await access.decide({ actor: req.actor, action: "agent:read",
        resource: { type: "agent", companyId, agentId: row.agentId } });
      if (!decision.allowed) continue;
      visible.push({ userId: row.userId, userName: displayNameOrNull(row.userName, row.userEmail), agentId: row.agentId,
        conversationIssueId: await readableConversationId(req, companyId, row.agentId, row.userId) });
    }
    res.json(visible);
  });
  // The agents the operator marks as principals' agents (experimental.principalAgentIds), limited to this company's
  // agents the actor may read, or null while the mark is unset. Same audience as the list above, so a member who is
  // not an instance admin gets it: the sidebar leaves chats with every other agent out of its pins and Recents.
  router.get("/companies/:companyId/principal-agents", async (req, res) => {
    assertBoard(req);
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    if (isProfileLockedBoardKey(req)) {
      throw forbidden("Profile-locked board API keys cannot list principals' agents", { code: "scope_denied" });
    }
    const listed = (await instanceSettingsService(db).getExperimental()).principalAgentIds;
    if (!listed) {
      res.json({ agentIds: null });
      return;
    }
    const rows = await db.select({ id: agents.id }).from(agents)
      .where(and(eq(agents.companyId, companyId), inArray(agents.id, listed)));
    const agentIds: string[] = [];
    for (const row of rows) {
      const decision = await access.decide({ actor: req.actor, action: "agent:read",
        resource: { type: "agent", companyId, agentId: row.id } });
      if (decision.allowed) agentIds.push(row.id);
    }
    res.json({ agentIds });
  });
  router.put("/companies/:companyId/primary-agent/me", validate(updatePrimaryAgentSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    const agentId = req.body.primaryAgentId as string;
    const agent = await db.query.agents.findFirst({ where: and(eq(agents.companyId, companyId), eq(agents.id, agentId)) });
    if (!agent) throw notFound("Agent not found");
    const decision = await access.decide({ actor: req.actor, action: "agent:read",
      resource: { type: "agent", companyId, agentId } });
    if (!decision.allowed) throw forbidden("Agent is outside this actor's authorization boundary");
    const authorization = authorizationService(db);
    // Choosing another person's primary agent as your own would make you one of its owners.
    const takeover = await authorization.decidePrimaryAgentControl({ actor: req.actor, action: "agent_config:update", companyId, agentId });
    if (takeover) throw forbidden(`${takeover.explanation} Choose an agent of your own as your primary.`);
    // Only an agent you created, and only while you have none; after that an instance admin sets it.
    const current = (await svc.get(companyId, req.actor.userId!)).primaryAgentId;
    const refusal = await authorization.decidePrimaryAgentChoice({ actor: req.actor, agent, currentPrimaryAgentId: current });
    if (refusal) throw forbidden(refusal.explanation, authorizationDeniedDetails(refusal));
    // The choice was decided on `current`: a racing change in between is refused, not overwritten.
    // Everyone but an instance admin may not become a second owner: checked again under the agent's lock.
    const exclusive = !(await authorization.exemptFromPrimaryAgentRule(req.actor));
    res.json(await svc.set(companyId, req.actor.userId!, agentId, req.actor, { whileCurrent: current, exclusive }));
  });
  // An instance admin sets ANOTHER named person's primary agent. The route is not under /me: nobody else may use it.
  router.put("/companies/:companyId/primary-agents/:userId", validate(updatePrimaryAgentSchema), async (req, res) => {
    assertBoard(req);
    const companyId = req.params.companyId as string;
    const userId = req.params.userId as string;
    // The company is the caller's to change: an instance admin signed in elsewhere is refused before anything is read.
    assertCompanyAccess(req, companyId);
    const refusal = await authorizationService(db).decidePrimaryAgentAssignment({ actor: req.actor });
    if (refusal) throw forbidden(refusal.explanation, authorizationDeniedDetails(refusal));
    if (!await db.query.companies.findFirst({ where: eq(companies.id, companyId) })) throw notFound("Company not found");
    const current = (await svc.get(companyId, userId)).primaryAgentId;
    // The choice was decided on `current`: a racing change in between is refused, not overwritten.
    res.json(await svc.setForPerson(companyId, userId, req.body.primaryAgentId as string, req.actor.userId ?? LOCAL_BOARD_USER_ID, { whileCurrent: current }));
  });
  return router;
}

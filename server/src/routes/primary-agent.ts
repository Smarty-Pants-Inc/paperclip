import express, { Router, type NextFunction, type Request, type Response } from "express";
import { agents, companies, issues, type Db } from "@paperclipai/db";
import { and, eq, inArray } from "drizzle-orm";
import {
  PRIMARY_AGENT_LINK_ASSERTION_HEADER,
  PRIMARY_AGENT_LINK_EXCHANGE_MAX_BODY_BYTES,
  PRIMARY_AGENT_LINK_REFUSAL_CODES,
  createAccountLinkClaimSchema,
  listPrimaryAgentLinksQuerySchema,
  makeOwnAccountLinkSchema,
  makePrimaryAgentLinkSchema,
  primaryAgentLinkAuditQuerySchema,
  primaryAgentLinkEmptyBodySchema,
  primaryAgentLinkKeyRotationSchema,
  primaryAgentMessageSchema,
  reissuePrimaryAgentLinkSchema,
  updatePrimaryAgentSchema,
  type CreateAccountLinkClaim,
  type MakeOwnAccountLink,
  type MakePrimaryAgentLink,
  type ReissuePrimaryAgentLink,
} from "@paperclipai/shared";
import { forbidden, notFound, unauthorized } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { PrimaryAgentLinkConflict, primaryAgentLinkService } from "../services/primary-agent-links.js";
import { handlePrimaryAgentLinkExchangeWithOutcome } from "../services/primary-agent-link-trust.js";
import { workloadIdentityService } from "../services/workload-identity.js";
import { validate } from "../middleware/validate.js";
import { accessService } from "../services/access.js";
import { isCloudSupportSession } from "../services/cloud-support-session.js";
import { agentPeerAccess, authorizationDeniedDetails, authorizationService } from "../services/authorization.js";
import { heartbeatService } from "../services/heartbeat.js";
import type { PrimaryAgentPolicy } from "./primary-agent-gates.js";
import { sendPrimaryAgentMessage } from "../services/primary-agent-messages.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { LOCAL_BOARD_USER_ID, listPrimaryAgents, primaryAgentService } from "../services/primary-agent.js";
import { assertBoard, assertCompanyAccess, hasCompanyAccess, isProfileLockedBoardKey } from "./authz.js";

/** Sign-up saves the email as the display name when none is given: never show that, or an address-like name. */
function displayNameOrNull(name: string | null, email: string | null): string | null {
  const trimmed = name?.trim() ?? "";
  if (!trimmed || trimmed.includes("@")) return null;
  if (email && trimmed.toLowerCase() === email.trim().toLowerCase()) return null;
  return trimmed;
}

const PRIMARY_AGENTS_ONLY = "Only a person's primary agent can do this. Other agents cannot, whoever they act for.";

export function primaryAgentRoutes(db: Db, primaryPolicy?: PrimaryAgentPolicy) {
  const router = Router();
  const svc = primaryAgentService(db);
  const access = accessService(db);
  /**
   * An agent passes only as the current primary agent of an active member of this company, on a standard
   * credential (authorization.ts, agentPeerAccess "contact"). Any other agent is refused, whoever it acts for.
   */
  async function assertPrimaryAgentCaller(req: Express.Request, companyId: string) {
    const actor = req.actor;
    if (actor.type !== "agent" || !actor.agentId || (actor.keyScope && actor.keyScope.kind !== "standard")
      || !await agentPeerAccess(db, actor, companyId, "contact")) {
      throw forbidden(PRIMARY_AGENTS_ONLY);
    }
    return actor.agentId;
  }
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
  // People only (listPrimaryAgents): active members with a user record, never the implicit local board account (the
  // product marks no other setup or service account). An email is never returned as a name, and an agent the actor
  // may not read is left out. Same audience as the company user directory: assertCompanyAccess also refuses a
  // restricted integration key. A primary agent reads the same list, to address another person's primary agent;
  // every other agent is refused. When the instance operator has set experimental.principalAgentIds, only listed
  // agents are listed.
  router.get("/companies/:companyId/primary-agents", async (req, res) => {
    const companyId = req.params.companyId as string;
    if (req.actor.type !== "agent") assertBoard(req);
    assertCompanyAccess(req, companyId);
    if (isProfileLockedBoardKey(req)) {
      throw forbidden("Profile-locked board API keys cannot list other people's primary agents", { code: "scope_denied" });
    }
    const callerAgentId = req.actor.type === "agent" ? await assertPrimaryAgentCaller(req, companyId) : null;
    // Two people can pick the same agent: leave out the caller's own agent, not only the caller's own row.
    const mine = req.actor.type === "board" && req.actor.userId ? await svc.get(companyId, req.actor.userId) : null;
    const rows = await listPrimaryAgents(db, companyId, {
      userId: req.actor.type === "board" ? req.actor.userId : null, agentId: callerAgentId ?? mine?.primaryAgentId,
    }, (await instanceSettingsService(db).getExperimental()).principalAgentIds);
    const visible: Array<{ userId: string; userName: string | null; agentId: string; conversationIssueId: string | null }> = [];
    for (const row of rows) {
      // The person's own choice (PUT .../primary-agent/me/listing): a primary agent they took off the list is shown to
      // nobody else. Read per person, like the read check below; it changes no ownership, conversation or message.
      if (!(await svc.get(companyId, row.userId)).listed) continue;
      const decision = await access.decide({ actor: req.actor, action: "agent:read",
        resource: { type: "agent", companyId, agentId: row.agentId } });
      if (!decision.allowed) continue;
      visible.push({ userId: row.userId, userName: displayNameOrNull(row.userName, row.userEmail), agentId: row.agentId,
        // The person's chat with that agent, for whoever may read it: a primary agent reads there what the other one works on.
        conversationIssueId: await readableConversationId(req, companyId, row.agentId, row.userId) });
    }
    res.json(visible);
  });
  // The agents the operator marks as principals' agents (experimental.principalAgentIds), limited to this company's
  // agents the actor may read, or null while the mark is unset. The sidebar uses this board-only list to filter
  // chat pins and Recents for company members, including those who are not instance admins.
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
  // A primary agent writes to another person's primary agent, named by the person (POST .../primary-agents/:userId/messages).
  // The server finds that agent and its chat with its person; the answer names neither, so a person's choice to leave
  // their primary agent off the list still hides who it is. The receiving agent is woken as for a comment.
  const heartbeat = heartbeatService(db);
  router.post("/companies/:companyId/primary-agents/:userId/messages", validate(primaryAgentMessageSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    const userId = req.params.userId as string;
    assertCompanyAccess(req, companyId);
    const senderId = await assertPrimaryAgentCaller(req, companyId);
    const receipt = await sendPrimaryAgentMessage(db, req.actor, {
      companyId, userId, body: req.body.body as string, idempotencyKey: req.body.idempotencyKey as string,
    });
    if (receipt.delivery) {
      const { agentId, conversationId, projectId } = receipt.delivery;
      // A refused wake (a paused agent, say) is logged, never the sender's error: the message is saved either way.
      await heartbeat.wakeup(agentId, {
        source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId: conversationId, commentId: receipt.commentId, mutation: "comment" },
        requestedByActorType: "agent", requestedByActorId: senderId,
        contextSnapshot: { issueId: conversationId, ...(projectId ? { projectId } : {}), taskId: conversationId,
          commentId: receipt.commentId, wakeCommentId: receipt.commentId, source: "issue.comment", wakeReason: "issue_commented" },
      }).catch((err: unknown) => {
        // Only the error's kind: a failed query's text can carry its parameters.
        const failure = err as { name?: unknown; status?: unknown; code?: unknown } | null;
        logger.warn({ companyId, commentId: receipt.commentId, error: {
          name: typeof failure?.name === "string" ? failure.name.slice(0, 80) : null,
          status: typeof failure?.status === "number" ? failure.status : null,
          code: typeof failure?.code === "string" ? failure.code.slice(0, 80) : null,
        } }, "primary agent message wake failed");
      });
    }
    res.status(receipt.replayed ? 200 : 201).json({ userId, commentId: receipt.commentId, replayed: receipt.replayed });
  });
  router.put("/companies/:companyId/primary-agent/me", validate(updatePrimaryAgentSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    const agentId = req.body.primaryAgentId as string;
    const agent = await db.query.agents.findFirst({ where: and(eq(agents.companyId, companyId), eq(agents.id, agentId)) });
    if (!agent) throw notFound("Agent not found");
    const decision = await access.decide({ actor: req.actor, action: "agent:read",
      resource: { type: "agent", companyId, agentId } });
    if (!decision.allowed) throw forbidden("Agent is outside this actor's authorization boundary");
    const choice = await primaryPolicy?.checkChoice(req, agent);
    // Everyone but an instance admin may not become a second owner: checked again under the agent's lock.
    const exclusive = !(await authorizationService(db).exemptFromPrimaryAgentRule(req.actor));
    res.json(await svc.set(companyId, req.actor.userId!, agentId, req.actor, { ...choice, exclusive }));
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

/**
 * Links between one person's primary agents in two companies (on one server or two). Instance admins make, list,
 * stop, restart and re-issue a company's halves; the person signed in stops and restarts their own. Never an
 * agent, never the assistant connection, and for the person's routes never an API key.
 */
export function primaryAgentLinkRoutes(db: Db) {
  const router = Router();
  const links = primaryAgentLinkService(db);
  const authorization = authorizationService(db);
  const codes = PRIMARY_AGENT_LINK_REFUSAL_CODES;

  async function assertLinkAdmin(req: Request, companyId: string) {
    if (req.actor.type === "none") throw unauthorized();
    const adminRequired = () => forbidden("Only an instance admin can manage primary agent links.", { code: codes.instanceAdminRequired });
    if (req.actor.type !== "board" || req.actor.source === "mcp_oauth") throw adminRequired();
    if (!await authorization.exemptFromPrimaryAgentRule(req.actor)) throw adminRequired();
    // An instance admin's board key still keeps to the company and the scope it was issued for.
    if (req.actor.source === "board_key" && ((req.actor.keyCompanyId && req.actor.keyCompanyId !== companyId) || req.actor.keyScopes)) {
      throw adminRequired();
    }
    await assertCompanyExists(companyId);
  }

  function signedInPerson(req: Request) {
    if (req.actor.type === "none") throw unauthorized();
    const source = req.actor.type === "board" ? req.actor.source : undefined;
    const signedIn = source === "session" || source === "cloud_tenant" || source === "local_implicit";
    // A Cloud support login acts as the owner, but a link reaches the owner's other accounts: it is not theirs to use.
    if (req.actor.type !== "board" || !signedIn || !req.actor.userId || isCloudSupportSession(req.actor)) {
      throw forbidden("Sign in to see and stop your own links. Agents and API keys cannot.", { code: codes.signedInPersonRequired });
    }
    return req.actor.userId;
  }

  async function assertCompanyExists(companyId: string) {
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(companyId)
      || !await db.query.companies.findFirst({ where: eq(companies.id, companyId) })) {
      throw notFound("Company not found");
    }
  }

  function conflictAnswer(res: Response, error: unknown) {
    if (!(error instanceof PrimaryAgentLinkConflict)) throw error;
    res.status(409).json({ error: error.message, code: error.code, link: error.link });
  }

  // The person signed in on the peer mints a single-use claim bound to their account, company and the other
  // origin. Never an agent or API key, and no instance admin makes a half.
  router.post("/companies/:companyId/primary-agent-account-links/claims", async (req, res) => {
    const userId = signedInPerson(req);
    const companyId = req.params.companyId as string;
    await assertCompanyExists(companyId);
    assertCompanyAccess(req, companyId);
    const body = createAccountLinkClaimSchema.parse(req.body) as CreateAccountLinkClaim;
    res.status(201).json(await links.createAccountLinkClaim(companyId, userId, body));
  });

  // The person's own account link: signed-in session only (never an agent or API key). One call on one server
  // writes both halves in one transaction; across two servers a claim token links them. The admin route below
  // stays for operators.
  router.post("/companies/:companyId/primary-agent-account-links", async (req, res) => {
    const userId = signedInPerson(req);
    const companyId = req.params.companyId as string;
    await assertCompanyExists(companyId);
    assertCompanyAccess(req, companyId);
    const body = makeOwnAccountLinkSchema.parse(req.body) as MakeOwnAccountLink;
    try {
      const result = await links.linkOwnAccount(companyId, userId, body);
      res.status(result.created ? 201 : 200).json(result);
    } catch (error) {
      conflictAnswer(res, error);
    }
  });

  router.post("/companies/:companyId/primary-agent-links", async (req, res) => {
    const companyId = req.params.companyId as string;
    await assertLinkAdmin(req, companyId);
    const body = makePrimaryAgentLinkSchema.parse(req.body) as MakePrimaryAgentLink;
    try {
      const result = await links.make(companyId, body, { userId: req.actor.userId ?? LOCAL_BOARD_USER_ID });
      res.status(result.created ? 201 : 200).json(result);
    } catch (error) {
      conflictAnswer(res, error);
    }
  });

  router.get("/companies/:companyId/primary-agent-links", async (req, res) => {
    const companyId = req.params.companyId as string;
    await assertLinkAdmin(req, companyId);
    const query = listPrimaryAgentLinksQuerySchema.parse(req.query);
    res.json({ links: await links.list(companyId, { userId: query.userId }) });
  });

  router.get("/companies/:companyId/primary-agent-links/audit", async (req, res) => {
    const companyId = req.params.companyId as string;
    await assertLinkAdmin(req, companyId);
    const query = primaryAgentLinkAuditQuerySchema.parse(req.query);
    res.json({ events: await links.audit(companyId, query) });
  });

  router.post("/companies/:companyId/primary-agent-links/:linkId/admin-stop", async (req, res) => {
    const companyId = req.params.companyId as string;
    await assertLinkAdmin(req, companyId);
    primaryAgentLinkEmptyBodySchema.parse(req.body ?? {});
    res.json(await links.stop(companyId, req.params.linkId as string, { kind: "admin", actorUserId: req.actor.userId ?? LOCAL_BOARD_USER_ID }));
  });

  router.post("/companies/:companyId/primary-agent-links/:linkId/admin-restart", async (req, res) => {
    const companyId = req.params.companyId as string;
    await assertLinkAdmin(req, companyId);
    primaryAgentLinkEmptyBodySchema.parse(req.body ?? {});
    res.json(await links.restart(companyId, req.params.linkId as string, { kind: "admin", actorUserId: req.actor.userId ?? LOCAL_BOARD_USER_ID }));
  });

  // The company's link signing keys: a planned rotation (begin, then complete once the next key has been published
  // 24 hours) or an emergency one. Beginning one says hello to the company's usable halves with the next key named.
  const linkKeys = workloadIdentityService(db, { purpose: "primary_agent_link" });
  router.post("/companies/:companyId/primary-agent-links/key-rotation", async (req, res) => {
    const companyId = req.params.companyId as string;
    await assertLinkAdmin(req, companyId);
    const { step } = primaryAgentLinkKeyRotationSchema.parse(req.body ?? {});
    const actor = { actorType: "user" as const, actorId: req.actor.userId ?? LOCAL_BOARD_USER_ID };
    const result = step === "begin" ? await linkKeys.beginRotation(companyId, actor)
      : step === "complete" ? await linkKeys.completeRotation(companyId, actor)
        : await linkKeys.emergencyRotation(companyId, actor);
    res.json({ step, keyId: result.keyId });
  });

  router.post("/companies/:companyId/primary-agent-links/:linkId/reissue", async (req, res) => {
    const companyId = req.params.companyId as string;
    await assertLinkAdmin(req, companyId);
    const body = reissuePrimaryAgentLinkSchema.parse(req.body ?? {}) as ReissuePrimaryAgentLink;
    try {
      res.json(await links.reissue(companyId, req.params.linkId as string, {
        peerServer: body.peer?.server, checkedAt: body.checkedAt, actorUserId: req.actor.userId ?? LOCAL_BOARD_USER_ID,
      }));
    } catch (error) {
      conflictAnswer(res, error);
    }
  });

  router.get("/companies/:companyId/primary-agent-links/me", async (req, res) => {
    const userId = signedInPerson(req);
    const companyId = req.params.companyId as string;
    await assertCompanyExists(companyId);
    res.json({ links: await links.listForPerson(companyId, userId) });
  });

  router.post("/companies/:companyId/primary-agent-links/me/:linkId/stop", async (req, res) => {
    const userId = signedInPerson(req);
    const companyId = req.params.companyId as string;
    await assertCompanyExists(companyId);
    primaryAgentLinkEmptyBodySchema.parse(req.body ?? {});
    // Another person's link answers 404, as one that does not exist.
    await links.stop(companyId, req.params.linkId as string, { kind: "person", actorUserId: userId, personUserId: userId });
    res.json({ links: await links.listForPerson(companyId, userId) });
  });

  router.post("/companies/:companyId/primary-agent-links/me/:linkId/restart", async (req, res) => {
    const userId = signedInPerson(req);
    const companyId = req.params.companyId as string;
    await assertCompanyExists(companyId);
    primaryAgentLinkEmptyBodySchema.parse(req.body ?? {});
    await links.restart(companyId, req.params.linkId as string, { kind: "person", actorUserId: userId, personUserId: userId });
    res.json({ links: await links.listForPerson(companyId, userId) });
  });

  return router;
}

/** Reads the exchange body as raw bytes, at most 128 KiB, before anything parses it. */
const exchangeBody = express.raw({ type: () => true, limit: PRIMARY_AGENT_LINK_EXCHANGE_MAX_BODY_BYTES });
function boundedExchangeBody(req: Request, res: Response, next: NextFunction) {
  exchangeBody(req, res, (error?: unknown) => {
    if (!error) return next();
    const tooLarge = (error as { type?: string }).type === "entity.too.large";
    res.status(tooLarge ? 413 : 400).json(tooLarge
      ? { error: "The request body is too large.", code: PRIMARY_AGENT_LINK_REFUSAL_CODES.bodyTooLarge }
      : { error: "The request body could not be read.", code: PRIMARY_AGENT_LINK_REFUSAL_CODES.envelopeInvalid });
  });
}

let unauthenticatedExchangeRefusals = 0;

/**
 * Calls from the other half of a link, authenticated only by the signed statement in their header (mounted before
 * the actor middleware, so no bearer is ever read as an agent key). Nothing is logged but the result code.
 */
export function primaryAgentLinkExchangeRoutes(db: Db) {
  const router = Router();
  router.post("/primary-agent-link-exchange", boundedExchangeBody, async (req, res) => {
    const outcome = await handlePrimaryAgentLinkExchangeWithOutcome(db, {
      assertion: req.header(PRIMARY_AGENT_LINK_ASSERTION_HEADER),
      rawBody: Buffer.isBuffer(req.body) ? req.body : null,
    });
    if (!outcome.authenticated) {
      unauthenticatedExchangeRefusals += 1;
      logger.info({ code: outcome.answer.json.code, unauthenticatedExchangeRefusals }, "primary agent link exchange refused");
    }
    res.status(outcome.answer.status).json(outcome.answer.json);
  });
  return router;
}

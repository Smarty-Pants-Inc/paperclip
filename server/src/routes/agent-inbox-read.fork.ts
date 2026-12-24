import type { Request } from "express";
import type { Db } from "@paperclipai/db";
import { forbidden, HttpError } from "../errors.js";
import type { accessService } from "../services/access.js";
import { authorizationDeniedDetails } from "../services/authorization.js";
import { logActivity } from "../services/index.js";
import { assertCompanyAccess, getActorInfo } from "./authz.js";

/**
 * Fork: the one authority for an agent reading another person's inbox view, shared by GET /api/agents/me/inboxes/:userId and
 * GET /api/agents/me/inbox/mine?userId=. The agent needs the inbox:read grant for that person (access.decide), its key must not be
 * a task bridge or skill test key, and its company access must stand. Every refusal records the agent, reason and verified member
 * (or "unverified") and raises a 403; every read writes one inbox.read_by_agent row.
 */
type AccessDecider = Pick<ReturnType<typeof accessService>, "decide" | "getMembership">;

function isTaskBridgeKeyActor(req: Request) {
  return req.actor.type === "agent" && req.actor.source === "agent_key" && req.actor.keyScope?.kind === "task_bridge";
}

function isSkillTestScopedActor(req: Request) {
  return req.actor.type === "agent" && req.actor.keyScope?.kind === "skill_test";
}

/** Whether the person is the user the calling agent's run acts for: that person's own view needs no grant. */
export function isAgentsResponsibleUser(req: Request, userId: string): boolean {
  return req.actor.type === "agent" && Boolean(req.actor.onBehalfOfUserId) && req.actor.onBehalfOfUserId === userId;
}

/** Resolves when the calling agent may read `targetUserId`'s inbox view; otherwise writes the denial row and throws a 403. */
export async function authorizeAgentInboxRead(
  db: Db, access: AccessDecider, req: Request, companyId: string, targetUserId: string,
): Promise<string> {
  const reader = getActorInfo(req);
  const recordDenial = async (reason: string) => {
    // Some refusals precede authorization. Never publish request text as a member identity.
    const member = await access.getMembership(companyId, "user", targetUserId);
    await logActivity(db, {
      companyId,
      actorType: "agent",
      actorId: reader.actorId,
      agentId: reader.agentId,
      runId: reader.runId,
      agentApiKeyId: reader.agentApiKeyId,
      action: "inbox.read_by_agent_denied",
      entityType: "user",
      entityId: member?.status === "active" ? member.principalId : "unverified",
      details: { reason },
    });
  };
  const refuse = async (reason: string, message: string, details?: ReturnType<typeof authorizationDeniedDetails>): Promise<never> => {
    await recordDenial(reason);
    throw forbidden(message, details);
  };
  if (isTaskBridgeKeyActor(req) || isSkillTestScopedActor(req)) {
    await refuse("key_scope", "This key cannot read inboxes");
  }
  // An agent acting for a person who is suspended or gone is refused by the company-access check, which the snapshot handler would
  // otherwise run outside this route's refusals: run it here so that refusal is on the record too (one row, then the same 403).
  try {
    assertCompanyAccess(req, companyId);
  } catch (error) {
    if (error instanceof HttpError && error.status === 403) {
      const code = (error.details as { code?: unknown } | null | undefined)?.code;
      await recordDenial(typeof code === "string" ? code.toLowerCase() : "company_access");
    }
    throw error;
  }
  const decision = await access.decide({
    actor: req.actor,
    action: "inbox:read",
    resource: { type: "company", companyId },
    scope: { userId: targetUserId },
  });
  if (!decision.allowed) await refuse(decision.reason, decision.explanation, authorizationDeniedDetails(decision));
  return decision.reason;
}

/** One inbox.read_by_agent row: whose inbox, read by which agent in which run, and how many items; no contents. */
export async function recordAgentInboxRead(db: Db, req: Request, companyId: string, targetUserId: string, itemCount: number,
  reason?: string): Promise<void> {
  const reader = getActorInfo(req);
  await logActivity(db, {
    companyId,
    actorType: "agent",
    actorId: reader.actorId,
    agentId: reader.agentId,
    runId: reader.runId,
    agentApiKeyId: reader.agentApiKeyId,
    action: "inbox.read_by_agent",
    entityType: "user",
    entityId: targetUserId,
    // Which right allowed it: a grant (its own reason), or the person's own switch in their chat turn (allow_owner_switch).
    details: { itemCount, ...(reason ? { reason } : {}) },
  });
}

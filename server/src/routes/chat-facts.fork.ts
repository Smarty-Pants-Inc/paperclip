import { createHash } from "node:crypto";
import { Router, type Response } from "express";
import { and, eq, gt, sql } from "drizzle-orm";
import { authSessions, companies, companyMemberships, type Db } from "@paperclipai/db";
import { isLastScreenOff } from "../last-screen-switch.fork.js";
import { findReadableOwnConversation } from "../services/agent-chat-read-state.js";
import { withFreshAuthorizationReads } from "../services/authorization-read-scope.js";
import { authorizationService, issueReadSqlCondition, type AuthorizationActor } from "../services/authorization.js";

const NO_COMPANY = "00000000-0000-0000-0000-000000000000";

/** The same bytes for the same answer, with no validator: nobody may keep it, or reuse it with a 304. */
function answer(res: Response, status: number, body: object) {
  res.status(status).setHeader("Cache-Control", "private, no-store");
  res.type("json").end(JSON.stringify(body));
}

/**
 * Ours. Six facts and nothing else, for a browser that holds a chat's last screen and may show it only on this answer:
 * who asks, the company, the agent and the chat that the address means now, that this person may read that chat, and
 * the sign-in they ask under. The rights are those of the chat's own first read (`GET …/chats/:agentRef/bootstrap`),
 * and an active membership besides, also for an administrator of the instance.
 *
 * Only a person signed in through a browser session gets an answer: no key, agent, support login or local operator.
 * Every other no is one and the same, after the same steps, whatever is missing. On a server that hasn't the last screen
 * switched on nobody gets an answer: after that 401 a browser deletes every last screen it holds, and saves none.
 *
 * The decision is one look at the database at one moment. It takes only the person and the session from the request:
 * what the server remembers of memberships and rights can be seconds old, and here a yes puts private text on a screen.
 */
export function chatFactsRoutes(db: Db) {
  const router = Router();

  router.get("/companies/by-prefix/:companyPrefix/chats/:agentRef/facts", async (req, res) => {
    const { type, source, userId, sessionId, supportSession } = req.actor;
    if (isLastScreenOff() || type !== "board" || source !== "session" || !userId || !sessionId || supportSession) {
      return answer(res, 401, { error: "Unauthorized" });
    }
    if (Object.keys(req.query).length > 0) return answer(res, 400, { error: "This read takes no query parameters" });
    const { agentRef } = req.params;
    // No company has a prefix with a zero byte in it, and the database takes none in a question.
    const companyPrefix = req.params.companyPrefix.includes("\0") ? "" : req.params.companyPrefix;

    const facts = await withFreshAuthorizationReads(() => db.transaction(async (tx) => {
      const [signedIn] = await tx.select({ member: companyMemberships })
        .from(authSessions)
        .leftJoin(companies, eq(companies.issuePrefix, companyPrefix.trim().toUpperCase()))
        .leftJoin(companyMemberships, and(eq(companyMemberships.companyId, companies.id),
          eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, authSessions.userId), eq(companyMemberships.status, "active")))
        .where(and(eq(authSessions.id, sessionId), eq(authSessions.userId, userId), gt(authSessions.expiresAt, sql`now()`)))
        .limit(1);
      if (!signedIn) return "signed out";
      const { member } = signedIn;
      const companyId = member?.companyId ?? NO_COMPANY;
      const actor: AuthorizationActor = { type, source, userId, companyIds: [companyId],
        memberships: member ? [{ companyId, membershipRole: member.membershipRole, status: "active" }] : [] };
      const { decide } = authorizationService(tx);
      const scope = await decide({ actor, action: "company_scope:read", resource: { type: "company", companyId } });
      const agents = await decide({ actor, action: "agent:read", resource: { type: "company", companyId } });
      const chat = await findReadableOwnConversation(tx, { companyId, userId, agentRef, readCondition: await issueReadSqlCondition(tx, actor) });
      return member && scope.allowed && agents.allowed && chat ? { userId, companyId, ...chat, mayRead: true } : null;
    }, { isolationLevel: "repeatable read", accessMode: "read only" }));

    // The server can remember a sign-in for a few seconds after it has ended in the database.
    if (facts === "signed out") return answer(res, 401, { error: "Unauthorized" });
    if (!facts) return answer(res, 404, { error: "Chat not found" });
    // Names this sign-in without telling its id. A new sign-in is a new session, and a sign-out ends it.
    const signIn = createHash("sha256").update(`chat-facts:${sessionId}`).digest("base64url");
    answer(res, 200, { ...facts, signIn });
  });

  return router;
}

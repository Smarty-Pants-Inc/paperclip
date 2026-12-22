import { Router } from "express";
import { companies, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { updatePrimaryAgentHandoverSchema, updatePrimaryAgentListingSchema } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { authorizationDeniedDetails, authorizationService } from "../services/authorization.js";
import { isCloudSupportSession } from "../services/cloud-support-session.js";
import { primaryAgentService } from "../services/primary-agent.js";
import { assertBoard, assertCompanyAccess, hasCompanyAccess } from "./authz.js";

/**
 * The person themself, signed in through the browser: a session, or a Cloud workspace session that is not Paperclip
 * staff's support login. Not an agent, a board key, an assistant connection or the implicit local board.
 */
function isSignedInPerson(actor: Express.Request["actor"]) {
  return actor.type === "board" && Boolean(actor.userId)
    && (actor.source === "session" || actor.source === "cloud_tenant") && !isCloudSupportSession(actor);
}

/**
 * A person's own switch to show or hide their primary agent in other people's SMARTIES list (the list
 * GET /companies/:companyId/primary-agents gives). Only the person, signed in, for their own row in a company where
 * they are an active member. There is no route for another person's row, an instance admin's included. Hidden changes
 * no ownership, conversation or message.
 */
export function primaryAgentListingRoutes(db: Db) {
  const router = Router();
  const svc = primaryAgentService(db);
  router.put("/companies/:companyId/primary-agent/me/listing", validate(updatePrimaryAgentListingSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    if (!isSignedInPerson(req.actor)) throw forbidden("Only you, signed in, can show or hide your Smarty in SMARTIES.");
    if (!hasCompanyAccess(req, companyId)
      || !req.actor.memberships?.some(membership => membership.companyId === companyId && membership.status === "active")) {
      throw forbidden("User does not have active company access");
    }
    if (!await db.query.companies.findFirst({ where: eq(companies.id, companyId) })) throw notFound("Company not found");
    res.json(await svc.setListed(companyId, req.actor.userId!, req.body.listed as boolean));
  });
  // The person's own choice for work somebody else's agent gives their main agent: start, wait or no. Same rule as
  // the listing: only the person, signed in, for their own row.
  router.put("/companies/:companyId/primary-agent/me/handover", validate(updatePrimaryAgentHandoverSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    if (!isSignedInPerson(req.actor)) throw forbidden("Only you, signed in, can choose what happens when others give your main agent work.");
    if (!hasCompanyAccess(req, companyId)
      || !req.actor.memberships?.some(membership => membership.companyId === companyId && membership.status === "active")) {
      throw forbidden("User does not have active company access");
    }
    if (!await db.query.companies.findFirst({ where: eq(companies.id, companyId) })) throw notFound("Company not found");
    res.json(await svc.setHandover(companyId, req.actor.userId!, req.body.handover));
  });
  // An instance admin may read another person's choice. No route sets it for them.
  router.get("/companies/:companyId/primary-agents/:userId/handover", async (req, res) => {
    assertBoard(req);
    const companyId = req.params.companyId as string;
    const userId = req.params.userId as string;
    assertCompanyAccess(req, companyId);
    const refusal = await authorizationService(db).decidePrimaryAgentAssignment({ actor: req.actor });
    if (refusal) throw forbidden("Only an instance admin can read another person's choice.", authorizationDeniedDetails(refusal));
    res.json({ userId, handover: (await svc.get(companyId, userId)).handover });
  });
  return router;
}

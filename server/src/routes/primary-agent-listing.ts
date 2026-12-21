import { Router } from "express";
import { companies, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { updatePrimaryAgentAnswersSchema, updatePrimaryAgentListingSchema } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { isCloudSupportSession } from "../services/cloud-support-session.js";
import { primaryAgentService } from "../services/primary-agent.js";
import { hasCompanyAccess } from "./authz.js";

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
  /**
   * The person's own switch: their primary agent may answer the cards and approvals that are theirs. Only the person,
   * signed in (a browser session, a Cloud workspace session that is not a support login, or the implicit local board's
   * own person), for their own row in a company where they are an active member. Off by default.
   */
  router.put("/companies/:companyId/primary-agent/me/answers", validate(updatePrimaryAgentAnswersSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    const signedIn = isSignedInPerson(req.actor)
      || (req.actor.type === "board" && req.actor.source === "local_implicit" && Boolean(req.actor.userId));
    if (!signedIn) throw forbidden("Only you, signed in, can let your primary agent answer your cards and approvals.");
    if (!hasCompanyAccess(req, companyId)
      || (req.actor.source !== "local_implicit"
        && !req.actor.memberships?.some(membership => membership.companyId === companyId && membership.status === "active"))) {
      throw forbidden("User does not have active company access");
    }
    if (!await db.query.companies.findFirst({ where: eq(companies.id, companyId) })) throw notFound("Company not found");
    res.json(await svc.setAnswersEnabled(companyId, req.actor.userId!, req.body.enabled as boolean));
  });
  return router;
}

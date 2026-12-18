import { Router } from "express";
import { agents, companies, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { updatePrimaryAgentSchema } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { accessService } from "../services/access.js";
import { authorizationDeniedDetails, authorizationService } from "../services/authorization.js";
import { primaryAgentService } from "../services/primary-agent.js";
import { assertBoard, hasCompanyAccess } from "./authz.js";

export function primaryAgentRoutes(db: Db) {
  const router = Router();
  const svc = primaryAgentService(db);
  const access = accessService(db);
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
    res.json(await svc.set(companyId, req.actor.userId!, agentId, req.actor, { whileCurrent: current }));
  });
  return router;
}

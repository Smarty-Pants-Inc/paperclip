import { Router } from "express";
import { agents, authUsers, companies, userCompanyPreferences, type Db } from "@paperclipai/db";
import { and, eq, isNotNull, ne } from "drizzle-orm";
import { updatePrimaryAgentSchema } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { accessService } from "../services/access.js";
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
  // Other people's main Smarties, for the sidebar's read-only list. Only the agent and its owner's display
  // name; an agent the actor may not read is left out, so the list never reveals more than the roster does.
  router.get("/companies/:companyId/primary-agents", async (req, res) => {
    assertBoard(req);
    const companyId = req.params.companyId as string;
    if (!hasCompanyAccess(req, companyId)) throw forbidden("User does not have access to this company");
    const rows = await db.select({
      userId: userCompanyPreferences.userId, userName: authUsers.name, agentId: agents.id, updatedAt: userCompanyPreferences.updatedAt,
    }).from(userCompanyPreferences)
      .innerJoin(agents, and(eq(agents.id, userCompanyPreferences.primaryAgentId), eq(agents.companyId, userCompanyPreferences.companyId)))
      .leftJoin(authUsers, eq(authUsers.id, userCompanyPreferences.userId))
      .where(and(eq(userCompanyPreferences.companyId, companyId), isNotNull(userCompanyPreferences.primaryAgentId),
        ne(agents.status, "terminated"), ne(userCompanyPreferences.userId, req.actor.userId ?? "")))
      .orderBy(agents.name);
    const visible: Array<{ userId: string; userName: string | null; agentId: string }> = [];
    for (const row of rows) {
      const decision = await access.decide({ actor: req.actor, action: "agent:read",
        resource: { type: "agent", companyId, agentId: row.agentId } });
      if (decision.allowed) visible.push({ userId: row.userId, userName: row.userName ?? null, agentId: row.agentId });
    }
    res.json(visible);
  });
  router.put("/companies/:companyId/primary-agent/me", validate(updatePrimaryAgentSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    const agentId = req.body.primaryAgentId as string;
    const agent = await db.query.agents.findFirst({ where: and(eq(agents.companyId, companyId), eq(agents.id, agentId)) });
    if (!agent) throw notFound("Agent not found");
    const decision = await access.decide({ actor: req.actor, action: "agent:read",
      resource: { type: "agent", companyId, agentId } });
    if (!decision.allowed) throw forbidden("Agent is outside this actor's authorization boundary");
    res.json(await svc.set(companyId, req.actor.userId!, agentId, req.actor));
  });
  return router;
}

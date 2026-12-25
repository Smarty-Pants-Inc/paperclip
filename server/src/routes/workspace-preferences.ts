import { Router, type Request } from "express";
import { agents, companies, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { updateWorkspacePreferenceSchema } from "@paperclipai/shared";
import { forbidden, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { workspacePreferenceService } from "../services/workspace-preferences.js";
import { assertBoard, assertPersonalCompanyAccess, hasCompanyAccess, personalCompanyReadScope } from "./authz.js";

export function workspacePreferenceRoutes(db: Db) {
  const router = Router();
  // A choice names a company's agent, so it is read only where its edit's company rule passes.
  const preferencesFor = (req: Request) => workspacePreferenceService(db, personalCompanyReadScope(req));
  const paths = ["/workspace-preferences/me", "/companies/:companyId/workspace-preferences/me"];
  router.use(paths, (req, res, next) => {
    assertBoard(req);
    if (!req.actor.userId) throw forbidden("User access required");
    res.setHeader("Cache-Control", "private, no-store");
    next();
  });
  router.get("/workspace-preferences/me", async (req, res) => {
    res.json(await preferencesFor(req).get(req.actor.userId!));
  });
  router.put("/companies/:companyId/workspace-preferences/me", validate(updateWorkspacePreferenceSchema), async (req, res) => {
    const companyId = req.params.companyId as string;
    // The company supplies authorized audit context, not ownership of this
    // personal setting. Viewers may change their own interface too.
    if (!hasCompanyAccess(req, companyId)) throw forbidden("User does not have access to this company");
    if (req.actor.source !== "local_implicit" && !req.actor.isInstanceAdmin
      && !req.actor.memberships?.some(member => member.companyId === companyId && member.status === "active")) {
      throw forbidden("User does not have active company access");
    }
    const requested = req.body.reasoningDisplay;
    // A board key keeps the full company rules, including scoped-key restrictions.
    if (requested) assertPersonalCompanyAccess(req, companyId);
    if (!await db.query.companies.findFirst({ where: eq(companies.id, companyId) })) throw notFound("Company not found");
    const agent = requested && await db.query.agents.findFirst({
      where: and(eq(agents.id, requested.agentId), eq(agents.companyId, companyId)), columns: { id: true },
    });
    if (requested && !agent) throw notFound("Agent not found");
    res.json(await preferencesFor(req).set(companyId, req.actor.userId!, {
      coordinatorWorkspaceEnabled: req.body.coordinatorWorkspaceEnabled,
      timeZone: req.body.timeZone,
      // The lookup matches the id in any letter case; keep the agent's own, so one agent has one entry.
      reasoningDisplay: requested && agent ? { ...requested, agentId: agent.id } : undefined,
    }));
  });
  return router;
}

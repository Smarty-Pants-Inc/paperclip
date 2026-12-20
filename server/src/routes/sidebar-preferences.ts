import { Router, type Request, type Response } from "express";
import type { Db } from "@paperclipai/db";
import { upsertCompanySidebarPreferenceSchema, upsertSidebarOrderPreferenceSchema } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { logActivity, sidebarPreferenceService } from "../services/index.js";
import { assertBoard, assertCompanyAccess, assertPersonalCompanyAccess, getActorInfo } from "./authz.js";

function requireBoardUserId(req: Request, res: Response): string | null {
  assertBoard(req);
  if (!req.actor.userId) {
    res.status(403).json({ error: "User context required" });
    return null;
  }
  return req.actor.userId;
}

export function sidebarPreferenceRoutes(db: Db) {
  const router = Router();
  const svc = sidebarPreferenceService(db);

  router.get("/sidebar-preferences/me", async (req, res) => {
    const userId = requireBoardUserId(req, res);
    if (!userId) return;
    res.json(await svc.getCompanyOrder(userId));
  });

  router.put("/sidebar-preferences/me", validate(upsertSidebarOrderPreferenceSchema), async (req, res) => {
    const userId = requireBoardUserId(req, res);
    if (!userId) return;
    res.json(await svc.upsertCompanyOrder(userId, req.body.orderedIds));
  });

  router.get("/companies/:companyId/sidebar-preferences/me", async (req, res) => {
    const companyId = req.params.companyId as string;
    assertCompanyAccess(req, companyId);
    const userId = requireBoardUserId(req, res);
    if (!userId) return;
    res.json({ ...await svc.getProjectOrder(companyId, userId), userId });
  });

  router.put(
    "/companies/:companyId/sidebar-preferences/me",
    validate(upsertCompanySidebarPreferenceSchema),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      const savingPins = req.body.pinnedNavigation !== undefined;
      if (savingPins) assertPersonalCompanyAccess(req, companyId);
      else assertCompanyAccess(req, companyId);
      const userId = requireBoardUserId(req, res);
      if (!userId) return;

      if (savingPins && req.body.expectedUserId !== userId) throw forbidden("The signed-in account changed");
      const result = savingPins
        ? await svc.savePins(companyId, userId, req.body.pinnedNavigation, req.body.importOnly ? null : req.body.expectedPinnedNavigation)
        : await svc.upsertProjectOrder(companyId, userId, req.body.orderedIds);
      if (!result) {
        const current = await svc.getProjectOrder(companyId, userId);
        // Late imports adopt the server list. Edits must reapply their change to it.
        if (req.body.importOnly) return res.json(current);
        return res.status(409).json({ error: "Pinned items changed", pinnedNavigation: current.pinnedNavigation });
      }
      const actor = getActorInfo(req);
      await logActivity(db, {
        companyId,
        actorType: actor.actorType,
        actorId: actor.actorId,
        agentId: actor.agentId,
        runId: actor.runId,
        agentApiKeyId: actor.agentApiKeyId,
        action: savingPins ? "sidebar_preferences.pins_updated" : "sidebar_preferences.project_order_updated",
        entityType: "company",
        entityId: companyId,
        // Personal shortcuts can refer to private tasks. Do not publish the pin list in company activity.
        details: savingPins ? { userId } : { userId, orderedIds: result.orderedIds },
      });
      res.json(result);
    },
  );

  return router;
}

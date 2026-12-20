import { Router, type Request, type Response } from "express";
import type { Db } from "@paperclipai/db";
import {
  navigationPinCompanyId,
  upsertSidebarNavigationPinsSchema,
  upsertSidebarOrderPreferenceSchema,
} from "@paperclipai/shared";
import { badRequest } from "../errors.js";
import { assertPersonalCompanyAccess } from "./recent-tasks.js";
import { validate } from "../middleware/validate.js";
import { logActivity, sidebarPreferenceService } from "../services/index.js";
import { assertAuthenticated, assertBoard, assertCompanyAccess, getActorInfo } from "./authz.js";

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
  const logChange = async (req: Request, companyId: string, action: string, details: Record<string, unknown>) => {
    const actor = getActorInfo(req);
    await logActivity(db, {
      companyId,
      actorType: actor.actorType,
      actorId: actor.actorId,
      agentId: actor.agentId,
      runId: actor.runId,
      agentApiKeyId: actor.agentApiKeyId,
      action,
      entityType: "company",
      entityId: companyId,
      details,
    });
  };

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
    res.json(await svc.getProjectOrder(companyId, userId));
  });

  router.put(
    "/companies/:companyId/sidebar-preferences/me",
    validate(upsertSidebarOrderPreferenceSchema),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      assertCompanyAccess(req, companyId);
      const userId = requireBoardUserId(req, res);
      if (!userId) return;

      const result = await svc.upsertProjectOrder(companyId, userId, req.body.orderedIds);
      await logChange(req, companyId, "sidebar_preferences.project_order_updated", { userId, orderedIds: result.orderedIds });
      res.json(result);
    },
  );

  // Pins are personal navigation state, like Recents: an active member, a viewer too, keeps their own list.
  const assertPinsAccess = (req: Request, companyId: string) => {
    assertAuthenticated(req);
    assertPersonalCompanyAccess(req, companyId);
  };

  router.get("/companies/:companyId/sidebar-preferences/me/navigation-pins", async (req, res) => {
    const companyId = req.params.companyId as string;
    assertPinsAccess(req, companyId);
    const userId = requireBoardUserId(req, res);
    if (!userId) return;
    res.json(await svc.getNavigationPins(companyId, userId));
  });

  router.put(
    "/companies/:companyId/sidebar-preferences/me/navigation-pins",
    validate(upsertSidebarNavigationPinsSchema),
    async (req, res) => {
      const companyId = req.params.companyId as string;
      assertPinsAccess(req, companyId);
      const userId = requireBoardUserId(req, res);
      if (!userId) return;
      const pins = req.body.pins as string[];
      const foreign = pins.find(pin => {
        const pinCompanyId = navigationPinCompanyId(pin);
        return pinCompanyId !== null && pinCompanyId !== companyId.toLowerCase();
      });
      if (foreign) throw badRequest("A pin names another company", { pin: foreign });

      const result = await svc.upsertNavigationPins(companyId, userId, pins, req.body.expected as string[] | null | undefined);
      if (!result.saved) {
        res.status(409).json({ error: "The pins changed since this list was read", current: result.current });
        return;
      }
      await logChange(req, companyId, "sidebar_preferences.navigation_pins_updated", { userId, count: result.value.pins?.length ?? 0 });
      res.json(result.value);
    },
  );

  return router;
}

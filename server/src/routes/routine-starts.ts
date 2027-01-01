import { Router, type Request } from "express";
import { z } from "zod";
import { and, eq, inArray } from "drizzle-orm";
import { userCompanyPreferences, type Db } from "@paperclipai/db";
import { unprocessable } from "../errors.js";
import { authorizationService, issueReadSqlCondition } from "../services/authorization.js";
import { connectionManagementService } from "../services/connection-management.js";
import { accessService } from "../services/index.js";
import { isKnownTimeZone, ROUTINE_START_MAX_PAGE, routineStartsService, type RoutineStartsReader } from "../services/routine-starts.js";
import { workspacePreferenceService } from "../services/workspace-preferences.js";
import { assertBoard, assertCompanyAccess } from "./authz.js";
import { boardMayAssignTasksOnRead, writesInCompany } from "./routine-authz.js";

const listQuerySchema = z.object({ timeZone: z.string().trim().min(1).max(100).optional() });
const activityQuerySchema = listQuerySchema.extend({
  day: z.string().regex(/^\d{4}-\d{2}-\d{2}$/).optional(),
  cursor: z.string().max(100).optional(),
  limit: z.coerce.number().int().min(1).max(ROUTINE_START_MAX_PAGE).optional(),
});

/**
 * Everything in a company that starts by itself, and what came of it, for a
 * person's page. Reads only, so nothing is logged. Switching a start on or off
 * stays with the routes that own it: `PATCH /routine-triggers/:id`, and those
 * of the GitHub connection.
 */
export function routineStartRoutes(db: Db) {
  const router = Router();
  const access = accessService(db);
  const authorization = authorizationService(db);
  const connections = connectionManagementService(db);
  const svc = routineStartsService(db);

  async function readerFor(req: Request, companyId: string): Promise<RoutineStartsReader> {
    const full = req.actor.source === "local_implicit" || req.actor.isInstanceAdmin === true;
    const [issueReadCondition, changesRoutines, connectionRead, managesConnections] = await Promise.all([
      issueReadSqlCondition(db, req.actor),
      boardMayAssignTasksOnRead(access, req, companyId),
      // The same rule as the list of the company's chat connections.
      connections.capability(req.actor, "connections:read", { type: "connection_management", companyId, purpose: "chat",
        operation: "GET /companies/:companyId/routine-starts", readOnly: true }, { mutation: false }),
      full || (req.actor.userId ? access.hasPermission(companyId, "user", req.actor.userId, "tools:manage_connections") : false),
    ]);
    return {
      issueReadCondition, changesRoutines, seesConnections: connectionRead.allowed,
      changesConnections: managesConnections && writesInCompany(req, companyId),
      async changesRoutinesOf(agentIds) {
        if (!changesRoutines) return new Set();
        // A routine of somebody else's main agent is that person's to change. Few agents are one, so ask only about those.
        const mainAgents = agentIds.length ? await db.selectDistinct({ id: userCompanyPreferences.primaryAgentId }).from(userCompanyPreferences)
          .where(and(eq(userCompanyPreferences.companyId, companyId), inArray(userCompanyPreferences.primaryAgentId, agentIds))) : [];
        const denied = await Promise.all(mainAgents.map(async ({ id }) =>
          await authorization.decidePrimaryAgentControl({ actor: req.actor, action: "tasks:assign", companyId, agentId: id! }) ? id : null));
        return new Set(agentIds.filter((agentId) => !denied.includes(agentId)));
      },
    };
  }

  /** The one asked for, else the person's own, else UTC. */
  async function timeZoneFor(req: Request, asked: string | undefined) {
    const zone = asked ?? (req.actor.userId ? (await workspacePreferenceService(db).get(req.actor.userId)).timeZone : null) ?? "UTC";
    if (!isKnownTimeZone(zone)) throw unprocessable(`Unknown time zone: ${zone}`);
    return zone;
  }

  router.get("/companies/:companyId/routine-starts", async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoard(req);
    assertCompanyAccess(req, companyId);
    const query = listQuerySchema.parse(req.query);
    const [reader, timeZone] = await Promise.all([readerFor(req, companyId), timeZoneFor(req, query.timeZone)]);
    res.json(await svc.list(companyId, reader, timeZone));
  });

  router.get("/companies/:companyId/routine-starts/:startId/activity", async (req, res) => {
    const companyId = req.params.companyId as string;
    assertBoard(req);
    assertCompanyAccess(req, companyId);
    const query = activityQuerySchema.parse(req.query);
    const startId = z.string().guid().parse(req.params.startId);
    const [reader, timeZone] = await Promise.all([readerFor(req, companyId), timeZoneFor(req, query.timeZone)]);
    res.json(await svc.activity(companyId, startId, reader, { ...query, timeZone }));
  });

  return router;
}

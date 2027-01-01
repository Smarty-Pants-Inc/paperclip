import { Router } from "express";
import { lockAgentChange } from "../lib/agent-start-gate.js";
import { agents, companyMemberships, principalPermissionGrants, type Db } from "@paperclipai/db";
import { updateAgentPermissionGrantSchema, isUuidLike } from "@paperclipai/shared";
import { and, eq, ne, sql } from "drizzle-orm";
import { agentPermissionsAreLowTrust } from "../services/trust-preset-resolver.js";
import { badRequest, conflict, forbidden, notFound } from "../errors.js";
import { validate } from "../middleware/validate.js";
import { accessService } from "../services/access.js";
import { logActivity, publishActivity, type ActivityPublication } from "../services/activity-log.js";
import { invalidatePermissionGrantReadCache } from "../services/membership-read-cache.js";
import { isHiringManagerOf } from "../services/hiring-manager.js";
import { INBOX_READ_PERMISSION } from "../services/inbox-read-grant-scope.js";
import { assertAgentInteraction } from "../services/agent-interaction-policy.js";
import { assertAuthenticated, assertBoard, assertCompanyAccess, getActorInfo, hasCompanyAccess } from "./authz.js";
import { assertMayControlPrimaryAgent } from "./primary-agent-gates.js";

export function agentPermissionGrantRoutes(db: Db) {
  const router = Router();

  router.patch("/agents/:id/permission-grants", validate(updateAgentPermissionGrantSchema), async (req, res) => {
    assertAuthenticated(req);
    if (req.actor.type !== "agent") assertBoard(req);
    const id = req.params.id as string;
    if (!isUuidLike(id)) throw badRequest("Agent ID must be a UUID");
    const { permissionKey, enabled } = req.body;
    const slots = permissionKey === "run_slots:manage";
    if (slots && (req.actor.type !== "board" || req.actor.source === "mcp_oauth" ||
        (req.actor.source !== "local_implicit" && !req.actor.isInstanceAdmin))) {
      throw forbidden("Only an instance admin can delegate instance run slots");
    }
    const scope = slots && enabled ? { instanceWide: true } : null;
    const publications: ActivityPublication[] = [];
    const result = await db.transaction(async (tx) => {
      // Take the instance lock before either agent row: granting to a manager and report concurrently
      // can otherwise leave the first transaction waiting on a row held by the second.
      if (slots) await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('paperclip:run-slots:delegate', 0))`);
      await lockAgentChange(tx, id);
      const agent = await tx.select({ id: agents.id, companyId: agents.companyId, status: agents.status, reportsTo: agents.reportsTo, permissions: agents.permissions })
        .from(agents).where(eq(agents.id, id)).for("update").then(rows => rows[0]);
      if (!agent || !hasCompanyAccess(req, agent.companyId)) throw notFound("Agent not found");
      assertCompanyAccess(req, agent.companyId);
      const txDb = tx as unknown as Db;
      // What another person's primary agent may do is theirs to change.
      await assertMayControlPrimaryAgent(txDb, req, { companyId: agent.companyId, agentId: agent.id });
      const access = accessService(txDb);
      // Besides the Board, the agent that hired a direct report may change its
      // grants, and may enable only a permission it holds itself, unscoped.
      const manager = await isHiringManagerOf(txDb, req.actor, agent) ? getActorInfo(req) : null;
      if (!manager) assertBoard(req);
      if (manager) {
        // A person's interaction settings (canConfigureOtherAgents) still bind a manager.
        await assertAgentInteraction(txDb, { companyId: agent.companyId, actorAgentId: manager.agentId, operation: "configure", targetAgentId: agent.id });
        // A Retry grant acts for the person who saved it, so only a person grants it.
        if (enabled && permissionKey === "tasks:retry") throw forbidden("Board access required: only a board user can grant tasks:retry");
        // Reading other people's inboxes is a person's decision: a manager never passes it on.
        if (enabled && permissionKey === INBOX_READ_PERMISSION) throw forbidden("Board access required: only a board user can grant inbox:read");
        if (enabled && !await access.hasPermission(agent.companyId, "agent", manager.actorId, permissionKey)) {
          throw forbidden(`A manager can grant only a permission it holds itself with no narrower scope: ${permissionKey}`);
        }
      } else if (req.actor.source !== "local_implicit"
        && !await access.canUser(agent.companyId, req.actor.userId, "users:manage_permissions")) {
        throw forbidden("Missing permission: users:manage_permissions");
      }
      if (enabled) {
        if (agent.status === "pending_approval" || agent.status === "terminated") {
          throw conflict("Cannot grant permissions to an unapproved or terminated agent");
        }
        const membership = await tx.select().from(companyMemberships).where(and(
          eq(companyMemberships.companyId, agent.companyId),
          eq(companyMemberships.principalType, "agent"),
          eq(companyMemberships.principalId, agent.id),
        )).for("update").then(rows => rows[0]);
        if (!membership || membership.status !== "active") {
          throw conflict("Agent company membership is not active");
        }
        if (slots) {
          if (agentPermissionsAreLowTrust(agent.companyId, agent.permissions)) throw forbidden("A low-trust agent cannot manage run slots");
          // Only one company may hold grants. Do not reveal the identity or company of any delegate.
          const g = principalPermissionGrants;
          const [other] = await tx.select({ id: g.id }).from(g).where(and(eq(g.principalType, "agent"), eq(g.permissionKey, permissionKey),
            ne(g.companyId, agent.companyId))).limit(1);
          if (other) throw conflict("Revoke the existing run slot delegation before granting another");
        }
        if (permissionKey === INBOX_READ_PERMISSION) {
          // This route writes an unscoped grant. Never widen an existing one: a scoped (or unreadable) grant stays
          // as it is until a person revokes it.
          const existing = await tx.select({ scope: principalPermissionGrants.scope }).from(principalPermissionGrants).where(and(
            eq(principalPermissionGrants.companyId, agent.companyId),
            eq(principalPermissionGrants.principalType, "agent"),
            eq(principalPermissionGrants.principalId, agent.id),
            eq(principalPermissionGrants.permissionKey, permissionKey),
          )).for("update").then((rows) => rows[0] ?? null);
          if (existing && existing.scope !== null) {
            throw conflict("inbox:read is already granted with a narrower scope; revoke it first to grant it to every member");
          }
        }
        await tx.insert(principalPermissionGrants).values({
          companyId: agent.companyId, principalType: "agent", principalId: agent.id,
          permissionKey, scope, grantedByUserId: req.actor.userId ?? null,
        }).onConflictDoUpdate({
          target: [principalPermissionGrants.companyId, principalPermissionGrants.principalType,
            principalPermissionGrants.principalId, principalPermissionGrants.permissionKey],
          // A manager keeps the person who saved an existing grant on record.
          set: { scope, ...(manager ? {} : { grantedByUserId: req.actor.userId ?? null }), updatedAt: new Date() },
        });
      } else {
        await tx.delete(principalPermissionGrants).where(and(
          eq(principalPermissionGrants.companyId, agent.companyId),
          eq(principalPermissionGrants.principalType, "agent"),
          eq(principalPermissionGrants.principalId, agent.id),
          eq(principalPermissionGrants.permissionKey, permissionKey),
        ));
      }
      await logActivity(txDb, {
        companyId: agent.companyId,
        ...(manager
          ? { actorType: "agent", actorId: manager.actorId, agentId: manager.agentId, runId: manager.runId, agentApiKeyId: manager.agentApiKeyId }
          : { actorType: "user", actorId: req.actor.userId ?? "board" }),
        action: "agent.permission_grant_updated", entityType: "agent", entityId: agent.id,
        details: { permissionKey, enabled, ...(slots ? { scope } : {}) },
      }, publications);
      return { agentId: agent.id, companyId: agent.companyId, permissionKey, enabled };
    });
    invalidatePermissionGrantReadCache(db, {
      companyId: result.companyId,
      principalType: "agent",
      principalId: result.agentId,
    });
    for (const publication of publications) publishActivity(publication);
    res.json(result);
  });

  return router;
}

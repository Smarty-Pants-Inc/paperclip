import type { Request } from "express";
import { and, eq, inArray } from "drizzle-orm";
import { toolConnections, type Db } from "@paperclipai/db";
import { accessService } from "../../access.js";
import { connectionManagementService, responsibleConnectionUser } from "../../connection-management.js";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** The connection ids a row names: its entity, for a connection's own row, and `details.connectionId`. */
function connectionIdsNamed(row: { entityType: string; entityId: string; details?: unknown }): string[] {
  const named = row.entityType === "tool_connection" ? [row.entityId] : [];
  const details = row.details;
  if (details && typeof details === "object" && typeof (details as { connectionId?: unknown }).connectionId === "string") {
    named.push((details as { connectionId: string }).connectionId);
  }
  return [...new Set(named.map((id) => id.toLowerCase()).filter((id) => UUID.test(id)))];
}

// Whether the reader manages this company's connections: the rule isToolConnectionManagerQuiet applies in
// routes/tool-access.ts, which decides who sees a draft connection in the connection list.
async function managesConnections(db: Db, actor: Request["actor"], companyId: string): Promise<boolean> {
  if (actor.type === "agent") {
    return (await connectionManagementService(db).capability(actor, "connections:configure", {
      type: "connection_management", companyId, connectionId: undefined, selfServiceUserId: undefined, readOnly: false,
      operation: "configure",
    })).allowed;
  }
  if (actor.type !== "board") return false;
  if (actor.source === "local_implicit" || actor.isInstanceAdmin) return true;
  const membership = actor.memberships?.find((item) => item.companyId === companyId);
  if (!membership || membership.status !== "active" || membership.membershipRole === "viewer") return false;
  if (membership.membershipRole === "owner" || membership.membershipRole === "admin") return true;
  const userId = responsibleConnectionUser(actor);
  return Boolean(userId && await accessService(db).hasPermission(companyId, "user", userId, "tools:manage_connections"));
}

/**
 * Leaves out the activity rows that name a draft connection the reader cannot see. A draft connection is shown only to
 * those who manage connections and to the person who made it (filterVisibleToolConnections); its rows name it by its
 * full id, as the entity of a `tool_connection` row or as `details.connectionId` (for example
 * `tool_connection.grant_revoked`), so the feed follows the same rule. Other rows are unchanged, and a page with no
 * such row reads nothing more.
 */
export async function withoutHiddenDraftConnectionActivity<T extends { entityType: string; entityId: string; details?: unknown }>(
  db: Db,
  actor: Request["actor"],
  companyId: string,
  rows: T[],
): Promise<T[]> {
  if (rows.length === 0) return rows;
  const named = rows.map(connectionIdsNamed);
  const ids = [...new Set(named.flat())];
  if (ids.length === 0) return rows;
  const drafts = await db.select({ id: toolConnections.id, createdByUserId: toolConnections.createdByUserId }).from(toolConnections)
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.status, "draft"), inArray(toolConnections.id, ids)));
  if (drafts.length === 0) return rows;
  if (await managesConnections(db, actor, companyId)) return rows;
  const userId = responsibleConnectionUser(actor);
  const hidden = new Set(drafts.filter((draft) => !userId || draft.createdByUserId !== userId).map((draft) => draft.id));
  if (hidden.size === 0) return rows;
  return rows.filter((_, index) => !named[index]!.some((id) => hidden.has(id)));
}

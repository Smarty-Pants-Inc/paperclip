import { and, eq, sql } from "drizzle-orm";
import { toolAccessAuditEvents, toolConnections, toolProfiles } from "@paperclipai/db";
import type { ConnectionManagementContext } from "../../connection-management.js";
import type { ToolAccessMutationDb } from "../types.js";

// Fork: a deleted access profile leaves no row, so a refresh could not tell it from a profile that never existed. The
// audit event of the deletion tells them apart. It is not kept in the connection's config, because sign-in, token
// refresh and settings writers replace that config from an earlier read. Audit events are only ever added.
const ACTION = "connection_access_profile.deleted";

type AccessProfile = Pick<typeof toolProfiles.$inferSelect, "id" | "companyId" | "profileKey">;

/**
 * The connection whose access profile this is, or null for any other profile. Call it before the profile is locked: a
 * refresh locks the connection first, then the profile.
 */
export async function lockAccessProfileConnection(tx: ToolAccessMutationDb, profile: AccessProfile): Promise<string | null> {
  const [connection] = await tx.select({ id: toolConnections.id }).from(toolConnections)
    .where(and(eq(toolConnections.companyId, profile.companyId), sql`'app:' || ${toolConnections.id}::text = ${profile.profileKey}`))
    .for("key share");
  return connection?.id ?? null;
}

/** Records the deletion in the caller's transaction, so that it stands exactly when the profile is gone. */
export async function recordAccessProfileDeleted(
  tx: ToolAccessMutationDb, profile: AccessProfile, connectionId: string, by: ConnectionManagementContext["audit"] | undefined,
) {
  await tx.insert(toolAccessAuditEvents).values({
    companyId: profile.companyId, connectionId, action: ACTION, outcome: "success", reasonCode: "access_profile_deleted",
    actorType: by?.actorType ?? "system", actorId: by?.actorId ?? null, details: { profileId: profile.id },
  });
}

export async function wasAccessProfileDeleted(client: ToolAccessMutationDb, connection: { id: string; companyId: string }): Promise<boolean> {
  const [event] = await client.select({ id: toolAccessAuditEvents.id }).from(toolAccessAuditEvents)
    .where(and(eq(toolAccessAuditEvents.connectionId, connection.id), eq(toolAccessAuditEvents.companyId, connection.companyId), eq(toolAccessAuditEvents.action, ACTION)))
    .limit(1);
  return Boolean(event);
}

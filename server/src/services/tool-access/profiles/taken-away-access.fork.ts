import { and, eq, sql } from "drizzle-orm";
import { connectionGrants, toolAccessAuditEvents, toolConnectionInstalls, toolConnections, toolProfiles } from "@paperclipai/db";
import type { ConnectionManagementContext } from "../../connection-management.js";
import { hasAgentAccessConfiguredMarker } from "../connection-access-boundary.js";
import { oauthConfig } from "../oauth/metadata.js";
import type { ToolAccessMutationDb } from "../types.js";

// Fork: access that a person took away stays off until a person gives it back or adds the app again.
//
// A deleted access profile leaves no row, so nothing could tell it from a profile that never existed. The audit event
// of the deletion tells them apart. It is not kept in the connection's config, because sign-in, token refresh and
// settings writers replace that config from an earlier read. Audit events are only ever added.
const ACTION = "connection_access_profile.deleted";

type Reader = Pick<ToolAccessMutationDb, "select">;
type AccessProfile = Pick<typeof toolProfiles.$inferSelect, "id" | "companyId" | "profileKey">;
type Connection = Pick<typeof toolConnections.$inferSelect, "id" | "companyId" | "config">;

/**
 * The connection whose access profile this is, or null for any other profile. Call it before the profile is locked: a
 * refresh locks the connection first, then the profile, and recording the deletion needs the connection too.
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

/** What the connection's own access profile says. "never_saved" also covers a deletion that left no trace at all. */
export async function savedConnectionAccess(client: Reader, connection: Connection): Promise<"in_force" | "taken_away" | "never_saved"> {
  const [profile] = await client.select({ status: toolProfiles.status }).from(toolProfiles)
    .where(and(eq(toolProfiles.companyId, connection.companyId), eq(toolProfiles.profileKey, `app:${connection.id}`)))
    .limit(1);
  if (profile) return profile.status === "active" ? "in_force" : "taken_away";
  const [deletion] = await client.select({ id: toolAccessAuditEvents.id }).from(toolAccessAuditEvents)
    .where(and(eq(toolAccessAuditEvents.connectionId, connection.id), eq(toolAccessAuditEvents.companyId, connection.companyId), eq(toolAccessAuditEvents.action, ACTION)))
    .limit(1);
  if (deletion) return "taken_away";
  // A server without that event may have deleted it. Whoever saves agents for an app saves its profile with them, and
  // removing the app clears both, so saved agents without a profile mean that the profile was deleted.
  if (!hasAgentAccessConfiguredMarker(connection.config)) return "never_saved";
  const [install] = await client.select({ id: toolConnectionInstalls.id }).from(toolConnectionInstalls)
    .where(and(eq(toolConnectionInstalls.companyId, connection.companyId), eq(toolConnectionInstalls.connectionId, connection.id)))
    .limit(1);
  return install ? "taken_away" : "never_saved";
}

/**
 * A shared sign-in that ended turns the connection back into a draft, just like an app that is being added. True when
 * this draft is such a connection and has saved access: signing in again must then leave that access as it is.
 */
export async function reconnectKeepsAccess(
  client: Reader, connection: Connection & Pick<typeof toolConnections.$inferSelect, "status">,
): Promise<boolean> {
  if (connection.status !== "draft") return false;
  if (!oauthConfig(connection).reauthorizationRequiredAt) {
    // The connection itself is not marked when its shared grant is what ended; the grant is, on every version.
    const [ended] = await client.select({ id: connectionGrants.id }).from(connectionGrants)
      .where(and(eq(connectionGrants.companyId, connection.companyId), eq(connectionGrants.connectionId, connection.id),
        eq(connectionGrants.kind, "organization"), eq(connectionGrants.status, "needs_reauthorization")))
      .limit(1);
    if (!ended) return false;
  }
  return await savedConnectionAccess(client, connection) !== "never_saved";
}

/** The config to save with the new sign-in: without the mark of the ended one and without the setup's note to finish. */
export function configAfterReconnect(config: Record<string, unknown>): Record<string, unknown> {
  const { mcpPreserveAccess: _finish, ...rest } = config;
  const { reauthorizationRequiredAt: _ended, ...oauth } = oauthConfig({ config });
  return { ...rest, oauth };
}

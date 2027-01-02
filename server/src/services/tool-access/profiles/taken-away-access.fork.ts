import { and, eq, inArray, sql } from "drizzle-orm";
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

/** What a connection's own access profile says. "never_saved" also covers a deletion that left no trace at all. */
type SavedAccess = "in_force" | "taken_away" | "never_saved";

/**
 * The same answer for many connections, from what the caller has already read of each: the status of its access profile
 * (none: it has no such profile), whether its access was ever configured, and whether anyone has it installed. Only a
 * connection without a profile needs one more read, and all of them share it.
 */
export async function savedAccessOfConnections(client: Reader, companyId: string, connections: ReadonlyArray<{
  id: string; profileStatus: string | undefined; agentAccessConfigured: boolean; hasInstalls: boolean;
}>): Promise<Map<string, SavedAccess>> {
  // A server without the audit event may have deleted the profile. Whoever saves agents for an app saves its profile with
  // them, and removing the app clears both, so saved agents without a profile mean that the profile was deleted.
  const deletedEarlier = (connection: (typeof connections)[number]) => connection.agentAccessConfigured && connection.hasInstalls;
  const unknown = connections.filter((connection) => connection.profileStatus === undefined && !deletedEarlier(connection)).map(({ id }) => id);
  const deletions = unknown.length === 0 ? [] : await client.select({ connectionId: toolAccessAuditEvents.connectionId }).from(toolAccessAuditEvents)
    .where(and(inArray(toolAccessAuditEvents.connectionId, unknown), eq(toolAccessAuditEvents.companyId, companyId), eq(toolAccessAuditEvents.action, ACTION)))
    .groupBy(toolAccessAuditEvents.connectionId);
  const deleted = new Set(deletions.map((deletion) => deletion.connectionId));
  return new Map(connections.map((connection) => [connection.id,
    connection.profileStatus !== undefined ? (connection.profileStatus === "active" ? "in_force" : "taken_away")
      : deletedEarlier(connection) || deleted.has(connection.id) ? "taken_away" : "never_saved"]));
}

export async function savedConnectionAccess(client: Reader, connection: Connection): Promise<SavedAccess> {
  const [profile] = await client.select({ status: toolProfiles.status }).from(toolProfiles)
    .where(and(eq(toolProfiles.companyId, connection.companyId), eq(toolProfiles.profileKey, `app:${connection.id}`)))
    .limit(1);
  const agentAccessConfigured = hasAgentAccessConfiguredMarker(connection.config);
  const [install] = profile || !agentAccessConfigured ? [] : await client.select({ id: toolConnectionInstalls.id }).from(toolConnectionInstalls)
    .where(and(eq(toolConnectionInstalls.companyId, connection.companyId), eq(toolConnectionInstalls.connectionId, connection.id)))
    .limit(1);
  const saved = await savedAccessOfConnections(client, connection.companyId,
    [{ id: connection.id, profileStatus: profile?.status, agentAccessConfigured, hasInstalls: Boolean(install) }]);
  return saved.get(connection.id)!;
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

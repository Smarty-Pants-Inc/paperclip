import { and, eq, inArray, or, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  toolConnectionInstalls,
  toolConnections,
  toolProfileBindings,
  toolProfiles,
} from "@paperclipai/db";
import { isConnectionAccessProfile } from "../tool-profile-binding-precedence.js";
import { savedAccessOfConnections } from "./profiles/taken-away-access.fork.js";

type ReadDb = Pick<Db, "select">;

export type ConnectionAccessBoundary = {
  installedForAgent: boolean;
  /** A company-wide install target names this company, so every agent inherits it. */
  companyWideInstalled: boolean;
  /** A direct install target names this agent. */
  agentTargetInstalled: boolean;
  hasAnyInstalls: boolean;
  agentAccessConfigured: boolean;
  hasManagedProfile: boolean;
  hasUnboundManagedProfile: boolean;
  requiresInstall: boolean;
  /**
   * The connection's own access rules decide, so a permission for all tools does not open it. Fork: rules that a person
   * archived or deleted still count as rules: the connection is off, not one that never had any.
   */
  governedByAccessRules: boolean;
};

export type KnownConnectionAccessMeta = {
  transport: string | null;
  agentAccessConfigured: boolean;
};

export function hasAgentAccessConfiguredMarker(config: unknown): boolean {
  if (!config || typeof config !== "object" || Array.isArray(config)) return false;
  const record = config as Record<string, unknown>;
  return record.agentAccessConfigured === true || record.mcpAgentAccessConfigured === true;
}

export function agentAccessConfiguredSql() {
  return sql<boolean>`coalesce((${toolConnections.config} ->> 'agentAccessConfigured') = 'true' or (${toolConnections.config} ->> 'mcpAgentAccessConfigured') = 'true', false)`.as("agent_access_configured");
}

export function connectionRequiresInstall(state: {
  transport: string | null;
  hasAnyInstalls: boolean;
  agentAccessConfigured: boolean;
  hasUnboundManagedProfile: boolean;
}): boolean {
  return state.transport === "plugin"
    || state.hasAnyInstalls
    || state.agentAccessConfigured
    || state.hasUnboundManagedProfile;
}

export async function readConnectionAccessBoundaries(
  db: ReadDb,
  input: {
    companyId: string;
    agentId: string | null;
    connectionIds: readonly string[];
    knownConnections?: ReadonlyMap<string, KnownConnectionAccessMeta>;
  },
): Promise<Map<string, ConnectionAccessBoundary>> {
  const uniqueIds = [...new Set(input.connectionIds)];
  const result = new Map<string, ConnectionAccessBoundary>();
  if (uniqueIds.length === 0) return result;

  const missingConnectionIds = uniqueIds.filter((id) => !input.knownConnections?.has(id));
  const [connectionRows, installRows, managedProfileRows] = await Promise.all([
    missingConnectionIds.length > 0
      ? db
          .select({
            id: toolConnections.id,
            transport: toolConnections.transport,
            agentAccessConfigured: agentAccessConfiguredSql(),
          })
          .from(toolConnections)
          .where(and(
            eq(toolConnections.companyId, input.companyId),
            inArray(toolConnections.id, missingConnectionIds),
          ))
      : Promise.resolve([]),
    db
      .select({
        connectionId: toolConnectionInstalls.connectionId,
        targetType: toolConnectionInstalls.targetType,
        targetId: toolConnectionInstalls.targetId,
      })
      .from(toolConnectionInstalls)
      .where(and(
        eq(toolConnectionInstalls.companyId, input.companyId),
        inArray(toolConnectionInstalls.connectionId, uniqueIds),
      )),
    db
      .select({
        id: toolProfiles.id,
        profileKey: toolProfiles.profileKey,
        status: toolProfiles.status,
        metadata: toolProfiles.metadata,
      })
      .from(toolProfiles)
      .where(and(
        eq(toolProfiles.companyId, input.companyId),
        or(
          inArray(toolProfiles.profileKey, uniqueIds.map((id) => `app:${id}`)),
          sql`${toolProfiles.status} = 'active' and ${toolProfiles.metadata}->>'source' = 'connection_intent' and (${toolProfiles.metadata}->>'connectionId') = any(${sql.param(uniqueIds)}::text[])`,
        ),
      )),
  ]);

  const metaByConnectionId = new Map<string, KnownConnectionAccessMeta>();
  if (input.knownConnections) {
    for (const [id, meta] of input.knownConnections.entries()) {
      metaByConnectionId.set(id, meta);
    }
  }
  for (const row of connectionRows) {
    metaByConnectionId.set(row.id, {
      transport: row.transport,
      agentAccessConfigured: Boolean(row.agentAccessConfigured),
    });
  }

  const installsByConnectionId = new Map<string, Array<{ targetType: string; targetId: string }>>();
  for (const row of installRows) {
    const list = installsByConnectionId.get(row.connectionId) ?? [];
    list.push({ targetType: row.targetType, targetId: row.targetId });
    installsByConnectionId.set(row.connectionId, list);
  }

  const accessProfileStatusByKey = new Map(managedProfileRows.map((row) => [row.profileKey, row.status]));
  const managedCandidates = managedProfileRows.flatMap((row) => {
    if (row.status !== "active") return [];
    const metadata = row.metadata && typeof row.metadata === "object" && !Array.isArray(row.metadata)
      ? row.metadata as Record<string, unknown>
      : null;
    const connectionId = typeof metadata?.connectionId === "string" ? metadata.connectionId : null;
    return connectionId && isConnectionAccessProfile(row, connectionId)
      ? [{ id: row.id, connectionId }]
      : [];
  });

  // Fork: only an app that nothing else governs can look like one that never had rules. Ask for those alone whether a
  // person took the rules away, at the same time as the bindings of the others, so no call waits for one more read.
  const managedConnectionIds = new Set(managedCandidates.map((profile) => profile.connectionId));
  const ungoverned = uniqueIds.map((id) => ({
    id,
    profileStatus: accessProfileStatusByKey.get(`app:${id}`),
    agentAccessConfigured: Boolean(metaByConnectionId.get(id)?.agentAccessConfigured),
    hasInstalls: installsByConnectionId.has(id),
  })).filter((connection) => !managedConnectionIds.has(connection.id) && !connectionRequiresInstall({
    transport: metaByConnectionId.get(connection.id)?.transport ?? null,
    hasAnyInstalls: connection.hasInstalls,
    agentAccessConfigured: connection.agentAccessConfigured,
    hasUnboundManagedProfile: false,
  }));
  const [boundProfileRows, savedAccess] = await Promise.all([
    managedCandidates.length > 0
      ? db
          .select({ profileId: toolProfileBindings.profileId })
          .from(toolProfileBindings)
          .where(and(
            eq(toolProfileBindings.companyId, input.companyId),
            inArray(toolProfileBindings.profileId, managedCandidates.map((profile) => profile.id)),
          ))
          .groupBy(toolProfileBindings.profileId)
      : Promise.resolve([]),
    savedAccessOfConnections(db, input.companyId, ungoverned),
  ]);
  const boundManagedProfileIds = new Set(boundProfileRows.map((row) => row.profileId));

  const managedByConnectionId = new Map<string, Array<{ hasBinding: boolean }>>();
  for (const profile of managedCandidates) {
    const list = managedByConnectionId.get(profile.connectionId) ?? [];
    list.push({ hasBinding: boundManagedProfileIds.has(profile.id) });
    managedByConnectionId.set(profile.connectionId, list);
  }

  for (const connectionId of uniqueIds) {
    const meta = metaByConnectionId.get(connectionId);
    const installs = installsByConnectionId.get(connectionId) ?? [];
    const hasAnyInstalls = installs.length > 0;
    const companyWideInstalled = installs.some((install) =>
      install.targetType === "company" && install.targetId === input.companyId,
    );
    const agentTargetInstalled = Boolean(
      input.agentId && installs.some((install) =>
        install.targetType === "agent" && install.targetId === input.agentId,
      ),
    );
    const installedForAgent = Boolean(input.agentId && (companyWideInstalled || agentTargetInstalled));
    const agentAccessConfigured = Boolean(meta?.agentAccessConfigured);
    const managed = managedByConnectionId.get(connectionId) ?? [];
    const hasManagedProfile = managed.length > 0;
    const hasUnboundManagedProfile = hasManagedProfile && managed.every((profile) => !profile.hasBinding);
    const requiresInstall = connectionRequiresInstall({
      transport: meta?.transport ?? null,
      hasAnyInstalls,
      agentAccessConfigured,
      hasUnboundManagedProfile,
    });
    result.set(connectionId, {
      installedForAgent,
      companyWideInstalled,
      agentTargetInstalled,
      hasAnyInstalls,
      agentAccessConfigured,
      hasManagedProfile,
      hasUnboundManagedProfile,
      requiresInstall,
      governedByAccessRules: requiresInstall || hasManagedProfile || savedAccess.get(connectionId) === "taken_away",
    });
  }

  return result;
}

export async function defaultConnectionProfileBindingTargets(
  db: ReadDb,
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId" | "config">,
): Promise<Array<{ targetType: "company" | "agent"; targetId: string }>> {
  const existingInstalls = await db
    .select({ targetType: toolConnectionInstalls.targetType, targetId: toolConnectionInstalls.targetId })
    .from(toolConnectionInstalls)
    .where(and(
      eq(toolConnectionInstalls.companyId, connection.companyId),
      eq(toolConnectionInstalls.connectionId, connection.id),
    ));
  if (existingInstalls.length > 0) {
    if (existingInstalls.some((install) => install.targetType === "company" && install.targetId === connection.companyId)) {
      return [{ targetType: "company", targetId: connection.companyId }];
    }
    return existingInstalls
      .filter((install) => install.targetType === "agent")
      .map((install) => ({ targetType: "agent", targetId: install.targetId }));
  }
  if (hasAgentAccessConfiguredMarker(connection.config)) {
    return [];
  }
  return [{ targetType: "company", targetId: connection.companyId }];
}

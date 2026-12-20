import type { ToolAccessMutationDb } from "../types.js";
import { and, eq, inArray } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { companySecrets, connectionGrants, toolConnections } from "@paperclipai/db";
import { connectionCredentialConfigPath, type McpConnectionCredentialRef, type ToolCredentialSecretRef } from "@paperclipai/shared";
import { RAILWAY_SSH_SECRET_PATH } from "../../railway-ssh.js";
import { isRailwayConnection } from "../../railway.js";

function defaultGrantSecretRefs(
  connection: typeof toolConnections.$inferSelect,
  grantRefs: ToolCredentialSecretRef[],
) {
  return isRailwayConnection(connection)
    ? [...connection.credentialSecretRefs, ...grantRefs.filter((ref) => ref.configPath === RAILWAY_SSH_SECRET_PATH && !connection.credentialSecretRefs.some((candidate) => candidate.configPath === ref.configPath))]
    : connection.credentialSecretRefs;
}

/**
 * An agent's call to a shared connection takes each header or URL credential
 * only from the default organization grant's secret refs, and that grant copies
 * the connection's `credentialSecretRefs`. A connection made with
 * `credentialRefs` alone would leave the grant empty and every call refused.
 * Add a secret ref for each header or URL credential whose config path has
 * none. Only a company secret is added: an organization grant never carries a
 * personal one.
 */
export async function withSharedCredentialSecretRefs(
  dbClient: Pick<Db, "select">,
  companyId: string,
  credentialRefs: McpConnectionCredentialRef[],
  credentialSecretRefs: ToolCredentialSecretRef[],
): Promise<ToolCredentialSecretRef[]> {
  const covered = new Set(credentialSecretRefs.map((ref) => ref.configPath));
  const candidates = credentialRefs.filter((ref) =>
    (ref.placement === "header" || ref.placement === "url") && !covered.has(connectionCredentialConfigPath(ref)));
  if (candidates.length === 0) return credentialSecretRefs;
  const companyScoped = new Set((await dbClient
    .select({ id: companySecrets.id })
    .from(companySecrets)
    .where(and(
      eq(companySecrets.companyId, companyId),
      eq(companySecrets.scope, "company"),
      inArray(companySecrets.id, [...new Set(candidates.map((ref) => ref.secretId))]),
    ))).map((row) => row.id));
  const filled = [...credentialSecretRefs];
  for (const ref of candidates) {
    const configPath = connectionCredentialConfigPath(ref);
    if (covered.has(configPath) || !companyScoped.has(ref.secretId)) continue;
    covered.add(configPath);
    filled.push({ secretId: ref.secretId, versionSelector: ref.version ?? "latest", configPath, required: true });
  }
  return filled;
}

/**
 * After an edit to a shared connection's credential refs, give its active
 * default organization grant the connection's refs. An edit is not a
 * reconnect: this never creates a grant and never reactivates a revoked one.
 */
export async function syncActiveDefaultOrganizationGrant(
  connection: typeof toolConnections.$inferSelect,
  dbClient: ToolAccessMutationDb,
) {
  if (connection.credentialPolicy !== "shared") return null;
  const active = and(
    eq(connectionGrants.companyId, connection.companyId),
    eq(connectionGrants.connectionId, connection.id),
    eq(connectionGrants.kind, "organization"),
    eq(connectionGrants.isDefault, true),
    eq(connectionGrants.status, "active"),
  );
  const [existing] = await dbClient.select().from(connectionGrants).where(active).limit(1);
  if (!existing) return null;
  const [updated] = await dbClient
    .update(connectionGrants)
    .set({ credentialSecretRefs: defaultGrantSecretRefs(connection, existing.credentialSecretRefs), updatedAt: new Date() })
    .where(and(eq(connectionGrants.id, existing.id), active))
    .returning();
  return updated ?? null;
}

export function createOrganizationGrantStore(db: Db) {
  async function ensureDefaultOrganizationGrant(
    connection: typeof toolConnections.$inferSelect,
    dbClient: ToolAccessMutationDb = db,
    onMutation?: (mutation: {
      previous: typeof connectionGrants.$inferSelect | null;
      current: typeof connectionGrants.$inferSelect;
    }) => void,
    /**
     * Scope provenance from the authorization that just completed, for the callers that have
     * one. The default organization grant is created before OAuth has issued any credentials,
     * so without this the grants API reads back a shared identity whose scope has no source
     * and no over-grant warning — while the connection record carries both.
     *
     * Scope provenance includes its consent timestamp. The shared grant takes its credential lifecycle from the
     * connection, and writing `accessTokenExpiresAt` here would make an expired connection
     * look fresh to the refresh-due check and skip the reconnect prompt.
     */
    oauthProvenance?: {
      scopes: string[];
      scopeSource: "provider" | "requested_fallback";
      unrequestedScopes: string[];
      requestedScopes: string[];
    },
  ) {
    const providerTenantWithOauth = (
      current: (typeof connectionGrants.$inferSelect)["providerTenant"],
    ) =>
      oauthProvenance
        ? {
            ...(current ?? {}),
            oauth: {
              ...(current?.oauth ?? {}),
              scopes: oauthProvenance.scopes,
              scopeSource: oauthProvenance.scopeSource,
              unrequestedScopes: oauthProvenance.unrequestedScopes,
              requestedScopes: oauthProvenance.requestedScopes,
              consentedAt: new Date().toISOString(),
            },
          }
        : current;
    const [existing] = await dbClient
      .select()
      .from(connectionGrants)
      .where(
        and(
          eq(connectionGrants.companyId, connection.companyId),
          eq(connectionGrants.connectionId, connection.id),
          eq(connectionGrants.kind, "organization"),
          eq(connectionGrants.isDefault, true),
        ),
      )
      .limit(1);
    if (existing) {
      // OAuth connections create their organization grant before the browser
      // callback has issued any credentials. Reconnects can rotate those
      // credentials later as well. Keep the execution grant synchronized with
      // the connection so the gateway projects the current secrets instead of
      // sending an unauthenticated request after an apparently successful
      // setup. Reconnecting is also the explicit recovery path for a revoked
      // shared identity, so it is correct to reactivate that default grant here.
      const [updated] = await dbClient
        .update(connectionGrants)
        .set({
          credentialSecretRefs: defaultGrantSecretRefs(connection, existing.credentialSecretRefs),
          ...(oauthProvenance
            ? { providerTenant: providerTenantWithOauth(existing.providerTenant) }
            : {}),
          status: "active",
          revokedAt: null,
          revokedByAgentId: null,
          revokedByUserId: null,
          updatedAt: new Date(),
        })
        .where(eq(connectionGrants.id, existing.id))
        .returning();
      if (!updated)
        throw new Error("Failed to update default connection grant");
      onMutation?.({ previous: existing, current: updated });
      return updated;
    }
    const [created] = await dbClient
      .insert(connectionGrants)
      .values({
        companyId: connection.companyId,
        connectionId: connection.id,
        kind: "organization",
        credentialSecretRefs: connection.credentialSecretRefs,
        ...(oauthProvenance
          ? { providerTenant: providerTenantWithOauth(null) }
          : {}),
        status: "active",
        isDefault: true,
      })
      .returning();
    if (!created) throw new Error("Failed to create default connection grant");
    onMutation?.({ previous: null, current: created });
    return created;
  }
  return ensureDefaultOrganizationGrant;
}

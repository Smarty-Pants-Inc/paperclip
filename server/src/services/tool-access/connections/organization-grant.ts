import type { ToolAccessMutationDb } from "../types.js";
import { and, eq, inArray } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { companySecrets, connectionGrants, toolConnections } from "@paperclipai/db";
import { connectionCredentialConfigPath, type McpConnectionCredentialRef, type ToolCredentialSecretRef } from "@paperclipai/shared";
import { unprocessable } from "../../../errors.js";
import { RAILWAY_SSH_SECRET_PATH } from "../../railway-ssh.js";
import { isRailwayConnection } from "../../railway.js";

/**
 * Refuses, before anything is written, any secret ref that is not a company
 * secret of this company. A shared connection's default organization grant
 * copies the connection's `credentialSecretRefs`, and an organization grant
 * resolves only company secrets: a personal secret there would replace a
 * working company credential with one no agent call can use.
 */
export async function assertCompanyScopedSecretRefs(
  dbClient: Pick<Db, "select">,
  companyId: string,
  refs: ToolCredentialSecretRef[],
) {
  const ids = [...new Set(refs.map((ref) => ref.secretId))];
  if (ids.length === 0) return;
  const companyScoped = new Set((await dbClient
    .select({ id: companySecrets.id })
    .from(companySecrets)
    .where(and(
      eq(companySecrets.companyId, companyId),
      eq(companySecrets.scope, "company"),
      inArray(companySecrets.id, ids),
    ))).map((row) => row.id));
  const other = refs.find((ref) => !companyScoped.has(ref.secretId));
  if (other) {
    throw unprocessable("A shared connection can only use company secrets. Choose a company secret for this credential.", {
      code: "shared_connection_secret_not_company", credential: other.configPath,
    });
  }
}

/**
 * A request never carries `madeByConnection`: the ref schema drops it. Keep the
 * mark on a ref that names the same secret at the same path as a marked ref the
 * connection already holds, so sending a connection's refs back unchanged does
 * not lose it.
 */
export function keepConnectionMadeMarks(
  requested: ToolCredentialSecretRef[],
  current: ToolCredentialSecretRef[],
): ToolCredentialSecretRef[] {
  return requested.map((ref) => {
    const { madeByConnection: _ignored, ...rest } = ref;
    const marked = current.some((candidate) => candidate.madeByConnection === true
      && candidate.secretId === ref.secretId && candidate.configPath === ref.configPath);
    return marked ? { ...rest, madeByConnection: true as const } : rest;
  });
}

/**
 * A shared connection's header or URL credential has a secret ref at its config
 * path naming the same secret. When an edit of `credentialRefs` removes that
 * credential or moves it to another path, the ref at the old path goes with
 * it. A ref at a path no removed credential used, or naming another secret, is
 * one the operator added and stays.
 */
export function dropRemovedCredentialSecretRefs(
  current: Pick<typeof toolConnections.$inferSelect, "credentialRefs" | "credentialSecretRefs">,
  nextCredentialRefs: McpConnectionCredentialRef[],
): ToolCredentialSecretRef[] {
  const kept = new Set(nextCredentialRefs.map((ref) => connectionCredentialConfigPath(ref)));
  const removed = current.credentialRefs
    .filter((ref) => (ref.placement === "header" || ref.placement === "url") && !kept.has(connectionCredentialConfigPath(ref)))
    .map((ref) => ({ configPath: connectionCredentialConfigPath(ref), secretId: ref.secretId }));
  return current.credentialSecretRefs.filter((ref) => !removed.some((gone) =>
    gone.configPath === ref.configPath && gone.secretId === ref.secretId));
}

function defaultGrantSecretRefs(
  connection: typeof toolConnections.$inferSelect,
  grantRefs: ToolCredentialSecretRef[],
) {
  return isRailwayConnection(connection)
    ? [...connection.credentialSecretRefs, ...grantRefs.filter((ref) => ref.configPath === RAILWAY_SSH_SECRET_PATH && !connection.credentialSecretRefs.some((candidate) => candidate.configPath === ref.configPath))]
    : connection.credentialSecretRefs;
}

type SharedCredentialRefs = {
  credentialRefs: McpConnectionCredentialRef[];
  credentialSecretRefs: ToolCredentialSecretRef[];
};

/**
 * Decides, once, which secret and which version of it are current at each
 * header or URL credential of a shared connection. Every reader must take that
 * one version: an agent's call takes it from the default organization grant,
 * which copies the connection's `credentialSecretRefs`; the catalog refresh and
 * health check take it from `credentialRefs`; and a company binding holds one
 * secret per config path. So both lists must name the same secret and version
 * at that path.
 *
 * `chosen` is the list this write names. Where the two lists name different
 * secrets, or different versions of one secret, at one path, the chosen list's
 * secret and version are current and the other list follows them. A header or
 * URL credential whose path has no secret ref gets one. Only a company secret
 * is made current here: an organization grant never carries a personal one.
 */
export async function alignSharedCredentialRefs(
  dbClient: Pick<Db, "select">,
  companyId: string,
  refs: SharedCredentialRefs,
  chosen: keyof SharedCredentialRefs,
): Promise<SharedCredentialRefs> {
  const placed = refs.credentialRefs.filter((ref) => ref.placement === "header" || ref.placement === "url");
  if (placed.length === 0) return refs;
  const companyScoped = new Set((await dbClient
    .select({ id: companySecrets.id })
    .from(companySecrets)
    .where(and(
      eq(companySecrets.companyId, companyId),
      eq(companySecrets.scope, "company"),
      inArray(companySecrets.id, [...new Set([...placed, ...refs.credentialSecretRefs].map((ref) => ref.secretId))]),
    ))).map((row) => row.id));
  const credentialSecretRefs = [...refs.credentialSecretRefs];
  const credentialRefs = refs.credentialRefs.map((ref) => {
    if (ref.placement !== "header" && ref.placement !== "url") return ref;
    const configPath = connectionCredentialConfigPath(ref);
    const index = credentialSecretRefs.findIndex((candidate) => candidate.configPath === configPath);
    const secretRef = credentialSecretRefs[index];
    if (!secretRef) {
      if (companyScoped.has(ref.secretId))
        credentialSecretRefs.push({ secretId: ref.secretId, versionSelector: ref.version ?? "latest", configPath, required: true });
      return ref;
    }
    if (secretRef.secretId === ref.secretId
      && (secretRef.versionSelector ?? "latest") === (ref.version ?? "latest")) return ref;
    if (chosen === "credentialSecretRefs")
      return companyScoped.has(secretRef.secretId)
        ? { ...ref, secretId: secretRef.secretId, version: secretRef.versionSelector ?? "latest" }
        : ref;
    if (companyScoped.has(ref.secretId)) {
      // The connection did not make a secret named by this edit, so a ref that
      // now names another secret loses the mark.
      const { madeByConnection: _ignored, ...rest } = secretRef;
      credentialSecretRefs[index] = secretRef.secretId === ref.secretId
        ? { ...secretRef, versionSelector: ref.version ?? "latest" }
        : { ...rest, secretId: ref.secretId, versionSelector: ref.version ?? "latest" };
    }
    return ref;
  });
  return { credentialRefs, credentialSecretRefs };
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
  // A per_user_with_fallback connection's agent calls without a personal
  // grant read the same default organization grant.
  if (connection.credentialPolicy !== "shared" && connection.credentialPolicy !== "per_user_with_fallback") return null;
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

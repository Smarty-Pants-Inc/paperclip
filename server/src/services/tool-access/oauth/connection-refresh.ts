import { assertCredentialDestination } from "../../connection-credential-destination.js";
import { writeToolConnectionHealthChange } from "../../tool-connection-health-notifications.js";
import type { ActorInfo } from "../types.js";
import { createOAuthClientProtocol, storedOAuthTokenEndpointAuthMethod } from "./client.js";
import { deleteGoogleContentWhenAccessEnds } from "../connections/google-content-retention.js";
import { connectionHasOAuthCredential } from "../connections/first-sign-in.js";
import { namesOtherSecretsAt, withAccessTokenHeader, withOwnRefs } from "../connections/own-credential-paths.js";
import { oauthConfig, normalizeOauthScopes } from "./metadata.js";
import { emitConnectionUpdated } from "../../connector-telemetry.js";
import { and, eq, ne, sql } from "drizzle-orm";
import { withIgnoredAssignedMcpBackgroundRefreshInvalidation } from "../../assigned-mcp-invalidation-guard.js";
import type { Db } from "@paperclipai/db";
import { companySecrets, toolConnections } from "@paperclipai/db";
import { conflict, HttpError, unprocessable } from "../../../errors.js";
import { CONNECTION_OAUTH_TOKEN_CONFIG_PATHS, secretService } from "../../secrets.js";

import type { OAuthCredentialStore } from "./credential-store.js";
import { withoutOAuthRefreshLease, type OAuthRefreshLeases } from "./refresh-leases.js";
import { oauthExpiresAtMs, oauthSecretRef } from "./client-settings.js";
import { connectionSetupUrl, connectionReconnectUrl } from "../identifiers.js";
import { singleFlight } from "../single-flight.js";
import { usesClientCredentials } from "./client-credentials.js";
import { requireClientCredentials, type ClientCredentialsService } from "./client-credentials-service.js";
import { asServerUpkeep } from "../../owner-only-shared-content.js";
function asRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === "object" && !Array.isArray(value))
    return value as Record<string, unknown>;
  return {};
}

type LegacyRefreshDependencies = {
  now: () => Date;
  secrets: ReturnType<typeof secretService>;
  store: Pick<OAuthCredentialStore, "createOrRotateOAuthSecret" | "oauthClientForConnection" | "syncCredentialBindings">;
  leases: Pick<OAuthRefreshLeases, "acquireOAuthRefreshLease" | "clearOAuthRefreshLease">;
  getConnectionRow(idOrUid: string, companyId?: string): Promise<typeof toolConnections.$inferSelect>;
  exchangeOAuthToken: ReturnType<typeof createOAuthClientProtocol>["exchangeOAuthToken"];
  /** Absent only in narrow test harnesses that never use machine sign-in. */
  requestClientCredentialsToken?: ClientCredentialsService["requestClientCredentialsToken"];
};

export function createLegacyOAuthRefresh(db: Db, { now, secrets, store, leases, getConnectionRow, exchangeOAuthToken, requestClientCredentialsToken }: LegacyRefreshDependencies) {
  // These maps remove duplicate work inside one service instance. OAuth also
// uses the database refresh lease below as its cross-process boundary.
const oauthRefreshFlights = new Map<string, Promise<unknown>>();
  const { createOrRotateOAuthSecret, oauthClientForConnection, syncCredentialBindings } = store;
  const { acquireOAuthRefreshLease, clearOAuthRefreshLease } = leases;
  /**
   * The connection as it stands under its lock, or null when the refresh that
   * read `connection` no longer owns it: its lease ended, the connection was
   * removed, or another write put another sign-in's token at one of the paths
   * the refresh writes.
   */
  async function lockOwnedConnection(tx: Pick<Db, "select">, connection: typeof toolConnections.$inferSelect, leaseId: string) {
    const [owned] = await tx.select().from(toolConnections).where(and(
      eq(toolConnections.id, connection.id),
      eq(toolConnections.companyId, connection.companyId),
      ne(toolConnections.status, "archived"),
      sql`${toolConnections.config} -> 'oauth' -> 'refreshLease' ->> 'id' = ${leaseId}`,
    )).for("update");
    return owned && !namesOtherSecretsAt(CONNECTION_OAUTH_TOKEN_CONFIG_PATHS, owned.credentialSecretRefs, connection.credentialSecretRefs) ? owned : null;
  }

  async function markOAuthReauthorizationRequired(
    connection: typeof toolConnections.$inferSelect,
    guard: {
      leaseId: string;
      refreshSecretId: string;
      refreshTokenVersion: number;
      accessEndedAtProvider: boolean;
    },
  ) {
    const updated = await writeToolConnectionHealthChange(db, connection, async tx => {
      const owned = await lockOwnedConnection(tx, connection, guard.leaseId);
      if (!owned) return null;
      const nextConfig = {
        ...owned.config,
        oauth: {
          ...withoutOAuthRefreshLease(oauthConfig(owned)),
          expiresAt: null,
          reauthorizationRequiredAt: now().toISOString(),
        },
      };
      const [marked] = await tx
      .update(toolConnections)
      .set({
        status: "draft",
        enabled: false,
        healthStatus: "error",
        healthMessage:
          "Access to this app ended. Reconnect to continue.",
        lastError: "oauth_reauthorization_required",
        config: nextConfig,
        transportConfig: nextConfig,
        credentialSecretRefs: withOwnRefs(owned.credentialSecretRefs, { "oauth.access_token": null, "oauth.refresh_token": null }),
        credentialRefs: withAccessTokenHeader(owned.credentialRefs, null),
        updatedAt: now(),
      })
      .where(
        and(
          eq(toolConnections.id, connection.id),
          eq(toolConnections.companyId, connection.companyId),
          sql`exists (
          select 1 from ${companySecrets}
          where ${companySecrets.id} = ${guard.refreshSecretId}
            and ${companySecrets.companyId} = ${connection.companyId}
            and ${companySecrets.latestVersion} = ${guard.refreshTokenVersion}
        )`,
        ),
      )
      .returning();
      if (!marked) return null;
      if (guard.accessEndedAtProvider) await deleteGoogleContentWhenAccessEnds(tx, marked, "provider_access_ended");
      await syncCredentialBindings(marked, [], tx);
      return marked;
    });
    if (updated) emitConnectionUpdated(updated, connection, "credential_refresh");
    return updated;
  }

  async function refreshOAuthCredentials(
    connection: typeof toolConnections.$inferSelect,
    leaseId: string,
    actor?: ActorInfo,
    accessContext?: {
      actorSource?:
        | "local_implicit"
        | "session"
        | "board_key"
        | "agent_key"
        | "agent_jwt"
        | "mcp_oauth"
        | "cloud_tenant";
      issueId?: string | null;
      heartbeatRunId?: string | null;
    },
  ): Promise<typeof toolConnections.$inferSelect> {
    const oauth = oauthConfig(connection);
    if (
      typeof oauth.tokenUrl !== "string" ||
      typeof oauth.provider !== "string"
    )
      return connection;
    const expiresAtMs = oauthExpiresAtMs(connection);
    if (expiresAtMs && expiresAtMs > Date.now() + 60_000) return connection;
    const grantType =
      oauth.grantType === "client_credentials" ||
      oauth.clientCredentials === true
        ? ("client_credentials" as const)
        : ("refresh_token" as const);
    const refreshRef = oauthSecretRef(connection, "oauth.refresh_token");
    if (grantType !== "client_credentials" && !refreshRef) {
      if (!connectionHasOAuthCredential(connection, [])) {
        throw unprocessable("This app needs you to sign in.", {
          code: "oauth_challenge",
          setupUrl: connectionSetupUrl(connection),
          reconnectUrl: connectionReconnectUrl(connection),
        });
      }
      throw new HttpError(
        422,
        "OAuth credentials have expired and no refresh token is available",
        {
          code: "oauth_refresh_missing",
          setupUrl: connectionSetupUrl(connection),
          reconnectUrl: connectionReconnectUrl(connection),
        },
      );
    }
    // Machine sign-in uses only the connection's own vault credentials and its
    // pinned token endpoint, never a deployment-wide client.
    const machineSignIn = usesClientCredentials(connection);
    const client = machineSignIn ? null : await oauthClientForConnection(
      connection,
      oauth.provider,
      oauth.tokenUrl,
      actor,
    );
    if (client && !client.clientId)
      throw unprocessable(
        `OAuth client id is not configured for ${oauth.provider}`,
        { code: "oauth_client_not_configured" },
      );
    const [refreshSecret] = refreshRef
      ? await db
          .select({ latestVersion: companySecrets.latestVersion })
          .from(companySecrets)
          .where(
            and(
              eq(companySecrets.id, refreshRef.secretId),
              eq(companySecrets.companyId, connection.companyId),
            ),
          )
          .limit(1)
      : [undefined];
    const refreshTokenVersion = refreshSecret?.latestVersion ?? null;
    if (refreshRef) await assertCredentialDestination(db, connection);
    const refreshToken =
      refreshRef && refreshTokenVersion !== null
        ? await secrets.resolveSecretValue(
            connection.companyId,
            refreshRef.secretId,
            refreshTokenVersion,
            {
              consumerType: "tool_connection",
              consumerId: connection.id,
              configPath: "oauth.refresh_token",
              actorType: actor?.actorType ?? "system",
              actorId: actor?.actorId ?? null,
              actorSource: accessContext?.actorSource,
              issueId: accessContext?.issueId,
              heartbeatRunId: accessContext?.heartbeatRunId,
            },
          )
        : null;
    let token: Awaited<ReturnType<typeof exchangeOAuthToken>>;
    try {
      token = machineSignIn || !client ? await requireClientCredentials(requestClientCredentialsToken)(connection, actor) : await exchangeOAuthToken({
        tokenUrl: oauth.tokenUrl,
        clientId: client.clientId!,
        clientSecret: client.clientSecret,
        tokenEndpointAuthMethod: storedOAuthTokenEndpointAuthMethod(
          oauth,
          client.clientSecret,
        ),
        grantType,
        scopes:
          normalizeOauthScopes(oauth.scopes).length > 0
            ? normalizeOauthScopes(oauth.scopes)
            : normalizeOauthScopes(oauth.scope),
        refreshToken,
        // Refreshing must stay bound to the same MCP server the original grant
        // named, or the authorization server may widen the token's audience.
        resource:
          typeof oauth.resource === "string" && oauth.resource
            ? oauth.resource
            : null,
      });
    } catch (error) {
      if (
        error instanceof HttpError &&
        asRecord(error.details).code === "oauth_reauthorization_required"
      ) {
        const marked =
          refreshRef && refreshTokenVersion !== null
            ? await markOAuthReauthorizationRequired(connection, {
                leaseId,
                refreshSecretId: refreshRef.secretId,
                refreshTokenVersion,
                accessEndedAtProvider: asRecord(error.details).providerError === "invalid_grant",
              })
            : null;
        if (!marked) {
          const latest = await getConnectionRow(
            connection.id,
            connection.companyId,
          );
          const latestExpiresAtMs = oauthExpiresAtMs(latest);
          if (latestExpiresAtMs && latestExpiresAtMs > Date.now() + 60_000)
            return latest;
          throw conflict(
            "OAuth credentials changed while refresh was in progress. Retry the request.",
            {
              code: "oauth_refresh_superseded",
              retryable: true,
            },
          );
        }
        throw new HttpError(error.status, error.message, {
          ...asRecord(error.details),
          setupUrl: connectionSetupUrl(connection),
          reconnectUrl: connectionReconnectUrl(connection),
        });
      }
      throw error;
    }
    // Rotating providers invalidate the submitted refresh token immediately.
    // Persist its replacement before the new access token can be returned to a
    // caller, so a crash cannot leave the grant with only the consumed token.
    let nextRefreshRef: Awaited<
      ReturnType<typeof createOrRotateOAuthSecret>
    > | null = null;
    if (token.refreshToken) {
      nextRefreshRef = await createOrRotateOAuthSecret({
        companyId: connection.companyId,
        connection,
        configPath: "oauth.refresh_token",
        label: "OAuth refresh token",
        value: token.refreshToken,
        actor,
      });
    }
    const accessRef = await createOrRotateOAuthSecret({
      companyId: connection.companyId,
      connection,
      configPath: "oauth.access_token",
      label: "OAuth access token",
      value: token.accessToken,
      actor,
    });
    const expiresAt = token.expiresIn
      ? new Date(Date.now() + token.expiresIn * 1000).toISOString()
      : null;
    const updated = await db.transaction(async (tx) => {
      const owned = await lockOwnedConnection(tx, connection, leaseId);
      if (!owned) return null;
      const currentOauth = oauthConfig(owned);
      const nextConfig = {
        ...owned.config,
        oauth: {
          ...withoutOAuthRefreshLease(currentOauth),
          grantType:
            grantType === "client_credentials"
              ? grantType
              : (currentOauth.grantType ?? "authorization_code"),
          expiresAt,
          scope: token.scope ?? currentOauth.scope ?? null,
          tokenType: token.tokenType,
          refreshedAt: new Date().toISOString(),
        },
        providerMetadata: {
          ...asRecord(owned.config.providerMetadata),
          oauth: {
            expiresAt,
            scope: token.scope ?? currentOauth.scope ?? null,
            tokenType: token.tokenType,
          },
        },
      };
      const credentialSecretRefs = withOwnRefs(owned.credentialSecretRefs, {
        "oauth.access_token": accessRef, ...(nextRefreshRef ? { "oauth.refresh_token": nextRefreshRef } : {}),
      });
      const [committed] = await withIgnoredAssignedMcpBackgroundRefreshInvalidation(() =>
        tx
          .update(toolConnections)
          .set({
            config: nextConfig,
            transportConfig: nextConfig,
            credentialSecretRefs,
            credentialRefs: withAccessTokenHeader(owned.credentialRefs, accessRef),
            updatedAt: new Date(),
          })
          .where(
            and(
              eq(toolConnections.id, connection.id),
              eq(toolConnections.companyId, connection.companyId),
            ),
          )
          .returning(),
      );
      // A new token secret needs its binding. Every other write rebuilds the bindings of what it changed itself.
      if (committed && namesOtherSecretsAt(CONNECTION_OAUTH_TOKEN_CONFIG_PATHS, owned.credentialSecretRefs, credentialSecretRefs))
        await syncCredentialBindings(committed, [], tx);
      return committed ?? null;
    });
    if (!updated) {
      throw conflict(
        "OAuth credentials changed while refresh was in progress. Retry the request.",
        {
          code: "oauth_refresh_superseded",
          retryable: true,
        },
      );
    }
    return updated;
  }

  async function maybeRefreshOAuthCredentials(
    connection: typeof toolConnections.$inferSelect,
    actor?: ActorInfo,
    accessContext?: {
      actorSource?:
        | "local_implicit"
        | "session"
        | "board_key"
        | "agent_key"
        | "agent_jwt"
        | "mcp_oauth"
        | "cloud_tenant";
      issueId?: string | null;
      heartbeatRunId?: string | null;
    },
  ): Promise<typeof toolConnections.$inferSelect> {
    await actor?.managementContext?.reauthorize();
    const oauth = oauthConfig(connection);
    if (
      typeof oauth.tokenUrl !== "string" ||
      typeof oauth.provider !== "string"
    )
      return connection;
    const expiresAtMs = oauthExpiresAtMs(connection);
    if (expiresAtMs && expiresAtMs > Date.now() + 60_000) return connection;
    return singleFlight(oauthRefreshFlights, connection.id, () => asServerUpkeep("sign-in renewal", async () => {
      const lease = await acquireOAuthRefreshLease(connection);
      if (!lease.leaseId) return lease.connection;
      try {
        return await refreshOAuthCredentials(
          lease.connection,
          lease.leaseId,
          actor,
          accessContext,
        );
      } finally {
        await clearOAuthRefreshLease(lease.connection, lease.leaseId).catch(
          () => undefined,
        );
      }
    }));
  }
  return maybeRefreshOAuthCredentials;
}

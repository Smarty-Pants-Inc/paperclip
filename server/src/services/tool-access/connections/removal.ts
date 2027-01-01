import { withPhotonConnectionRetirement } from "../../chat-channels/imessage-photon/company-retirement.js";
import { notifyGitHubCredentialChange } from "../../github-connection-notifications.js";
import { notifyVoiceChange } from "../../voice/voice-recovery-notifications.js";
import { notifyChatEndpointWork } from "../../chat-work-notifications.js";
import { notifyToolConnectionHealth } from "../../tool-connection-health-notifications.js";
import { toConnection } from "./projection.js";
import { createManagedGoogleAccessRemoval } from "./google-access-removal.js";
import { createAntigravitySignInRemoval } from "../../antigravity-access-removal.js";
import { publishActivity } from "../../activity-log.js";
import type { ActivityPublication } from "../../../types/activity-publication.js";
import { contentDeletionActor, deleteGoogleContentWhenAccessEnds } from "./google-content-retention.js";
import { abandonedInvocationSql } from "./tool-invocation-liveness.js";
import type { PaperclipCloudConnector } from "../../paperclip-cloud-connector.js";
import { actorBinding, connectionActorUserId } from "../actor.js";
import { deleteConnectionIntentPolicies } from "../connection-intent-policies.js";
import { stageSlackCloudEnrollmentIntent } from "../../chat-channels/slack/cloud-enrollment.js";
import { getRegisteredPluginWorkerManager } from "../../plugin-worker-registry.js";
import { vercelConnectResourcesFor } from "../vercel-credentials.js";
import type { ActorInfo, ToolAccessMutationDb } from "../types.js"; // Fork: share the grant transaction.
import { chatCredentialMutationLease } from "../../chat-credential-mutation-lease.js";
import { removeSlackRegistration } from "../../chat-slack-registration-cleanup.js";
import { chatEndpoints } from "@paperclipai/db";
import { isBrowserUseConnection } from "../../browser-use-client.js";
import { browserUseService } from "../../browser-use.js";
import { emitConnectionUpdated } from "../../connector-telemetry.js";
import { emitChatChannelDisconnectedAfterCommit } from "../../chat-channels/telemetry.js";
import { and, eq, inArray, isNull, ne, notInArray, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { connectionGrants, connectionTokenIssuances, companySecretBindings, companySecrets, userSecretDefinitions, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections, toolOauthStates, toolGatewaySessions, toolMcpGateways, toolMcpGatewayTokens, toolProfileBindings, toolProfileEntries, toolInvocations, toolProfiles, toolRuntimeSlots } from "@paperclipai/db";
import { connectionCredentialConfigPath, type ToolConnectionRemovalResult, type ToolConnectionRemovalSummary, type ToolCredentialSecretRef } from "@paperclipai/shared";
import { notFound } from "../../../errors.js";
import { logger } from "../../../middleware/logger.js";
import { releaseProviderLimitWaits } from "../../heartbeat/provider-limit-wait.js";
import { forgetMcpHttpSessions } from "../../mcp-http.js";
import { CONNECTION_OAUTH_TOKEN_CONFIG_PATHS, secretService } from "../../secrets.js";
import { findSecretConsumers } from "../../connection-secret-consumers.js";
import { createToolRuntimeSupervisor } from "../../tool-runtime-supervisor.js";
import { vercelConnectIntegrationStatus, vercelTokenRequest, type VercelConnectClient } from "../../vercel-connect.js";
import { assertMayChangeSharedConnection } from "../../shared-content-write-guard.js";

function asRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === "object" && !Array.isArray(value))
    return value as Record<string, unknown>;
  return {};
}

/**
 * The key namespace `connectGalleryApp`, `reconnectGalleryApp` and
 * `createOrRotateOAuthSecret` mint for credentials a connection owns outright.
 * Nothing else writes this prefix, which is what lets removal tell a dedicated
 * app credential apart from a secret the operator manages by hand — see
 * `classifyConnectionSecrets`. Matched as a prefix on purpose: `secrets.remove`
 * suffixes `__deleted__<id>` onto the key before it deletes the row, so a
 * removal that is retried after a provider failure must still recognise it.
 */
const CONNECTION_OWNED_SECRET_KEY_PREFIX = "tool_app.";

/**
 * Whether a company secret is one this connection does not own outright, by
 * the two tests `classifyConnectionSecrets` applies before a removal destroys
 * one: its key is outside the namespace only connection setup mints (an
 * operator made it by hand), or something outside this connection names it.
 * Writing such a secret changes what its other holders read. A secret that is
 * not a company secret, or is missing, answers false.
 *
 * A reconnect asks for more before it rotates a secret in place: its ref's
 * `madeByConnection` mark, and `companySecretHeldBeyondPath`, which also
 * counts this connection's own other paths and grants.
 */
export async function companySecretHeldBeyondConnection(
  db: Parameters<typeof findSecretConsumers>[0],
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId">,
  secretId: string,
): Promise<boolean> {
  const [secret] = await db.select({ key: companySecrets.key, scope: companySecrets.scope })
    .from(companySecrets)
    .where(and(eq(companySecrets.companyId, connection.companyId), eq(companySecrets.id, secretId)))
    .limit(1);
  if (secret?.scope !== "company") return false;
  if (!secret.key.startsWith(CONNECTION_OWNED_SECRET_KEY_PREFIX)) return true;
  return usedElsewhere(connection, secretId)(db);
}

/** Whether something outside the connection names the secret, asked again just before a removal deletes it. */
const usedElsewhere = (connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId">, secretId: string) =>
  async (db: Parameters<typeof findSecretConsumers>[0]) => (await findSecretConsumers(db, {
    companyId: connection.companyId, connectionId: connection.id, secretIds: [secretId],
    removingConnection: true, liveOnly: false,
  })).has(secretId);

/**
 * Whether anything but the one ref a reconnect replaces names a company
 * secret: a ref of this connection at another config path, a grant of this
 * connection other than the one the reconnect rewrites at that path, or any
 * holder outside this connection (`companySecretHeldBeyondConnection`).
 * Rotating such a secret in place would change what that other holder sends.
 * `rewrittenGrantId` names the grant whose ref at `configPath` the reconnect
 * replaces; with none, it is the active default organization grant, which a
 * connection-level reconnect brings into line at that path. "every" is for
 * what a connection signs in with: it is one credential at its path, whichever
 * of the connection's grants copies it.
 */
export async function companySecretHeldBeyondPath(
  db: Parameters<typeof findSecretConsumers>[0],
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId" | "credentialRefs" | "credentialSecretRefs">,
  input: { secretId: string; configPath: string; rewrittenGrantId: string | "every" | null },
): Promise<boolean> {
  const path = connectionCredentialConfigPath({ name: input.configPath });
  const atOtherPath = (ref: { secretId: string }, refPath: string) =>
    ref.secretId === input.secretId && refPath !== path;
  if (connection.credentialRefs.some((ref) => atOtherPath(ref, connectionCredentialConfigPath(ref)))
    || connection.credentialSecretRefs.some((ref) => atOtherPath(ref, connectionCredentialConfigPath({ name: ref.configPath }))))
    return true;
  const grants = await db.select({
    id: connectionGrants.id, kind: connectionGrants.kind, isDefault: connectionGrants.isDefault,
    status: connectionGrants.status, credentialSecretRefs: connectionGrants.credentialSecretRefs,
  }).from(connectionGrants).where(and(
    eq(connectionGrants.companyId, connection.companyId),
    eq(connectionGrants.connectionId, connection.id),
  ));
  const rewritten = (grant: (typeof grants)[number]) => input.rewrittenGrantId === "every" || (input.rewrittenGrantId
    ? grant.id === input.rewrittenGrantId
    : grant.kind === "organization" && grant.isDefault && grant.status === "active");
  if (grants.some((grant) => (grant.credentialSecretRefs ?? []).some((ref) =>
    ref.secretId === input.secretId
      && (!rewritten(grant) || connectionCredentialConfigPath({ name: ref.configPath }) !== path))))
    return true;
  return companySecretHeldBeyondConnection(db, connection, input.secretId);
}

/** Token fields a legacy row may have inlined into `config.oauth`. */
export const INLINE_OAUTH_TOKEN_FIELDS = [
  "access_token",
  "refresh_token",
  "accessToken",
  "refreshToken",
  "client_secret",
  "clientSecret",
];

/**
 * Drop inline OAuth token material from a connection config, keeping the
 * non-secret identity (client id, issuer, registration source) a later
 * reconnect reuses. Current code stores tokens as secret refs, never in the
 * config; this exists so a row written by an older build cannot keep a usable
 * token after the operator removed the app.
 */
function withoutInlineOAuthTokens(
  config: Record<string, unknown>,
): Record<string, unknown> {
  const oauth = config.oauth;
  if (!oauth || typeof oauth !== "object" || Array.isArray(oauth))
    return config;
  const next = { ...(oauth as Record<string, unknown>) };
  let changed = false;
  for (const field of INLINE_OAUTH_TOKEN_FIELDS) {
    if (field in next) {
      delete next[field];
      changed = true;
    }
  }
  return changed ? { ...config, oauth: next } : config;
}

type RemovalDependencies = {
  options: { remoteHttpRequest?: (url: string, init: RequestInit) => Promise<Response> };
  secrets: ReturnType<typeof secretService>;
  runtimeSupervisor: Pick<ReturnType<typeof createToolRuntimeSupervisor>, "stopSlot">;
  vercelConnect: VercelConnectClient | null;
  currentCloudConnector: (companyId?: string, pinnedBrokerId?: string) => PaperclipCloudConnector | null | Promise<PaperclipCloudConnector | null>;
  getConnectionRow(idOrUid: string, companyId?: string): Promise<typeof toolConnections.$inferSelect>;
};

export function createConnectionRemoval(db: Db, { options, secrets, runtimeSupervisor, vercelConnect, currentCloudConnector, getConnectionRow }: RemovalDependencies) {
  const managedGoogleAccess = createManagedGoogleAccessRemoval(db, { currentCloudConnector });
  const antigravitySignIn = createAntigravitySignInRemoval(db, { secrets });
  /**
   * Split the secrets a connection points at into the ones it owns outright and
   * the ones another consumer still depends on.
   *
   * Removing an app is a credential revocation boundary (PAP-17119), but it must
   * never destroy a secret the operator manages by hand or shares with another
   * target. Two independent tests have to agree before a secret is destroyed:
   *
   * 1. Provenance — the key sits in the `tool_app.` namespace only the
   *    connect/reconnect/OAuth paths mint, or its user-secret definition does.
   *    Personal definitions must also have no declarations on other targets.
   * 2. Exclusivity — nothing outside this connection references it: no
   *    `company_secret_bindings` row from another target, and no other
   *    connection or connection grant naming the same secret id.
   *
   * A secret failing either test is reported as retained; removal still drops
   * this connection's binding and ref, so the connection loses the credential
   * either way. Retaining a secret nobody can reach is a leak of an unused row;
   * deleting one another target still resolves is an outage, so the ambiguous
   * case fails towards retention.
   */
async function classifyConnectionSecrets(
    connection: typeof toolConnections.$inferSelect,
    secretIds: string[],
  ): Promise<{ owned: string[]; retained: string[]; heldElsewhere: Set<string> }> {
    const unique = [
      ...new Set(
        secretIds.filter((id) => typeof id === "string" && id.length > 0),
      ),
    ];
    if (unique.length === 0) return { owned: [], retained: [], heldElsewhere: new Set() };

    const secretRows = await db
      .select({
        id: companySecrets.id,
        key: companySecrets.key,
        scope: companySecrets.scope,
        userSecretDefinitionId: companySecrets.userSecretDefinitionId,
      })
      .from(companySecrets)
      .where(
        and(
          eq(companySecrets.companyId, connection.companyId),
          inArray(companySecrets.id, unique),
        ),
      );
    const byId = new Map(secretRows.map((row) => [row.id, row]));

    const referencedElsewhere = await findSecretConsumers(db, {
      companyId: connection.companyId, connectionId: connection.id, secretIds: unique,
      removingConnection: true, liveOnly: false,
    });

    const definitionIds = secretRows.flatMap((row) => row.userSecretDefinitionId ? [row.userSecretDefinitionId] : []);
    const definitions = definitionIds.length ? await db.select().from(userSecretDefinitions)
      .where(and(eq(userSecretDefinitions.companyId, connection.companyId), inArray(userSecretDefinitions.id, definitionIds))) : [];
    const dedicatedDefinitions = new Set(definitions.filter((row) => row.key.startsWith(CONNECTION_OWNED_SECRET_KEY_PREFIX) || row.key.startsWith(`tool_oauth.${connection.id}.`)
      || row.key === `arcade_discovery.${connection.id}`).map((row) => row.id));
    const owned: string[] = [];
    const retained: string[] = [];
    for (const secretId of unique) {
      const row = byId.get(secretId);
      // No row means an earlier pass of this same removal already deleted it.
      // Hand it back as owned so a retry re-runs the (idempotent) revocation
      // instead of reporting a credential this connection never shared.
      if (!row) {
        owned.push(secretId);
        continue;
      }
      const dedicated = row.scope === "user" && row.userSecretDefinitionId
        ? dedicatedDefinitions.has(row.userSecretDefinitionId)
        : row.scope === "company" && row.userSecretDefinitionId === null
          && row.key.startsWith(CONNECTION_OWNED_SECRET_KEY_PREFIX);
      if (dedicated && !referencedElsewhere.has(secretId)) owned.push(secretId);
      else retained.push(secretId);
    }
    return { owned, retained, heldElsewhere: referencedElsewhere };
  }

  /**
   * A company secret this connection or its grants hold at a sign-in token
   * path can be neither bound nor read without a binding, but only while that
   * ref exists: the checks look for it (`findConnectionOAuthTokenSecretIds` in
   * secrets.ts). Removal keeps such a secret when its key is not one that
   * connection setup mints, and then clears the refs. So, before they go, give
   * each such kept secret the `connection_oauth` system purpose,
   * which the bind and read checks refuse on its own. A secret something
   * outside this connection holds is left as it is, so its holder can still
   * read it. This limits use only: whether removal may delete a secret is still
   * decided by `classifyConnectionSecrets` alone.
   */
  async function keepRetainedSignInTokensRestricted(
    connection: typeof toolConnections.$inferSelect,
    grants: Array<{ credentialSecretRefs: ToolCredentialSecretRef[] | null }>,
    retained: string[],
    heldElsewhere: Set<string>,
  ) {
    const tokenPaths: readonly string[] = CONNECTION_OAUTH_TOKEN_CONFIG_PATHS;
    const atTokenPath = new Set([...connection.credentialSecretRefs, ...grants.flatMap((grant) => grant.credentialSecretRefs ?? [])]
      .filter((ref) => tokenPaths.includes(ref.configPath)).map((ref) => ref.secretId));
    const secretIds = retained.filter((secretId) => atTokenPath.has(secretId) && !heldElsewhere.has(secretId));
    if (secretIds.length === 0) return;
    await db.update(companySecrets)
      .set({ systemPurpose: "connection_oauth", updatedAt: new Date() })
      .where(and(
        eq(companySecrets.companyId, connection.companyId),
        eq(companySecrets.scope, "company"),
        isNull(companySecrets.systemPurpose),
        inArray(companySecrets.id, secretIds),
      ));
  }

  /**
   * Remove an app: a credential-revoking teardown, not a status flip (PAP-17119).
   *
   * Order is the security property. Every database-side access path closes
   * first — grants, installs, the app-managed profile, gateway tokens minted
   * against it, outstanding OAuth state, the catalog, and the connection itself
   * — so the app is already undispatchable before the first call out to a secret
   * provider. Secret revocation runs last, and each secret's ref survives until
   * that secret is gone, so a provider that errors leaves the operation failed
   * closed and resumable: the credential is already unresolvable (its row is
   * marked deleted first), and retrying the same removal finishes the job.
   *
   * What stays behind is deliberate: the connection and application rows, their
   * ids, names and activity keep working so a later reconnect reuses the same
   * identity — but with no credential, no install and no profile, so
   * reconnecting has to ask for fresh authentication and rebuild access.
   */
async function removeConnection(
    connectionId: string,
    companyId?: string,
    actor?: ActorInfo,
  ): Promise<ToolConnectionRemovalResult> {
    await actor?.managementContext?.reauthorize();
    const connection = await getConnectionRow(connectionId, companyId);
    await assertMayChangeSharedConnection(db, connection.companyId, { connectionId: connection.id });
    const retirement = await withPhotonConnectionRetirement(db, connection.id, connection.companyId,
      () => removeConnectionUnlocked(connectionId, companyId, actor), connectionActorUserId(actor), actor?.managementContext);
    if (retirement.handled) return retirement.value;
    const [endpoint] = await db.select().from(chatEndpoints).where(and(eq(chatEndpoints.connectionId, connection.id), eq(chatEndpoints.companyId, connection.companyId), eq(chatEndpoints.provider, "slack")));
    if (!endpoint) return removeConnectionUnlocked(connectionId, companyId, actor);
    return chatCredentialMutationLease(db)(endpoint, async lease => {
      await db.transaction(async tx => {
        await lease.assertOwned(tx);
        const [currentEndpoint] = await tx
          .select({ status: chatEndpoints.status })
          .from(chatEndpoints)
          .where(eq(chatEndpoints.id, endpoint.id))
          .for("update");
        await tx.update(chatEndpoints).set({ status: "archived", updatedAt: new Date() }).where(eq(chatEndpoints.id, endpoint.id));
        await tx.update(toolConnections).set({ status: "archived", enabled: false, updatedAt: new Date() }).where(eq(toolConnections.id, connection.id));
        await stageSlackCloudEnrollmentIntent(tx as unknown as Db, endpoint.id, connectionActorUserId(actor), {
          workerManager: getRegisteredPluginWorkerManager(db),
        });
        if (currentEndpoint && currentEndpoint.status !== "archived") {
          emitChatChannelDisconnectedAfterCommit({
            endpoint,
            reason: "removed",
            previousStatus: currentEndpoint.status,
            actorUserId: connectionActorUserId(actor),
          });
        }
        await lease.assertOwned(tx);
      });
      await removeSlackRegistration(db, endpoint.id, lease);
      return removeConnectionUnlocked(connectionId, companyId, actor);
    });
  }

  async function removeConnectionUnlocked(connectionId: string, companyId?: string, actor?: ActorInfo): Promise<ToolConnectionRemovalResult> {
    await actor?.managementContext?.reauthorize();
    const connection = await getConnectionRow(connectionId, companyId);
    forgetMcpHttpSessions(connection.id);
    const now = new Date();
    const binding = actorBinding(actor);

    // Grants are read before they are revoked: a retried removal must still see
    // the credential refs of a grant an earlier pass already marked revoked.
    const grantRows = await db
      .select({
        id: connectionGrants.id,
        companyId: connectionGrants.companyId,
        connectionId: connectionGrants.connectionId,
        status: connectionGrants.status,
        kind: connectionGrants.kind,
        subjectUserId: connectionGrants.subjectUserId,
        subjectAgentId: connectionGrants.subjectAgentId,
        credentialSecretRefs: connectionGrants.credentialSecretRefs,
        providerTenant: connectionGrants.providerTenant,
        externalCredential: connectionGrants.externalCredential,
      })
      .from(connectionGrants)
      .where(
        and(
          eq(connectionGrants.companyId, connection.companyId),
          eq(connectionGrants.connectionId, connection.id),
        ),
      );
    const grantsToRevoke = grantRows.filter((row) => row.status !== "revoked");
    let secretsRevoked = 0;
    const providerAccessRemoval = await managedGoogleAccess.prepare(connection, grantRows, actor, {
      removingConnection: true,
      canRemoveSecret: async (secretId) => (await classifyConnectionSecrets(connection, [secretId])).owned.includes(secretId),
      removeSecret: async (secretId, expectedVersion) => {
        if (await secrets.remove(secretId, { expectedVersion, stillUsed: usedElsewhere(connection, secretId) })) secretsRevoked += 1;
      },
    });
    const signInRemoval = await antigravitySignIn.prepare(connection, grantRows, { removingConnection: true });
    // Fork: intent gateway cleanup now runs inside the grant transaction.
    let gatewayTokensRevoked = 0;
    let gatewaySessionsRevoked = 0;
    const releasedWaitPublications: ActivityPublication[] = [];
    await db.transaction(async (tx) => {
      if (grantsToRevoke.length > 0) await tx
        .update(connectionGrants)
        .set({
          status: "revoked",
          isDefault: false,
          revokedAt: now,
          revokedByAgentId:
            binding.actorType === "agent" ? binding.actorId : null,
          revokedByUserId:
            binding.actorType === "user" ? binding.actorId : null,
          updatedAt: now,
        })
        .where(
          inArray(
            connectionGrants.id,
            grantsToRevoke.map((row) => row.id),
          ),
        );
      await removeIntentProfiles(tx); // Fork: revoke grants, intent profiles and their policies in one commit.
      // Usage limits reported on a removed account no longer hold work. The
      // release commits with the revocation, so waiting work never outlives it.
      await releaseProviderLimitWaits(tx as unknown as Db, {
        companyId: connection.companyId, reason: "ai_connection_revoked",
        grantIds: grantRows.map((row) => row.id),
        publications: releasedWaitPublications,
        ...(binding.actorType && binding.actorId ? { actor: { actorType: binding.actorType, actorId: binding.actorId } } : {}),
      });
    });
    releasedWaitPublications.forEach(publishActivity);
    let externalCredentialCleanup: ToolConnectionRemovalSummary["externalCredentialCleanup"] =
      null;
    if (
      connection.credentialSource === "vercel_connect" &&
      connection.externalCredential
    ) {
      let attempted = 0;
      let revoked = 0;
      let failures = 0;
      let appSubjectCleanup: "not_applicable" | "manage_in_vercel" =
        "not_applicable";
      for (const grant of grantRows) {
        const request = vercelTokenRequest({
          credential: connection.externalCredential,
          grant,
          connectionId: connection.id,
          companyId: connection.companyId,
          resources: vercelConnectResourcesFor(connection),
        });
        vercelConnect?.evict(request);
        if (grant.externalCredential?.subjectType === "app") {
          appSubjectCleanup = "manage_in_vercel";
          continue;
        }
        if (grant.externalCredential?.subjectType !== "user") continue;
        attempted += 1;
        try {
          if (!vercelConnect) throw new Error("Vercel Connect unavailable");
          await vercelConnect.revoke(request);
          revoked += 1;
        } catch {
          failures += 1;
        }
      }
      externalCredentialCleanup = {
        provider: "vercel_connect",
        userSubjectsAttempted: attempted,
        userSubjectsRevoked: revoked,
        userSubjectFailures: failures,
        appSubjectCleanup,
        manageUrl: vercelConnectIntegrationStatus().manageUrl,
      };
    }

    // Bindings are how a credential reaches a runtime, so they go before the
    // provider round-trip rather than after it. They are also not needed to
    // finish the job: the refs on the connection row are what a resumed removal
    // reads to find the secrets it still owes a revocation.
    const removeSecretBindings = () => db
      .delete(companySecretBindings)
      .where(
        and(
          eq(companySecretBindings.companyId, connection.companyId),
          eq(companySecretBindings.targetType, "tool_connection"),
          eq(companySecretBindings.targetId, connection.id),
        ),
      )
      .returning({ id: companySecretBindings.id });
    const removedSecretBindings = await removeSecretBindings();

    const removedInstalls = await db
      .delete(toolConnectionInstalls)
      .where(
        and(
          eq(toolConnectionInstalls.companyId, connection.companyId),
          eq(toolConnectionInstalls.connectionId, connection.id),
        ),
      )
      .returning({ id: toolConnectionInstalls.id });

    // The app-managed profile exists only to carry this connection's action
    // selection, so it goes with the connection. Operator-authored profiles that
    // happen to mention the connection are left alone — the archived connection
    // is denied by the policy engine regardless.
    const [appProfile] = await db
      .select({ id: toolProfiles.id })
      .from(toolProfiles)
      .where(
        and(
          eq(toolProfiles.companyId, connection.companyId),
          eq(toolProfiles.profileKey, `app:${connection.id}`),
        ),
      )
      .limit(1);
    let appProfileOutcome: ToolConnectionRemovalSummary["appProfile"] =
      "absent";
    let appProfileEntriesRemoved = 0;
    let appProfileBindingsRemoved = 0;
    async function revokeGatewayCredentials(gatewayIds: string[], client: ToolAccessMutationDb) { // Fork: accept the caller's transaction.
      if (gatewayIds.length === 0) return;
      const revokedTokens = await client // Fork: keep gateway revocation atomic.
        .update(toolMcpGatewayTokens)
        .set({ revokedAt: now, updatedAt: now })
        .where(
          and(
            eq(toolMcpGatewayTokens.companyId, connection.companyId),
            inArray(toolMcpGatewayTokens.gatewayId, gatewayIds),
            isNull(toolMcpGatewayTokens.revokedAt),
          ),
        )
        .returning({ id: toolMcpGatewayTokens.id });
      gatewayTokensRevoked += revokedTokens.length;
      if (revokedTokens.length > 0) {
        gatewaySessionsRevoked += (
          await client // Fork: use the same transaction as the tokens.
            .update(toolGatewaySessions)
            .set({ revokedAt: now, updatedAt: now })
            .where(
              and(
                eq(toolGatewaySessions.companyId, connection.companyId),
                inArray(
                  toolGatewaySessions.gatewayTokenId,
                  revokedTokens.map((row) => row.id),
                ),
                isNull(toolGatewaySessions.revokedAt),
              ),
            )
            .returning({ id: toolGatewaySessions.id })
        ).length;
      }
    } // Fork: end shared gateway cleanup.
    if (appProfile) {
      appProfileEntriesRemoved = await db.transaction(async tx => {
        await tx.select({ id: toolProfiles.id }).from(toolProfiles)
          .where(and(eq(toolProfiles.companyId, connection.companyId), eq(toolProfiles.id, appProfile.id)))
          .for("no key update");
        return (await tx.delete(toolProfileEntries)
          .where(and(eq(toolProfileEntries.companyId, connection.companyId), eq(toolProfileEntries.profileId, appProfile.id)))
          .returning({ id: toolProfileEntries.id })).length;
      });
      appProfileBindingsRemoved = (
        await db
          .delete(toolProfileBindings)
          .where(
            and(
              eq(toolProfileBindings.companyId, connection.companyId),
              eq(toolProfileBindings.profileId, appProfile.id),
            ),
          )
          .returning({ id: toolProfileBindings.id })
      ).length;

      const gatewayRows = await db
        .select({ id: toolMcpGateways.id })
        .from(toolMcpGateways)
        .where(
          and(
            eq(toolMcpGateways.companyId, connection.companyId),
            eq(toolMcpGateways.profileId, appProfile.id),
          ),
        );
      if (gatewayRows.length === 0) {
        await db.delete(toolProfiles).where(eq(toolProfiles.id, appProfile.id));
        appProfileOutcome = "deleted";
      } else {
        // `tool_mcp_gateways.profile_id` is ON DELETE RESTRICT, so a gateway
        // pointing here keeps the row alive. Archive it instead — the policy
        // engine only consults `active` profiles, and it has no entries left —
        // and revoke the tokens those gateways already handed out, which are the
        // one credential a caller could still present.
        await db
          .update(toolProfiles)
          .set({ status: "archived", defaultAction: "deny", updatedAt: now })
          .where(eq(toolProfiles.id, appProfile.id));
        appProfileOutcome = "archived";
        await revokeGatewayCredentials(gatewayRows.map((row) => row.id), db); // Fork: retain the app path's existing client.
      }
    }

    // Fork: an intent profile and both kinds of policy live and die together with the grant.
    async function removeIntentProfiles(db: ToolAccessMutationDb) {
      const intentProfiles = await db
        .select({ id: toolProfiles.id })
        .from(toolProfiles)
        .where(
          and(
            eq(toolProfiles.companyId, connection.companyId),
            sql`${toolProfiles.metadata}->>'source' = 'connection_intent'`,
            sql`${toolProfiles.metadata}->>'connectionId' = ${connection.id}`,
          ),
        ).orderBy(toolProfiles.id).for("update"); // Fork: serialize against profile and grant edits.
      if (intentProfiles.length > 0) {
        const intentProfileIds = intentProfiles.map((row) => row.id);
        const intentGateways = await db
          .select({ id: toolMcpGateways.id, profileId: toolMcpGateways.profileId })
          .from(toolMcpGateways)
          .where(and(
            eq(toolMcpGateways.companyId, connection.companyId),
            inArray(toolMcpGateways.profileId, intentProfileIds),
          ));
        const gatewayProfileIds = new Set(intentGateways.map((row) => row.profileId));
        await db.delete(toolProfileEntries).where(and(
          eq(toolProfileEntries.companyId, connection.companyId),
          inArray(toolProfileEntries.profileId, intentProfileIds),
        ));
        await db.delete(toolProfileBindings).where(and(
          eq(toolProfileBindings.companyId, connection.companyId),
          inArray(toolProfileBindings.profileId, intentProfileIds),
        ));
        const deletableIds = intentProfileIds.filter((id) => !gatewayProfileIds.has(id));
        const archivableIds = intentProfileIds.filter((id) => gatewayProfileIds.has(id));
        if (deletableIds.length > 0) {
          await db.delete(toolProfiles).where(inArray(toolProfiles.id, deletableIds));
        }
        if (archivableIds.length > 0) {
          await db
            .update(toolProfiles)
            .set({ status: "archived", defaultAction: "deny", updatedAt: now })
            .where(inArray(toolProfiles.id, archivableIds));
          await revokeGatewayCredentials(intentGateways.map((row) => row.id), db); // Fork: use the removal transaction.
        }
      }
      await deleteConnectionIntentPolicies(db, {
        companyId: connection.companyId,
        connectionId: connection.id,
      });
    }

    // A local runtime already holds the injected credential inside a live child
    // process, so archiving rows is not enough — the process itself is an access
    // path. Stopping is best effort on purpose: if the supervisor cannot be
    // reached, revoking the credential anyway (so nothing can start again) beats
    // abandoning the teardown, and the warning says which slot was left running.
    let runtimeSlotsStopped = 0;
    const runtimeSlotRows = await db
      .select({ id: toolRuntimeSlots.id, status: toolRuntimeSlots.status })
      .from(toolRuntimeSlots)
      .where(
        and(
          eq(toolRuntimeSlots.companyId, connection.companyId),
          eq(toolRuntimeSlots.connectionId, connection.id),
        ),
      );
    for (const slot of runtimeSlotRows) {
      if (slot.status === "stopped") continue;
      try {
        await runtimeSupervisor.stopSlot({
          companyId: connection.companyId,
          slotId: slot.id,
          reason: "connection_removed",
        });
        runtimeSlotsStopped += 1;
      } catch (error) {
        logger.warn(
          {
            err: error,
            companyId: connection.companyId,
            connectionId: connection.id,
            slotId: slot.id,
          },
          "tool connection removal could not stop a runtime slot",
        );
      }
    }

    // The catalog stays as history, but `removed` is the status that stops a
    // standing trust rule from auto-allowing one of these actions again.
    const removedCatalogEntries = await db
      .update(toolCatalogEntries)
      .set({ status: "removed", updatedAt: now })
      .where(
        and(
          eq(toolCatalogEntries.companyId, connection.companyId),
          eq(toolCatalogEntries.connectionId, connection.id),
          ne(toolCatalogEntries.status, "removed"),
        ),
      )
      .returning({ id: toolCatalogEntries.id });

    // An authorization already in flight would otherwise come back and mint a
    // fresh token for an app the operator just removed.
    const discardedOAuthStates = await db
      .delete(toolOauthStates)
      .where(
        and(
          eq(toolOauthStates.companyId, connection.companyId),
          eq(toolOauthStates.connectionId, connection.id),
        ),
      )
      .returning({ state: toolOauthStates.state });

    // Token-derived material in the issuance ledger is not an access path —
    // nothing validates against it — but there is no reason to keep a hash of a
    // credential the operator asked us to revoke. Path, outcome, actor and time
    // stay, so the usage history survives.
    const clearedIssuanceHashes = await db
      .update(connectionTokenIssuances)
      .set({ tokenHash: null })
      .where(
        and(
          eq(connectionTokenIssuances.companyId, connection.companyId),
          eq(connectionTokenIssuances.connectionId, connection.id),
          sql`${connectionTokenIssuances.tokenHash} is not null`,
        ),
      )
      .returning({ id: connectionTokenIssuances.id });

    const archived = await db.transaction(async (tx) => {
      if (connection.transport === "chat_sdk") await notifyChatEndpointWork(tx, connection.id, connection.companyId);
          if (connection.transport === "voice") await notifyVoiceChange(tx, { kind: "connection", id: connection.id });
      await notifyGitHubCredentialChange(tx, connection);
      await notifyToolConnectionHealth(tx, connection);
      await tx.select({ id: toolApplications.id }).from(toolApplications)
        .where(and(eq(toolApplications.id, connection.applicationId), eq(toolApplications.companyId, connection.companyId)))
        .for("update");
      const [updatedConnection] = await tx
        .update(toolConnections)
        .set({ status: "archived", enabled: false, updatedAt: now })
        .where(eq(toolConnections.id, connection.id))
        .returning();
      if (!updatedConnection) throw notFound("Tool connection not found");
      const closedToolCalls = await tx
        .update(toolInvocations)
        .set({
          status: "cancelled",
          errorCode: "connection_removed",
          errorMessage: "The connection was removed before this tool call finished.",
          completedAt: now,
          updatedAt: now,
        })
        .where(and(
          eq(toolInvocations.companyId, connection.companyId),
          eq(toolInvocations.connectionId, connection.id),
          abandonedInvocationSql(connection.companyId),
        ))
        .returning({ id: toolInvocations.id });
      await deleteGoogleContentWhenAccessEnds(tx as unknown as Db, updatedConnection, "connection_removed", contentDeletionActor(actor));

      const remainingConnections = await tx
        .select({ id: toolConnections.id })
        .from(toolConnections)
        .where(
          and(
            eq(toolConnections.applicationId, updatedConnection.applicationId),
            ne(toolConnections.status, "archived"),
          ),
        )
        .limit(1);

      let applicationArchived = false;
      if (remainingConnections.length === 0) {
        const [application] = await tx
          .update(toolApplications)
          .set({ status: "archived", archivedAt: now, updatedAt: now })
          .where(
            and(
              eq(toolApplications.id, updatedConnection.applicationId),
              ne(toolApplications.status, "archived"),
            ),
          )
          .returning({ id: toolApplications.id });
        applicationArchived = Boolean(application);
      }

      return { connection: updatedConnection, applicationArchived, openToolCallsClosed: closedToolCalls.length };
    });
    emitConnectionUpdated(archived.connection, connection, "archive");

    // Hosted work needs its credential to stop. Agent/viewer access is already
    // revoked above; retain cleanup authority until provider shutdown confirms.
    if (isBrowserUseConnection(connection)) {
      await browserUseService(db, options.remoteHttpRequest).stopBeforeCredentialRemoval(connection.companyId, connection.id);
    }

    const providerAccess = providerAccessRemoval ? await providerAccessRemoval.send() : null;
    const signIn = signInRemoval ? await signInRemoval.send() : null;
    const retainedGrantIds = signInRemoval?.retainedGrantIds() ?? [];

    // Only now, with every access path closed, revoke the credentials. Each
    // `secrets.remove` marks the row deleted before it calls the provider, so a
    // provider error leaves an unresolvable secret and a resumable removal
    // rather than a half-open app.
    // Fork: a reconnect may have saved another key since this removal read the
    // connection. None does once it is archived, so its row and its grants as
    // they are from then on name every key beside the ones read at the start.
    const grantRowsAtArchive = await db.select({ credentialSecretRefs: connectionGrants.credentialSecretRefs }).from(connectionGrants)
      .where(and(eq(connectionGrants.companyId, connection.companyId), eq(connectionGrants.connectionId, connection.id)));
    const candidateSecretIds = [
      ...[connection, archived.connection].flatMap((row) => [
        ...Object.values(asRecord(row.config.aggregatorDiscovery)).flatMap(value => typeof asRecord(value).secretId === "string" ? [asRecord(value).secretId as string] : []),
        ...row.credentialRefs.map((ref) => ref.secretId),
        ...row.credentialSecretRefs.map((ref) => ref.secretId),
      ]),
      ...[...grantRows, ...grantRowsAtArchive].flatMap((grant) =>
        (grant.credentialSecretRefs ?? []).map((ref) => ref.secretId),
      ),
    ];
    const { owned, retained, heldElsewhere } = await classifyConnectionSecrets(
      connection,
      candidateSecretIds,
    );
    for (const secretId of owned) {
      const removed = await secrets.remove(secretId, { stillUsed: usedElsewhere(connection, secretId) });
      if (removed) secretsRevoked += 1;
      // Somebody took it up since it was classified: it's his now.
      else if (await usedElsewhere(connection, secretId)(db)) {
        retained.push(secretId);
        heldElsewhere.add(secretId);
      }
    }
    await keepRetainedSignInTokensRestricted(connection, [...grantRows, archived.connection, ...grantRowsAtArchive], retained, heldElsewhere);

    const credentialRefsCleared =
      connection.credentialRefs.length + connection.credentialSecretRefs.length;
    const [cleared] = await db
      .update(toolConnections)
      .set({
        credentialRefs: [],
        credentialSecretRefs: [],
        config: withoutInlineOAuthTokens(connection.config),
        transportConfig: withoutInlineOAuthTokens(connection.transportConfig),
        updatedAt: now,
      })
      .where(eq(toolConnections.id, connection.id))
      .returning();
    if (
      grantRows.some((grant) => (grant.credentialSecretRefs ?? []).length > 0)
    ) {
      await db
        .update(connectionGrants)
        .set({ credentialSecretRefs: [], updatedAt: now })
        .where(
          and(
            eq(connectionGrants.companyId, connection.companyId),
            eq(connectionGrants.connectionId, connection.id),
            eq(connectionGrants.status, "revoked"),
            ...(retainedGrantIds.length > 0 ? [notInArray(connectionGrants.id, retainedGrantIds)] : []),
          ),
        );
    }

    // An edit that landed meanwhile bound the keys it named, which may be
    // somebody else's and stay. Nothing binds them to this connection now.
    removedSecretBindings.push(...await removeSecretBindings());

    return {
      connection: toConnection(cleared ?? archived.connection),
      removal: {
        secretsRevoked,
        secretsRetainedShared: retained.length,
        credentialRefsCleared,
        secretBindingsRemoved: removedSecretBindings.length,
        grantsRevoked: grantsToRevoke.length,
        installsRemoved: removedInstalls.length,
        appProfile: appProfileOutcome,
        appProfileEntriesRemoved,
        appProfileBindingsRemoved,
        catalogEntriesMarkedRemoved: removedCatalogEntries.length,
        oauthStatesDiscarded: discardedOAuthStates.length,
        tokenIssuanceHashesCleared: clearedIssuanceHashes.length,
        runtimeSlotsStopped,
        gatewayTokensRevoked,
        gatewaySessionsRevoked,
        applicationArchived: archived.applicationArchived,
        openToolCallsClosed: archived.openToolCallsClosed,
        externalCredentialCleanup,
        ...(providerAccess ? { providerAccess } : {}),
        ...(signIn ? { signInRemoval: signIn } : {}),
      },
    };
  }
  return removeConnection;
}

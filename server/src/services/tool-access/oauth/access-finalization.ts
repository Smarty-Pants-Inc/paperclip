import { ownSignInAccess, savedOwnAccess } from "./own-sign-in-access.fork.js";
import { savedAccessResult } from "./saved-access-result.fork.js";
import { notifyGitHubCredentialChange } from "../../github-connection-notifications.js";
import { notifyToolConnectionHealth, writeToolConnectionHealthChange } from "../../tool-connection-health-notifications.js";
import { connectionActorUserId } from "../actor.js";
import type { ActorInfo } from "../types.js";
import { connectionMethodForConnection } from "../connection-methods.js";
import { emitConnectionUpdated } from "../../connector-telemetry.js";
import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray, or } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { connectionGrantMembers, connectionGrantDelegations, connectionGrants, companySecrets, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import type { FinishToolApp, FinishToolAppResult, FinalizeOAuthAccess, ToolCredentialSecretRef } from "@paperclipai/shared";
import { getConnectableAppDefinition, recommendedDefaultsForApp } from "@paperclipai/shared";
import { badRequest, conflict, forbidden, unprocessable } from "../../../errors.js";
import { secretService } from "../../secrets.js";

import type { OAuthCredentialStore } from "./credential-store.js";

import type { FinishConnectionSetup } from "../catalog/contracts.js";
import type { ConnectionSetupPolicy } from "../connections/setup-policy.js";
import { connectionRemovedOrSignInCancelled, lockConnectionForSignIn } from "../connections/first-sign-in.js";
import { alignSharedCredentialRefs, connectionOwnRefs, keepRefsTakenOff, onlySharedCredentialRefs } from "../connections/organization-grant.js";
import { withAccessTokenHeader, withOwnRefs } from "../connections/own-credential-paths.js";
import { oauthGrantConfig } from "./client-settings.js";
import { asRecord } from "./metadata.js";

type Dependencies = {
  getConnectionRow(idOrUid: string, companyId?: string): Promise<typeof toolConnections.$inferSelect>;
  secrets: ReturnType<typeof secretService>;
  store: Pick<OAuthCredentialStore, "createOrRotateOAuthSecret" | "syncCredentialBindings">;
  assertAgentsInCompany(companyId: string, agentIds: string[]): Promise<void>;
  finishGalleryAppConnection: FinishConnectionSetup;
  assertConnectorConnectionSetupEnabled: ConnectionSetupPolicy["assertConnectorConnectionSetupEnabled"];
};

export function createOAuthAccessFinalization(db: Db, dependencies: Dependencies) {
  const { getConnectionRow, secrets, store, assertAgentsInCompany, finishGalleryAppConnection } = dependencies;
  const { createOrRotateOAuthSecret, syncCredentialBindings } = store;
  const lockGrant = async (tx: Pick<Db, "select">, grant: Pick<typeof connectionGrants.$inferSelect, "id" | "companyId">) =>
    (await tx.select().from(connectionGrants).where(and(eq(connectionGrants.id, grant.id), eq(connectionGrants.companyId, grant.companyId))).for("update"))[0];
  /**
   * Finish the one decision that cannot safely be guessed for a browser OAuth
   * connection: whether the consenting identity stays personal or becomes the
   * company's shared identity. The provider callback always writes a fresh
   * token to the consenting user's grant first. Only this explicit endpoint may
   * promote it to company-scoped secrets.
   */
async function finalizeOAuthAccess(
    companyId: string,
    connectionId: string,
    input: FinalizeOAuthAccess,
    actor?: ActorInfo,
    requestingAgentId?: string,
    setupAccess?: FinishToolApp["access"],
  ): Promise<FinishToolAppResult> {
    await actor?.managementContext?.reauthorize();
    if (requestingAgentId)
      await assertAgentsInCompany(companyId, [requestingAgentId]);
    let connection = await getConnectionRow(connectionId, companyId);
    const preFinalizeLifecycle = {
      status: connection.status,
      enabled: connection.enabled,
    };
    if (connection.authKind !== "oauth")
      throw badRequest("This connection does not use browser sign-in");
    if (connectionRemovedOrSignInCancelled(connection))
      throw conflict("Archived app connections cannot be finished");
    await dependencies.assertConnectorConnectionSetupEnabled(connection);
    const actorUserId = connectionActorUserId(actor);
    if (!actorUserId)
      throw badRequest("Finishing browser sign-in requires a signed-in user");
    // Fork: a person's own sign-in stays as it was saved, and never turns back on what was taken away. Checked before
    // anything is written.
    const ownFinish = !requestingAgentId && input.grantKind === "user";
    const savedAccess = ownFinish ? await savedOwnAccess(db, connection) : "never_saved";
    if (savedAccess === "taken_away")
      throw conflict("Access to this app was taken away. Give it back on the app's Permissions page.");

    const [personalGrant] = await db
      .select()
      .from(connectionGrants)
      .where(
        and(
          eq(connectionGrants.companyId, companyId),
          eq(connectionGrants.connectionId, connection.id),
          eq(connectionGrants.kind, "user"),
          eq(connectionGrants.subjectUserId, actorUserId),
        ),
      )
      .limit(1);

    if (connection.credentialSource === "vercel_connect") {
      const [organizationGrant] = await db
        .select()
        .from(connectionGrants)
        .where(
          and(
            eq(connectionGrants.companyId, companyId),
            eq(connectionGrants.connectionId, connection.id),
            eq(connectionGrants.kind, "organization"),
            eq(connectionGrants.isDefault, true),
          ),
        )
        .limit(1);
      const selectedGrant =
        input.grantKind === "user" ? personalGrant : organizationGrant;
      if (
        !selectedGrant ||
        selectedGrant.status !== "active" ||
        !selectedGrant.externalCredential
      ) {
        throw conflict(
          "The selected Vercel Connect identity is missing. Authorize this connection again.",
        );
      }
      const expectedPolicy = input.grantKind === "user" ? "per_user" : "shared";
      if (connection.credentialPolicy !== expectedPolicy) {
        throw conflict(
          "Vercel Connect identity scope is fixed when the connector is attached. Create a new connection to change it.",
        );
      }
    } else if (input.grantKind === "user") {
      connection = await writeToolConnectionHealthChange(db, connection, async tx => {
        // Read under the locks, the grant's before the connection's: a sharing
        // may have moved this identity to the company since.
        const ownGrant = personalGrant && await lockGrant(tx, personalGrant);
        const locked = await lockConnectionForSignIn(tx, connection);
        if (!ownGrant || ownGrant.status !== "active" || ownGrant.credentialSecretRefs.length === 0) {
          throw conflict(
            "Your connected identity is missing. Connect this app again before choosing Just me.",
          );
        }
        if (locked.credentialPolicy === "shared" && locked.credentialSecretRefs.length > 0) {
          throw conflict("This connection already uses a company identity");
        }
        await notifyGitHubCredentialChange(tx, connection);
        const [updated] = await tx
          .update(toolConnections)
          .set({
            credentialPolicy: "per_user",
            credentialRefs: withAccessTokenHeader(locked.credentialRefs, null),
            credentialSecretRefs: withOwnRefs(locked.credentialSecretRefs, { "oauth.access_token": null, "oauth.refresh_token": null }),
            status: "active",
            enabled: true,
            updatedAt: new Date(),
          })
          .where(
            and(
              eq(toolConnections.id, connection.id),
              eq(toolConnections.companyId, companyId),
            ),
          )
          .returning();
        await syncCredentialBindings(
          updated,
          ownGrant.credentialSecretRefs,
          tx,
        );
        return updated;
      });
    } else if (
      connection.credentialPolicy !== "shared" ||
      connection.credentialSecretRefs.length === 0
    ) {
      if (
        !personalGrant ||
        personalGrant.status !== "active" ||
        personalGrant.credentialSecretRefs.length === 0
      ) {
        throw conflict(
          "Your connected identity is missing. Connect this app again before sharing it.",
        );
      }

      const personalSecretIds = personalGrant.credentialSecretRefs.map(
        (ref) => ref.secretId,
      );
      const personalSecretRows = await db
        .select({
          id: companySecrets.id,
          scope: companySecrets.scope,
          ownerUserId: companySecrets.ownerUserId,
          userSecretDefinitionId: companySecrets.userSecretDefinitionId,
          latestVersion: companySecrets.latestVersion,
        })
        .from(companySecrets)
        .where(
          and(
            eq(companySecrets.companyId, companyId),
            inArray(companySecrets.id, personalSecretIds),
          ),
        );
      const personalSecretById = new Map(
        personalSecretRows.map((row) => [row.id, row]),
      );
      const promotedRefs: ToolCredentialSecretRef[] = [];
      try {
        for (const ref of personalGrant.credentialSecretRefs) {
          const secretRow = personalSecretById.get(ref.secretId);
          if (
            !secretRow ||
            secretRow.scope !== "user" ||
            secretRow.ownerUserId !== actorUserId ||
            !secretRow.userSecretDefinitionId
          ) {
            throw forbidden(
              "Only your own connected identity can be shared with the company",
            );
          }
          if (
            ref.configPath !== "oauth.access_token" &&
            ref.configPath !== "oauth.refresh_token" &&
            ref.configPath !== "oauth.client_secret"
          ) {
            throw badRequest(
              "The connected identity contains an unsupported OAuth credential",
            );
          }
          const resolved = await secrets.resolveUserSecretValue(
            companyId,
            {
              definitionId: secretRow.userSecretDefinitionId,
              responsibleUserId: actorUserId,
              version: ref.versionSelector ?? "latest",
            },
            {
              consumerType: "tool_connection",
              consumerId: connection.id,
              responsibleUserId: actorUserId,
              actorType: "user",
              actorId: actorUserId,
            },
          );
          if (!resolved)
            throw unprocessable("The connected identity could not be read");
          const promoted = await createOrRotateOAuthSecret({
            companyId,
            connection,
            configPath: ref.configPath,
            label: ref.label ?? "OAuth credential",
            value: resolved.value,
            actor,
            existingRefs: promotedRefs,
          });
          promotedRefs.push({ ...ref, ...promoted });
        }

        const accessRef = promotedRefs.find(
          (ref) => ref.configPath === "oauth.access_token",
        );
        if (!accessRef)
          throw unprocessable(
            "The connected identity is missing its OAuth access token",
          );
        const nowAt = new Date();
        await db.transaction(async (tx) => {
          await tx.select({ id: connectionGrants.id }).from(connectionGrants)
            .where(and(eq(connectionGrants.companyId, companyId), eq(connectionGrants.connectionId, connection.id),
              or(eq(connectionGrants.id, personalGrant.id), and(eq(connectionGrants.kind, "organization"), eq(connectionGrants.isDefault, true)))))
            .orderBy(connectionGrants.id).for("update");
          await tx.select({ id: toolApplications.id }).from(toolApplications)
            .where(and(eq(toolApplications.id, connection.applicationId), eq(toolApplications.companyId, companyId)))
            .for("update");
          const locked = await lockConnectionForSignIn(tx, connection);
          // The copies above are of the sign-in as it was read. A renewal that
          // is under way, or has ended since, replaces its tokens.
          const ownGrant = await lockGrant(tx, personalGrant);
          const versions = new Map((await tx.select({ id: companySecrets.id, latestVersion: companySecrets.latestVersion }).from(companySecrets)
            .where(and(eq(companySecrets.companyId, companyId), inArray(companySecrets.id, personalSecretIds)))).map((row) => [row.id, row.latestVersion]));
          const lease = asRecord(oauthGrantConfig(ownGrant ?? personalGrant).refreshLease);
          if (ownGrant?.status !== "active"
            || !isDeepStrictEqual(ownGrant.credentialSecretRefs, personalGrant.credentialSecretRefs)
            || personalSecretRows.some((row) => versions.get(row.id) !== row.latestVersion)
            || (typeof lease.expiresAt === "string" && Date.parse(lease.expiresAt) > Date.now())) {
            throw conflict("Your sign-in to this app is changing right now. Try again in a moment.", {
              code: "connected_identity_changed", retryable: true,
            });
          }
          // The company's connection goes on with every credential of its own
          // that an organization grant can carry, as it is under the lock.
          const { credentialRefs, credentialSecretRefs } = await onlySharedCredentialRefs(tx, companyId,
            await alignSharedCredentialRefs(tx, companyId, {
              credentialRefs: withAccessTokenHeader(locked.credentialRefs, accessRef),
              credentialSecretRefs: withOwnRefs(locked.credentialSecretRefs, {
                "oauth.access_token": null, "oauth.refresh_token": null,
                ...Object.fromEntries(promotedRefs.map((ref) => [ref.configPath, ref])),
              }),
            }, "credentialSecretRefs", locked.credentialSecretRefs));
          const [existingOrganizationGrant] = await tx
            .select()
            .from(connectionGrants)
            .where(
              and(
                eq(connectionGrants.companyId, companyId),
                eq(connectionGrants.connectionId, connection.id),
                eq(connectionGrants.kind, "organization"),
                eq(connectionGrants.isDefault, true),
              ),
            )
            .limit(1);
          let organizationGrantId: string;
          if (existingOrganizationGrant) {
            organizationGrantId = existingOrganizationGrant.id;
            await tx
              .update(connectionGrants)
              .set({
                providerTenant: ownGrant.providerTenant,
                credentialSecretRefs,
                status: "active",
                revokedAt: null,
                revokedByAgentId: null,
                revokedByUserId: null,
                updatedAt: nowAt,
              })
              .where(and(eq(connectionGrants.id, existingOrganizationGrant.id), eq(connectionGrants.companyId, companyId)));
          } else {
            const [createdOrganizationGrant] = await tx
              .insert(connectionGrants)
              .values({
                companyId,
                connectionId: connection.id,
                kind: "organization",
                subjectUserId: null,
                providerTenant: ownGrant.providerTenant,
                credentialSecretRefs,
                status: "active",
                isDefault: true,
                createdByUserId: actorUserId,
              })
              .returning({ id: connectionGrants.id });
            organizationGrantId = createdOrganizationGrant.id;
          }
          // Empty audience rows are the canonical "everyone in the company".
          await tx
            .delete(connectionGrantMembers)
            .where(
              and(
                eq(connectionGrantMembers.companyId, companyId),
                eq(connectionGrantMembers.grantId, organizationGrantId),
              ),
            );
          await tx
            .delete(connectionGrantDelegations)
            .where(
              and(
                eq(connectionGrantDelegations.companyId, companyId),
                eq(connectionGrantDelegations.grantId, personalGrant.id),
              ),
            );
          await tx
            .update(connectionGrants)
            .set({
              credentialSecretRefs: [],
              status: "revoked",
              revokedAt: nowAt,
              revokedByUserId: actorUserId,
              updatedAt: nowAt,
            })
            .where(and(eq(connectionGrants.id, personalGrant.id), eq(connectionGrants.companyId, companyId)));
          await notifyToolConnectionHealth(tx, connection);
          [connection] = await tx
            .update(toolConnections)
            .set({
              credentialPolicy: "shared",
              credentialSecretRefs,
              credentialRefs,
              status: "active",
              enabled: true,
              updatedAt: nowAt,
            })
            .where(
              and(
                eq(toolConnections.id, connection.id),
                eq(toolConnections.companyId, companyId),
              ),
            )
            .returning();
          await keepRefsTakenOff(tx, connection, connectionOwnRefs(locked), connectionOwnRefs(connection));
          await syncCredentialBindings(connection, [], tx);
        });
      } catch (error) {
        await Promise.all(
          promotedRefs.map((ref) =>
            secrets.remove(ref.secretId).catch(() => undefined),
          ),
        );
        throw error;
      }
      // The source values are no longer referenced by either grant or
      // connection. Removing them makes the promotion a move, not a copy.
      for (const secretId of personalSecretIds) await secrets.remove(secretId);
    }

    // Both identity branches above commit their own lifecycle write (draft ->
    // active) before `finishGalleryAppConnection` re-reads the row, so that
    // step alone would never observe this transition. This is the OAuth
    // access-finalization step of the same gallery setup flow (Apps and inline
    // task cards both reach it), hence `gallery`.
    emitConnectionUpdated(connection, preFinalizeLifecycle, "gallery");
    if (ownFinish && savedAccess === "in_force") return await savedAccessResult(db, connection);
    const ownAccess = ownFinish ? await ownSignInAccess(db, connection, actorUserId) : null;
    const catalog = await db
      .select()
      .from(toolCatalogEntries)
      .where(
        and(
          eq(toolCatalogEntries.companyId, companyId),
          eq(toolCatalogEntries.connectionId, connection.id),
          eq(toolCatalogEntries.status, "active"),
        ),
      );
    const sourceTemplateKey =
      typeof connection.config.sourceTemplateKey === "string"
        ? connection.config.sourceTemplateKey
        : null;
    const galleryEntry = sourceTemplateKey
      ? getConnectableAppDefinition(sourceTemplateKey)
      : null;
    const defaults = galleryEntry
      ? recommendedDefaultsForApp(
          galleryEntry,
          connectionMethodForConnection(galleryEntry, connection).key,
        )
      : { askFirstRiskLevels: [] };
    const askFirstRiskLevels = new Set(
      Array.isArray(defaults.askFirstRiskLevels)
        ? defaults.askFirstRiskLevels.filter(
            (value): value is string => typeof value === "string",
          )
        : [],
    );
    const finished = await finishGalleryAppConnection(
      companyId,
      connection.id,
      {
        enabledCatalogEntryIds: catalog.map((entry) => entry.id),
        askFirstCatalogEntryIds: catalog
          .filter((entry) => askFirstRiskLevels.has(entry.riskLevel))
          .map((entry) => entry.id),
        access: setupAccess ?? ownAccess ?? (requestingAgentId
          ? { agentIds: [requestingAgentId] }
          : "all_agents"),
        preserveExistingAccess: Boolean(requestingAgentId),
      },
      actor,
    );
    // A person's own sign-in: the finish above has saved exactly its agents.
    if (!setupAccess && !ownAccess) await db
      .insert(toolConnectionInstalls)
      .values({
        companyId,
        connectionId: connection.id,
        targetType: requestingAgentId ? "agent" : "company",
        targetId: requestingAgentId ?? companyId,
        createdByUserId: actorUserId,
      })
      .onConflictDoNothing();
    return finished;
  }
  return finalizeOAuthAccess;
}

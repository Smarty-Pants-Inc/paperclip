import { writeToolConnectionHealthChange } from "../../tool-connection-health-notifications.js";
import { connectorToolPolicy } from "../../connectors/tool-policy.js";

function pluginDeclaredRisk(descriptor: { annotations?: Record<string, unknown> | null }) {
  const declared = descriptor.annotations?.paperclipRisk;
  return declared === "read" || declared === "write" || declared === "destructive" ? declared : "write";
}
import { ADD_APP_URL, CREDENTIAL_DESTINATION_CHANGED } from "../../connection-credential-destination.js";
import { connectionSetupUrl, connectionReconnectUrl } from "../identifiers.js";
import { createToolRuntimeSlots } from "../runtime/slots.js";
import type { ActorInfo, ToolAccessMutationDb } from "../types.js";
import { connectionMethodForConnection, projectedConnectionHeaders } from "../connection-methods.js";
import { stableHash, descriptorHash } from "../../tool-catalog-hash.js";
import { nativeProviderCatalogFor } from "../../native-provider-catalogs.js";
import { restConnectorFor } from "../../connectors/rest-registry.js";
import {
  paperclipAuthoredToolTitle,
  paperclipDefinedTool,
  shippedPaperclipSchemaHashes,
} from "../../connectors/paperclip-defined-tools.js";
import { googleWorkspaceToolTarget, googleWorkspaceGrantedScopes, isGoogleWorkspaceToolGranted, isGoogleWorkspaceUnifiedSlug } from "@paperclipai/shared";
import { retainMcpConnectionFailure } from "../../mcp-connection-failure.js";
import { isRemoteMcpConnectorMethod } from "@paperclipai/shared";
import { and, eq, inArray, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { connectionGrants, toolApplications, toolCatalogEntries, toolConnections, toolRuntimeSlots } from "@paperclipai/db";
import type { ToolCatalogRefreshResult } from "@paperclipai/shared";
import { getConnectableAppDefinition, isGoogleWorkspaceConnectorProfileId } from "@paperclipai/shared";
import { isGoogleWorkspaceConnection } from "../connections/google-content-retention.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import { HttpError, unprocessable } from "../../../errors.js";
import { logger } from "../../../middleware/logger.js";
import { mcpSkillsService } from "../../mcp-skills.js";
import { isRailwayEndpoint, isRailwayToolBlocked } from "../../railway.js";

import type { ToolAccessAudit } from "../audit.js";
import type { ConnectionCredentialAccess } from "../credential-access.js";
import type { ConnectionSetupPolicy } from "../connections/setup-policy.js";
import { UNDECIDED_ACTION, type CatalogDefaultAccess } from "./default-access.js";
import type { ConnectionHealth } from "./health.js";
import { isAgentMailConnection, type ToolCatalogDiscovery } from "./discovery.js";
import type { ConnectionRef } from "./contracts.js";
import { ConnectionEditedDuringCheck, type WithMatchingRead } from "./matching-read.js";
import { assertIssuedForAddress } from "../../connection-address-current.js";
import { classifyRisk, shouldQuarantineNewEntries, isGoogleWorkspaceToolAllowed, type McpToolDescriptor } from "./descriptors.js";
import { toConnection } from "../connections/projection.js";
import { toCatalogEntry } from "./projection.js";
import { NEW_WRITE_TOOL_REASON } from "./new-write-tool.fork.js";
import { healthFailureHttpStatus, isCallerAuthorizationFailure, sanitizeHttpFailure, unreachableServerRemediation } from "./failures.js";
import { asServerUpkeep, ownerOnlySharedContentEnabled } from "../../owner-only-shared-content.js";
import { mayDecideAccess } from "../../shared-content-write-guard.js";
function asRecord(value: unknown): Record<string, unknown> {
  if (value && typeof value === "object" && !Array.isArray(value))
    return value as Record<string, unknown>;
  return {};
}

type PublicationDependencies = {
  now: () => Date;
  audit: ToolAccessAudit;
  getConnectionRow(idOrUid: string, companyId?: string): Promise<typeof toolConnections.$inferSelect>;
  discoverTools: ToolCatalogDiscovery["discoverTools"];
  discoverSkills?: ToolCatalogDiscovery["discoverSkills"];
  /** Fork: runs a refresh on a connection and the grant that belongs with it. Without it, discovery reads the grant itself. */
  withMatchingRead?: WithMatchingRead;
  assertConnectorConnectionSetupEnabled: ConnectionSetupPolicy["assertConnectorConnectionSetupEnabled"];
  updateConnectionHealth: ConnectionHealth["updateConnectionHealth"];
  vaultGrantForConnection: ConnectionCredentialAccess["vaultGrantForConnection"];
  ensureRuntimeSlot: ReturnType<typeof createToolRuntimeSlots>["ensureRuntimeSlot"];
  enableCatalogEntriesByDefault: CatalogDefaultAccess["enableCatalogEntriesByDefault"];
};

export function createToolCatalogPublication(db: Db, { now, audit, getConnectionRow, discoverTools, discoverSkills, withMatchingRead, assertConnectorConnectionSetupEnabled, updateConnectionHealth, vaultGrantForConnection, ensureRuntimeSlot, enableCatalogEntriesByDefault }: PublicationDependencies) {
  /** What a refresh reads a connection's tools, skills and held headers with. */
  type RefreshReaders = {
    discoverTools: ToolCatalogDiscovery["discoverTools"];
    discoverSkills?: ToolCatalogDiscovery["discoverSkills"];
    headersHeldByGrant?: ConnectionCredentialAccess["resolveCredentialHeadersHeldByGrant"];
  };
  async function onMatchingRead<T>(
    ref: ConnectionRef, actor: ActorInfo | undefined,
    refresh: (connection: typeof toolConnections.$inferSelect, readers: RefreshReaders) => Promise<T>,
  ): Promise<T> {
    if (!withMatchingRead) return refresh(await getConnectionRow(ref.id, ref.companyId), { discoverTools, discoverSkills });
    return withMatchingRead(ref, actor, (connection, { credentials, discovery }) => refresh(connection, {
      discoverTools: discovery.discoverTools, discoverSkills: discovery.discoverSkills, headersHeldByGrant: credentials.resolveCredentialHeadersHeldByGrant,
    }));
  }

  /**
   * MCP Skills: list the skills a server publishes and reconcile them. A
   * skill problem never fails the tool catalog refresh it rides on.
   */
  async function refreshSkills(connection: typeof toolConnections.$inferSelect, actor?: ActorInfo) {
    if (!discoverSkills) return;
    try {
      const listed = await onMatchingRead(connection, actor, async (current, readers) => readers.discoverSkills?.(current, actor));
      if (!listed?.fresh) return;
      await mcpSkillsService(db).reconcileListing(connection, listed.entries, actor?.actorId
        ? { actorType: actor.actorType ?? "user", actorId: actor.actorId }
        : undefined);
    } catch (error) {
      logger.warn({ err: error, connectionId: connection.id }, "Could not refresh the skills this app publishes");
    }
  }

  type RefreshOptions = {
    enableAllByDefault?: boolean;
    restoreDraftDefaults?: boolean;
    /** Keep first managed OAuth discovery quarantined without changing generic draft refresh semantics. */
    quarantineManagedOAuthDraft?: boolean;
    skipDefaultProfileSync?: boolean;
    credentialHeaders?: Record<string, string>;
    /** Fork: the connection as it was when `credentialHeaders` was issued for it. They go to no other address. */
    credentialHeadersFor?: Pick<typeof toolConnections.$inferSelect, "config">;
  };

  // Every read of a refresh names the company. A caller that has only an id gets it looked up once, here.
  const refreshCatalog = (...input: Parameters<typeof readCatalogAgain>) => asServerUpkeep("action lists", () => readCatalogAgain(...input));

  async function readCatalogAgain(
    connection: string | ConnectionRef,
    actor?: ActorInfo,
    refreshOptions: RefreshOptions = {},
  ): Promise<ToolCatalogRefreshResult> {
    await actor?.managementContext?.reauthorize();
    const ref = typeof connection === "string" ? await getConnectionRow(connection) : connection;
    return onMatchingRead(ref, actor, (connection, readers) => refreshMatchingRead(connection, readers, actor, refreshOptions));
  }

  /** The refresh itself, on a connection and the grant that belongs with it. */
  async function refreshMatchingRead(
    connection: typeof toolConnections.$inferSelect,
    { discoverTools, headersHeldByGrant }: RefreshReaders,
    actor: ActorInfo | undefined,
    refreshOptions: RefreshOptions,
  ): Promise<ToolCatalogRefreshResult> {
    if (connection.connectionPurpose === "ai") throw unprocessable("AI connections do not have a tool catalog");
    if (refreshOptions.credentialHeadersFor) assertIssuedForAddress(refreshOptions.credentialHeadersFor, connection);
    await assertConnectorConnectionSetupEnabled(connection);
    const refreshedAt = now();
    // On a connection that the whole company shares, a refresh by anybody but an owner brings the new list and nothing else:
    // what was held stays held, and the profile and its rules stay as they are.
    const decides = await mayDecideAccess(db, connection);
    const unavailableServices: string[] = [];
    let descriptors: McpToolDescriptor[];
    try {
      descriptors = await discoverTools(
        connection,
        refreshOptions.credentialHeaders ?? (restConnectorFor(connection)
          ? await headersHeldByGrant?.(connection, actor)
          : connection.transport === "mcp_remote"
            ? await headersHeldByGrant?.(connection, actor)
              .then((headers) => headers && { ...projectedConnectionHeaders(connection), ...headers })
            : undefined),
        actor,
        unavailableServices,
      );
    } catch (error) {
      if (error instanceof ConnectionEditedDuringCheck) throw error;
      if (isCallerAuthorizationFailure(error, actor)) throw error;
      if (
        error instanceof HttpError &&
        asRecord(error.details).code === "github_access_changed"
      )
        throw error;
      const failure = sanitizeHttpFailure(error);
      const updated = await updateConnectionHealth(
        connection,
        failure.status,
        failure.message,
      );
      await audit({
        companyId: connection.companyId,
        connectionId: connection.id,
        action: "tool_connection.catalog_refresh",
        outcome: "failure",
        reasonCode: failure.code,
        details: { status: failure.status },
        actor,
      });
      throw retainMcpConnectionFailure(error, new HttpError(healthFailureHttpStatus(failure), failure.message, {
        code: failure.code,
        setupUrl: failure.code === CREDENTIAL_DESTINATION_CHANGED ? ADD_APP_URL : connectionSetupUrl(connection),
        reconnectUrl: connectionReconnectUrl(connection),
        ...unreachableServerRemediation(error, actor),
      }));
    }

    const publish = <T>(write: (client: ToolAccessMutationDb) => Promise<T>): Promise<T> => db.transaction(async tx => {
      await tx.select({ id: toolApplications.id }).from(toolApplications)
        .where(and(eq(toolApplications.id, connection.applicationId), eq(toolApplications.companyId, connection.companyId)))
        .for("update");
      await tx.select({ id: toolConnections.id }).from(toolConnections)
        .where(and(eq(toolConnections.id, connection.id), eq(toolConnections.companyId, connection.companyId)))
        .for("update");
      return write(tx);
    });
    descriptors = [...new Map(descriptors.map(descriptor => [descriptor.name, descriptor])).values()];
    const existingRows = await db
      .select()
      .from(toolCatalogEntries)
      .where(eq(toolCatalogEntries.connectionId, connection.id));
    const existingByName = new Map(
      existingRows.map((entry) => [entry.toolName, entry]),
    );
    const nativeProvider = Boolean(nativeProviderCatalogFor(connection) || restConnectorFor(connection));
    if (isGoogleWorkspaceUnifiedSlug(connection.config.sourceTemplateKey) || connection.transport === "plugin"
      || nativeProvider || isRemoteMcpConnectorMethod(connection.config.sourceTemplateKey, connection.config.connectionMethodKey)) {
      const discoveredNames = new Set(descriptors.map((descriptor) => descriptor.name));
      // The catalog is shared, but discovery uses only the caller's grant. A
      // narrower personal consent must not remove actions another active grant
      // still supports. Never combine scopes from different grants into authority.
      let otherWorkspaceGrants: string[][] = [];
      let selectedWorkspaceScopes: string[] = [];
      if (isGoogleWorkspaceUnifiedSlug(connection.config.sourceTemplateKey)) {
        const selected = await vaultGrantForConnection(connection, actor);
        selectedWorkspaceScopes = googleWorkspaceGrantedScopes(selected);
        const grants = await db.select().from(connectionGrants).where(and(
          eq(connectionGrants.companyId, connection.companyId), eq(connectionGrants.connectionId, connection.id),
          eq(connectionGrants.status, "active"),
        ));
        otherWorkspaceGrants = grants.filter((grant) => grant.id !== selected?.id).map(googleWorkspaceGrantedScopes);
      }
      // Preserve only consent-filtered actions, not failed-service catalogs or
      // tools a successful, sufficiently authorized discovery actually removed.
      const removedStatus = nativeProvider ? "removed" : "disabled";
      const removedIds = existingRows.filter((entry) => !discoveredNames.has(entry.toolName) && entry.status !== removedStatus
        && !(otherWorkspaceGrants.some((scopes) => isGoogleWorkspaceToolGranted(entry.toolName, scopes))
          && !isGoogleWorkspaceToolGranted(entry.toolName, selectedWorkspaceScopes)
          && !unavailableServices.includes(googleWorkspaceToolTarget(entry.toolName)?.service ?? ""))).map((entry) => entry.id);
      if (removedIds.length) await publish(tx => tx.update(toolCatalogEntries)
        .set({ status: removedStatus, quarantineReason: nativeProvider ? "provider_tool_removed" : "mcp_tool_removed", updatedAt: refreshedAt })
        .where(and(eq(toolCatalogEntries.companyId, connection.companyId), eq(toolCatalogEntries.connectionId, connection.id), inArray(toolCatalogEntries.id, removedIds))));
    }
    // Retired native actions are absent from discovery, but old catalog rows
    // still need to show as disabled. Gateway denial also applies before refresh.
    const blockedRailwayEntryIds = isRailwayEndpoint(connection.config.url)
      ? existingRows.filter((entry) => isRailwayToolBlocked(entry.toolName)).map((entry) => entry.id)
      : [];
    if (blockedRailwayEntryIds.length > 0) {
      await publish(tx => tx.update(toolCatalogEntries).set({ status: "disabled", updatedAt: refreshedAt })
        .where(and(eq(toolCatalogEntries.connectionId, connection.id), inArray(toolCatalogEntries.id, blockedRailwayEntryIds))));
    }
    const catalogValues: Array<typeof toolCatalogEntries.$inferInsert> = [];
    let quarantinedCount = 0;
    const releasedNames = new Set<string>();
    const sourceTemplateKey =
      typeof asRecord(connection.config).sourceTemplateKey === "string"
        ? String(asRecord(connection.config).sourceTemplateKey)
        : null;
    const sourceApp = sourceTemplateKey
      ? getConnectableAppDefinition(sourceTemplateKey)
      : null;
    const sourceMethod = sourceApp
      ? connectionMethodForConnection(sourceApp, connection)
      : null;
    const sourceCapabilityKey = sourceMethod?.capabilityProfile?.key;
    const googleProfileValue =
      sourceMethod?.connectorProfile ??
      sourceApp?.methods.find(
        (candidate) =>
          candidate.connectorProfile &&
          candidate.capabilityProfile?.key === sourceCapabilityKey,
      )?.connectorProfile;
    const googleProfile =
      googleProfileValue &&
      isGoogleWorkspaceConnectorProfileId(googleProfileValue)
        ? googleProfileValue
        : null;
    const connectorPolicy = connectorToolPolicy(sourceTemplateKey, connection);
    const preserveReviewedCatalog = connectorPolicy.quarantineNewEntries && existingRows.length > 0;
    const quarantineOnRefresh =
      (!refreshOptions.enableAllByDefault || preserveReviewedCatalog) &&
      (connectorPolicy.quarantineNewEntries || shouldQuarantineNewEntries(connection)) &&
      (connection.status === "active" ||
        preserveReviewedCatalog ||
        sourceTemplateKey === "posthog" ||
        refreshOptions.quarantineManagedOAuthDraft === true);
    const safeDefault = asRecord(connection.config).safeDefault === true;
    const ordinaryHoldNames = new Set<string>();
    for (const descriptor of descriptors) {
      // A plugin-served connection's tools carry the risk its plugin declared
      // (statically, or per connection from its worker). Other transports keep
      // the reviewed classifier; a remote server cannot set this annotation's
      // effect because it is read only for plugin connections.
      const riskLevel = connection.transport === "plugin"
        ? pluginDeclaredRisk(descriptor)
        : classifyRisk(descriptor, connectorPolicy.sourceTemplateKey);
      const hash = descriptorHash(descriptor, riskLevel);
      const schemaHash = stableHash(descriptor.inputSchema ?? {});
      const existing = existingByName.get(descriptor.name);
      const paperclipTitle = paperclipAuthoredToolTitle(connection, descriptor.name);
      const paperclipTitleOnlyChange = Boolean(
        existing &&
        existing.schemaHash === schemaHash &&
        existing.versionHash !== hash &&
        paperclipTitle !== null &&
        paperclipTitle === descriptor.title &&
        [existing.title ?? null, descriptor.upstreamTitle ?? null].some(
          (priorTitle) => descriptorHash({ ...descriptor, title: priorTitle }, riskLevel) === existing.versionHash,
        ),
      );
      const previousRisk = connectorPolicy.previousRiskForRefresh?.(descriptor.name, riskLevel);
      const reviewedRiskOnlyChange = previousRisk !== undefined
        && existing?.riskLevel === previousRisk
        && existing.schemaHash === schemaHash
        && existing.versionHash === descriptorHash(descriptor, previousRisk);
      const changed =
        existing &&
        (existing.versionHash !== hash || existing.schemaHash !== schemaHash) &&
        !paperclipTitleOnlyChange &&
        !reviewedRiskOnlyChange;
      const paperclipDefined = paperclipDefinedTool(connection, descriptor.name) !== null;
      if (paperclipDefined && existing?.status === "quarantined") releasedNames.add(descriptor.name);
      const leavingPaperclipDefinition = Boolean(!paperclipDefined && existing?.schemaHash
        && shippedPaperclipSchemaHashes(connection, descriptor.name).includes(existing.schemaHash));
      // Fork: a NEW write or destructive tool published into a catalog that already exists is never admitted active by itself, whatever
      // the template's quarantineNewEntries says: its risk is known at discovery, and a connection approved for reading must not gain a
      // write tool without a person's review. Reads, existing entries (changed or not) and a connection's first discovery keep their rule.
      const newRiskyTool = !existing && existingRows.length > 0 && (riskLevel === "write" || riskLevel === "destructive")
        && !paperclipDefined && !leavingPaperclipDefinition;
      const ordinaryQuarantine = Boolean(
        quarantineOnRefresh &&
        !paperclipDefined &&
        !leavingPaperclipDefinition &&
        (!existing || changed) &&
        existing?.status !== "disabled" &&
        (!safeDefault || riskLevel !== "read" || nativeProvider));
      const shouldQuarantine = newRiskyTool || ordinaryQuarantine;
      if (ordinaryQuarantine) ordinaryHoldNames.add(descriptor.name);
      const providerPermanentlyBlocked = Boolean(
        googleProfile &&
        !isGoogleWorkspaceToolAllowed(googleProfile, descriptor),
      ) || (isRailwayEndpoint(connection.config.url) && isRailwayToolBlocked(descriptor.name));
      const status = providerPermanentlyBlocked
        ? "disabled"
        : shouldQuarantine
          ? "quarantined"
          : existing?.status === "disabled" && existing.quarantineReason !== "mcp_tool_removed"
            ? "disabled"
            : quarantineOnRefresh && existing?.status === "quarantined" && !paperclipDefined
              ? "quarantined"
              // Fork: a new write or destructive tool awaiting review stays quarantined at the next refresh, whatever the template's
              // quarantineNewEntries says: a refresh or a reconnect never admits it, only a person's review does.
              : existing?.status === "quarantined" && (!decides || existing.quarantineReason === NEW_WRITE_TOOL_REASON && !paperclipDefined)
                ? "quarantined"
                : "active";
      if (shouldQuarantine && !providerPermanentlyBlocked) quarantinedCount += 1;

      catalogValues.push({
        id: existing?.id, companyId: connection.companyId, applicationId: connection.applicationId,
        connectionId: connection.id, name: existing?.name ?? descriptor.name, toolName: descriptor.name, entryKind: "tool",
        title: descriptor.title ?? null, description: descriptor.description ?? null,
        inputSchema: descriptor.inputSchema ?? {}, annotations: descriptor.annotations ?? {}, uiMeta: descriptor.ui ?? null, icons: descriptor.icons ?? null, riskLevel,
        isReadOnly: riskLevel === "read", isWrite: riskLevel === "write", isDestructive: riskLevel === "destructive",
        status, versionHash: hash, schemaHash, firstSeenAt: existing?.firstSeenAt ?? refreshedAt, lastSeenAt: refreshedAt,
        quarantinedAt: existing
          ? status === "quarantined" ? shouldQuarantine ? refreshedAt : existing.quarantinedAt : null
          : shouldQuarantine ? refreshedAt : null,
        quarantineReason: existing
          // Fork: a new write tool keeps its reason when an ordinary rule holds it too (a managed reconnect's draft quarantine, or changed metadata at
          // a later refresh): the bulk activation of a setup hold must never reach it.
          ? status === "quarantined" ? shouldQuarantine ? (existing.quarantineReason === NEW_WRITE_TOOL_REASON && !paperclipDefined ? NEW_WRITE_TOOL_REASON : "pending_review") : existing.quarantineReason
            : status === "active" && existing.quarantineReason === UNDECIDED_ACTION && ownerOnlySharedContentEnabled() ? UNDECIDED_ACTION : null
          : shouldQuarantine ? (newRiskyTool ? NEW_WRITE_TOOL_REASON : "pending_review") : status === "active" && !decides ? UNDECIDED_ACTION : null,
        updatedAt: existing ? refreshedAt : new Date(),
      });
    }
    const catalogRows: Array<typeof toolCatalogEntries.$inferSelect> = [];
    const newCatalogEntryIds = new Set<string>();
    for (let index = 0; index < catalogValues.length; index += 500) {
      const chunk = catalogValues.slice(index, index + 500);
      catalogRows.push(...await publish(async tx => {
        const current = await tx.select({ name: toolCatalogEntries.name, status: toolCatalogEntries.status, reason: toolCatalogEntries.quarantineReason })
          .from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connection.id), inArray(toolCatalogEntries.name, chunk.map(entry => entry.name))));
        const existingNonQuarantinedNames = new Set(current.filter(entry => entry.status !== "quarantined").map(entry => entry.name));
        // Fork: the values above were computed from rows read before this lock. A new write tool that was held then and has been reviewed since
        // (the finish step commits in between) must not be written back as the old hold: reconcile it as the base does for a released entry
        // (active, unless the ordinary rule holds a changed entry).
        const releasedSinceRead = new Set(current.filter(entry => entry.status !== "quarantined"
          && existingByName.get(entry.name)?.status === "quarantined" && existingByName.get(entry.name)?.quarantineReason === NEW_WRITE_TOOL_REASON).map(entry => entry.name));
        // The same for an action about which somebody has decided since.
        const undecided = new Set(current.filter(entry => entry.reason === UNDECIDED_ACTION).map(entry => entry.name));
        for (const value of chunk) if (value.id && value.quarantineReason === UNDECIDED_ACTION && !undecided.has(value.name)) value.quarantineReason = null;
        for (const value of chunk) {
          if (!releasedSinceRead.has(value.name) || value.status !== "quarantined") continue;
          if (ordinaryHoldNames.has(value.name)) { value.quarantineReason = "pending_review"; continue; }
          value.status = "active"; value.quarantinedAt = null; value.quarantineReason = null;
        }
        const rows = await tx.insert(toolCatalogEntries).values(chunk)
          .onConflictDoUpdate({ target: [toolCatalogEntries.connectionId, toolCatalogEntries.name], set: {
            title: sql`excluded.title`, description: sql`excluded.description`, inputSchema: sql`excluded.input_schema`,
            annotations: sql`excluded.annotations`, uiMeta: sql`excluded.ui_meta`, icons: sql`excluded.icons`, riskLevel: sql`excluded.risk_level`, isReadOnly: sql`excluded.is_read_only`,
            isWrite: sql`excluded.is_write`, isDestructive: sql`excluded.is_destructive`,
            status: sql`CASE WHEN ${toolCatalogEntries.status} = 'disabled' AND ${toolCatalogEntries.quarantineReason} IS DISTINCT FROM 'mcp_tool_removed' THEN 'disabled' ELSE excluded.status END`,
            versionHash: sql`excluded.version_hash`, schemaHash: sql`excluded.schema_hash`, lastSeenAt: sql`excluded.last_seen_at`,
            quarantinedAt: sql`excluded.quarantined_at`, quarantineReason: sql`excluded.quarantine_reason`, updatedAt: sql`excluded.updated_at`,
          } }).returning();
        for (const row of rows) if (!existingNonQuarantinedNames.has(row.name) && !releasedNames.has(row.name)) newCatalogEntryIds.add(row.id);
        return rows;
      }));
    }
    const catalogByName = new Map(catalogRows.map(row => [row.toolName, row]));
    const updatedEntries = descriptors.map(descriptor => toCatalogEntry(catalogByName.get(descriptor.name)!));

    const desiredQuarantine = connectorPolicy.quarantineNewEntries
      ? true
      : refreshOptions.enableAllByDefault && decides
      ? false
      : undefined;
    const [updatedConnection] = await writeToolConnectionHealthChange(db, connection, async tx => {
      if (await isGoogleWorkspaceConnection(tx, connection)) await notifyDeliveryWork(tx, DELIVERY_QUEUES.googleTechnicalInformation);
      const [current] = await tx
        .select({
          healthStatus: toolConnections.healthStatus,
          config: toolConnections.config,
          transportConfig: toolConnections.transportConfig,
        })
        .from(toolConnections)
        .where(eq(toolConnections.id, connection.id))
        .for("update")
        .limit(1);
      const healthStatusChanged = !current || current.healthStatus !== "ok";
      const currentConfig = current?.config ?? connection.config;
      const currentTransportConfig = current?.transportConfig ?? connection.transportConfig;
      const configChanged = desiredQuarantine !== undefined && currentConfig.quarantineNewEntries !== desiredQuarantine;
      const transportConfigChanged = desiredQuarantine !== undefined && currentTransportConfig.quarantineNewEntries !== desiredQuarantine;
      return tx
      .update(toolConnections)
      .set({
        ...(configChanged ? { config: { ...currentConfig, quarantineNewEntries: desiredQuarantine } } : {}),
        ...(transportConfigChanged ? { transportConfig: { ...currentTransportConfig, quarantineNewEntries: desiredQuarantine } } : {}),
        ...(healthStatusChanged ? { healthStatus: "ok" } : {}),
        healthMessage: unavailableServices.length > 0
          ? `Actions refreshed. Google services unavailable: ${unavailableServices.join(", ")}. Other services remain available; retry refreshing actions.`
          : isAgentMailConnection(connection)
          ? "AgentMail API key is connected."
          : "Tool catalog refreshed.",
        healthCheckedAt: refreshedAt,
        lastHealthAt: refreshedAt,
        lastCatalogRefreshAt: refreshedAt,
        lastError: null,
        updatedAt: refreshedAt,
      })
      .where(eq(toolConnections.id, connection.id))
      .returning();
    });

    if (connection.transport === "local_stdio") {
      await ensureRuntimeSlot(updatedConnection);
      await db
        .update(toolRuntimeSlots)
        .set({
          healthStatus: "ok",
          healthMessage: "Approved stdio template is ready.",
          lastHealthCheckAt: refreshedAt,
          updatedAt: refreshedAt,
        })
        .where(eq(toolRuntimeSlots.connectionId, connection.id));
    }

    const activeEntries = updatedEntries.filter(
      (entry) => entry.status === "active",
    );
    const preserveMcpAccess = connection.config.mcpPreserveAccess === true
      && (
        isRemoteMcpConnectorMethod(connection.config.sourceTemplateKey, connection.config.connectionMethodKey)
        || (connection.transport === "mcp_remote" && !connection.config.sourceTemplateKey)
      );
    if (decides && (!refreshOptions.skipDefaultProfileSync || preserveMcpAccess)) {
      await publish(tx => enableCatalogEntriesByDefault({
        connection: updatedConnection,
        // Discovery must not re-enable actions the operator turned Off,
        // including curated MCP connections during API-key replacement.
        newCatalogEntryIds: activeEntries
          .filter((entry) => newCatalogEntryIds.has(entry.id) || entry.quarantineReason === UNDECIDED_ACTION)
          .map((entry) => entry.id),
        activeCatalogEntryIds: activeEntries.map((entry) => entry.id),
        restoreDraftDefaults: refreshOptions.restoreDraftDefaults || preserveMcpAccess,
        actor,
      }, tx));
    }
    await refreshSkills(updatedConnection, actor);
    await audit({
      companyId: connection.companyId,
      connectionId: connection.id,
      action: "tool_connection.catalog_refresh",
      outcome: "success",
      details: { discoveredCount: descriptors.length, quarantinedCount },
      actor,
    });

    return {
      connection: toConnection(updatedConnection),
      catalog: updatedEntries,
      discoveredCount: descriptors.length,
      quarantinedCount,
    };
  }
  return refreshCatalog;
}

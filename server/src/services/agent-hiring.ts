import { assertAgentInteraction } from "./agent-interaction-policy.js";
import { assertAdapterHireModelPolicy } from "../adapters/adapter-hire-model-selection.js";
import { assertNoInitialAgentInteractionPermissions, preserveAgentInteractionPermissions } from "../lib/agent-interaction-permissions.js";
import { assertEphemeralAgentInstructions } from "./agent-instructions.js";
import { initializeDurableAgentFiles } from "./agent-file-durability.js";
import { notifyAttentionRetentionWork } from "./retention-work-notifications.js";
import { agentAppearanceSchema, appearanceForRole, randomAgentAppearance } from "@paperclipai/shared";
import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { agents, toolConnections, toolConnectionInstalls, principalPermissionGrants, type Db } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import { unprocessable } from "../errors.js";
import { agentRecordQueries, isPlainRecord, configPatchFromApprovalPayload, normalizeRuntimeConfigForNewAgent, withSavedReservedRuns,
  deduplicateAgentName, type CreateAgentData, type CreateAgentOptions, type AgentConfigurationPatch, type AgentHireRecord } from "../lib/agent-records.js";
import { CEO_HIRING_DENIAL_KEY, normalizeAgentPermissions, permissionsImplyLowTrust, NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS,
  newStandardAgentGrantScope } from "../lib/agent-permissions.js";
import { readBuiltInAgentMarker } from "../lib/built-in-agent-metadata.js";
import { secretService, assertClaudeOAuthBindingInvariant } from "./secrets.js";
import { agentCredentialService } from "./agent-credentials.js";
import { agentIdentityService } from "./agent-identity.js";
import { hireMaySetPrimary } from "../lib/request-attribution.js";
import { initializePrimaryAgent } from "./primary-agent.js";
import { resolveAgentRunnerTaskDriverForCompany, resolveNewAgentRunnerForCompany } from "./agent-runner-selection.js";
import { instanceSettingsService } from "./instance-settings.js";
import { lockAgentWork } from "./hiring-manager.js";
import { assertSoundReportingLine } from "./agent-assignability.js";
import { accessService } from "./access.js";
import { assertProviderApiPlacementPolicy, isProviderApiSetupDraft, resolveProviderApiPlacement } from "./native-runtime/provider-api-placement.js";

export async function prepareAgentHire(db: Db, companyId: string, input: CreateAgentData, options?: CreateAgentOptions): Promise<CreateAgentData> {
  // First, before any agent row lock: serialize with a manager's retirement and refuse a retired manager.
  if (input.reportsTo) await lockAgentWork(db, companyId, input.reportsTo);
  assertNoInitialAgentInteractionPermissions(input.permissions);
  await assertAgentInteraction(db, { companyId, actorAgentId: options?.createdByAgentId, actorCompanyId: options?.createdByAgentCompanyId,
    operation: "mention", texts: [JSON.stringify(input), ...(options?.interactionTexts ?? [])], lock: "update" });
  await notifyAttentionRetentionWork(db, { companyId });
  const { runner, ...data } = input;
  const selection = options?.runnerResolved
    ? { adapterType: data.adapterType ?? "process", adapterConfig: isPlainRecord(data.adapterConfig) ? data.adapterConfig : {} }
    : await resolveNewAgentRunnerForCompany(db, companyId, {
        ...data, adapterConfig: isPlainRecord(data.adapterConfig) ? data.adapterConfig : {}, runner,
        defaultEnvironmentId: data.defaultEnvironmentId ?? undefined,
      });
  data.adapterType = selection.adapterType;
  data.adapterConfig = selection.adapterConfig;
  if ("defaultEnvironmentId" in selection && typeof selection.defaultEnvironmentId === "string") {
    data.defaultEnvironmentId = selection.defaultEnvironmentId;
  }
  const { ensureManager, assertBuiltInAgentMetadataMutationAllowed } = agentRecordQueries(db);
  if (data.appearance?.customAvatarAssetId) throw unprocessable("Create the agent before uploading its avatar");
  assertBuiltInAgentMetadataMutationAllowed(null, data.metadata, options);
  if (data.reportsTo) {
    await ensureManager(companyId, data.reportsTo);
  }

  const existingAgents = await db
    .select({ id: agents.id, name: agents.name, status: agents.status })
    .from(agents)
    .where(eq(agents.companyId, companyId));
  const uniqueName = deduplicateAgentName(data.name, existingAgents.filter(agent => agent.id !== options?.setupAgentId));
  if (data.reportsTo) {
    await assertSoundReportingLine(db, { id: options?.setupAgentId ?? "", companyId, name: uniqueName,
      status: data.status ?? "idle", reportsTo: data.reportsTo });
  }

  const role = data.role ?? "general";
  // Only the permissions control records a CEO hiring restriction.
  const requestedPermissions = data.permissions && typeof data.permissions === "object" && !Array.isArray(data.permissions)
    ? Object.fromEntries(Object.entries(data.permissions).filter(([key]) => key !== CEO_HIRING_DENIAL_KEY)) : data.permissions;
  const normalizedPermissions = normalizeAgentPermissions(requestedPermissions, { context: "create" });
  const adapterType = data.adapterType ?? "process";
  const rawAdapterConfig = isPlainRecord(data.adapterConfig)
    ? await secretService(db).normalizeAdapterConfigForPersistence(companyId, data.adapterConfig, { adapterType })
    : {};
  const adapterConfig = normalizePaperclipRunnerAdapterConfig(adapterType, rawAdapterConfig);
  if (!options?.setupOnly && !options?.systemModelDefaults) {
    assertAdapterHireModelPolicy(role, adapterType, adapterConfig, options?.setupAgentId, options?.importAgentKey);
  }
  const profile = { adapterType, adapterConfig };
  const providerApiDraft = options?.setupOnly === true && isProviderApiSetupDraft(profile);
  const providerApi = providerApiDraft ? null : resolveProviderApiPlacement({ agent: profile });
  if (providerApi) assertProviderApiPlacementPolicy(await instanceSettingsService(db).getGeneral());
  const taskDriver = !providerApiDraft && !providerApi && adapterType === "paperclip_runner" && !["openai_dot", "grok_bot", "muse", "own_computer"].includes(String(adapterConfig.provider))
    ? await resolveAgentRunnerTaskDriverForCompany(db, companyId, data.defaultEnvironmentId) : undefined;
  const runtimeConfig = normalizeRuntimeConfigForNewAgent(data.runtimeConfig, taskDriver?.defaultMaxConcurrentRuns);
  if (runtimeConfig.quotaFallbackAgentId != null) {
    const { quotaFallbackAgent } = await import("./quota-fallback.js");
    await quotaFallbackAgent(db, companyId, runtimeConfig.quotaFallbackAgentId);
  }
  if (taskDriver?.warmTaskVersion === 1) {
    adapterConfig.lifecycleMode = "warm";
  }
  await agentCredentialService(db).enforceClaudeOAuthBindingClaim(db, {
    companyId, consume: true, environmentId: data.defaultEnvironmentId ?? null,
    childAdapterConfig: adapterConfig, claudeLogin: options?.claudeLogin,
    decision: assertClaudeOAuthBindingInvariant({ adapterType, nextConfig: adapterConfig }),
  });
  return { ...data, name: uniqueName,
    appearance: appearanceForRole(data.appearance == null ? randomAgentAppearance() : agentAppearanceSchema.parse(data.appearance), role),
    role, adapterType, adapterConfig, permissions: normalizedPermissions, runtimeConfig };
}

export async function initializeAgentHire(txDb: Db, created: AgentHireRecord, options?: CreateAgentOptions) {
  const tx = txDb;
  const companyId = created.companyId;
  assertEphemeralAgentInstructions({ ...created, name: "" });
  await initializeDurableAgentFiles(txDb, created);
  await agentIdentityService(txDb).ensureAgentIdentity(companyId, created.id);
  // New standard agents receive the standard direct grants at activation.
  // Low-trust and bundled agents keep their explicit, narrower grants.
  if (!options?.setupOnly && created.status !== "pending_approval" && !permissionsImplyLowTrust(created.permissions) &&
      !readBuiltInAgentMarker(created.metadata)) {
    await tx.insert(principalPermissionGrants).values(
      NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS.map((permissionKey) => ({
        companyId,
        principalType: "agent" as const,
        principalId: created.id,
        permissionKey,
        scope: newStandardAgentGrantScope(permissionKey, created.id),
      })),
    ).onConflictDoNothing();
  }
  if (options?.aiConnectionInstall) {
    const install = options.aiConnectionInstall;
    const connectionIds = [...new Set([install.connectionId, ...(install.memberConnectionIds ?? [])])];
    const [assigned] = await tx.select({ id: toolConnections.id }).from(toolConnections).where(and(
      eq(toolConnections.companyId, companyId), inArray(toolConnections.id, connectionIds),
      eq(toolConnections.connectionPurpose, "ai"), sql`${toolConnections.config}->'ai'->>'agyOsUser' IS NOT NULL`,
    )).limit(1);
    if (assigned) throw unprocessable("An agy sign-in cannot be installed during hiring.");
    await tx.insert(toolConnectionInstalls).values(connectionIds.map(connectionId => ({
      companyId, connectionId,
      targetType: "agent" as const, targetId: created.id,
      createdByUserId: install.createdByUserId,
    }))).onConflictDoNothing();
  }
  await agentCredentialService(txDb).syncAgentSecretBindings(created, txDb);
  if (!options?.setupOnly && options?.createdByUserId && hireMaySetPrimary(options.createdByUserId) && !readBuiltInAgentMarker(created.metadata)) {
    await initializePrimaryAgent(txDb, companyId, options.createdByUserId, created.id);
  }
}

type HiredAgentMembershipWriter = Pick<ReturnType<typeof accessService>, "ensureMembership" | "setPrincipalPermission">;

/**
 * The active member membership and tasks:assign grant a hire through the agent
 * routes gives the new agent, pending approval or not. Pass the access service
 * bound to the hire's transaction, so they commit or roll back with the agent row.
 */
export async function grantHiredAgentMembership(access: HiredAgentMembershipWriter, companyId: string, agentId: string,
  grantedByUserId: string | null) {
  await access.ensureMembership(companyId, "agent", agentId, "member", "active");
  await access.setPrincipalPermission(companyId, "agent", agentId, "tasks:assign", true, grantedByUserId);
}

/** initializeAgentHire, then the hire's membership and tasks:assign grant in the same transaction. A setup-only draft gets no membership. */
export async function initializeAgentHireWithMembership(txDb: Db, created: AgentHireRecord, options?: CreateAgentOptions) {
  await initializeAgentHire(txDb, created, options);
  if (!options?.setupOnly) {
    await grantHiredAgentMembership(accessService(txDb), created.companyId, created.id, options?.createdByUserId ?? null);
  }
}

export async function prepareAgentHireApproval(txDb: Db, existing: AgentHireRecord, approvedPayload?: Record<string, unknown> | null): Promise<AgentConfigurationPatch> {
  const approvedPatch = approvedPayload ? configPatchFromApprovalPayload(approvedPayload) : {};
  const patch = { ...approvedPatch } as AgentConfigurationPatch;
  // Fork: any member can file and approve a proposal for a waiting agent, so its reserved places stay as they are.
  if (patch.runtimeConfig) patch.runtimeConfig = withSavedReservedRuns(patch.runtimeConfig, existing.runtimeConfig);
  // The approved hire becomes a live report: serialize with a manager's retirement and refuse a retired manager.
  const [saved] = await txDb.select({ name: agents.name, reportsTo: agents.reportsTo }).from(agents)
    .where(and(eq(agents.id, existing.id), eq(agents.companyId, existing.companyId)));
  const managerId = patch.reportsTo !== undefined ? patch.reportsTo : saved?.reportsTo;
  if (managerId) {
    await lockAgentWork(txDb, existing.companyId, managerId);
    // The line can break while the hire waits for its approval.
    await assertSoundReportingLine(txDb, { id: existing.id, companyId: existing.companyId, name: patch.name ?? saved!.name,
      status: existing.status, reportsTo: managerId });
  }
  const hasApprovedAdapterConfig = Object.prototype.hasOwnProperty.call(patch, "adapterConfig") && isPlainRecord(patch.adapterConfig);
  if (
    Object.prototype.hasOwnProperty.call(patch, "adapterConfig") &&
    isPlainRecord(patch.adapterConfig)
  ) {
    const normalizedAdapterConfig = await secretService(txDb).normalizeAdapterConfigForPersistence(
      existing.companyId, patch.adapterConfig, { adapterType: (patch.adapterType ?? existing.adapterType) as string },
    );
    patch.adapterConfig = normalizePaperclipRunnerAdapterConfig(
      (patch.adapterType ?? existing.adapterType) as string,
      normalizedAdapterConfig,
    );
  } else if (
    Object.prototype.hasOwnProperty.call(patch, "adapterType")
    && isPlainRecord(existing.adapterConfig)
  ) {
    patch.adapterConfig = normalizePaperclipRunnerAdapterConfig(
      patch.adapterType as string,
      existing.adapterConfig,
    );
  }
  if (patch.permissions !== undefined) {
    // The pending-approval activation replays the original hire
    // request, so the new-agent creation default applies.
    patch.permissions = normalizeAgentPermissions(preserveAgentInteractionPermissions(existing.permissions, patch.permissions), { context: "create" });
  }
  if (hasApprovedAdapterConfig) {
    await agentCredentialService(txDb).enforceClaudeOAuthBindingClaim(txDb, {
      companyId: existing.companyId, consume: false, environmentId: null,
      childAdapterConfig: patch.adapterConfig,
      decision: assertClaudeOAuthBindingInvariant({ adapterType: patch.adapterType ?? existing.adapterType,
        nextConfig: patch.adapterConfig, priorConfig: existing.adapterConfig }),
    });
  }
  assertEphemeralAgentInstructions({ ...existing, ...patch, name: "" });
  return patch;
}

export async function completeAgentHireApproval(txDb: Db, updated: AgentHireRecord, existing: AgentHireRecord) {
  const tx = txDb;
  await agentCredentialService(txDb).syncAgentSecretBindings(updated, txDb, existing.adapterConfig);
  if (!permissionsImplyLowTrust(updated.permissions) && !readBuiltInAgentMarker(updated.metadata)) {
    await tx.insert(principalPermissionGrants).values(
      NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS.map((permissionKey) => ({
        companyId: updated.companyId,
        principalType: "agent" as const,
        principalId: updated.id,
        permissionKey,
        scope: newStandardAgentGrantScope(permissionKey, updated.id),
      })),
    ).onConflictDoNothing();
  }
}

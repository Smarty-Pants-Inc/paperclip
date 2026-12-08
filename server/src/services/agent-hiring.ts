import { isDeepStrictEqual } from "node:util";
import { redactEventPayload } from "../redaction.js";
import { assertAgentInteraction } from "./agent-interaction-policy.js";
import { assertNoInitialAgentInteractionPermissions, preserveAgentInteractionPermissions } from "../lib/agent-interaction-permissions.js";
import { assertEphemeralAgentInstructions } from "./agent-instructions.js";
import { initializeDurableAgentFiles } from "./agent-file-durability.js";
import { notifyAttentionRetentionWork } from "./retention-work-notifications.js";
import { notifySkillVersionRetention, notifySkillVersionPinChange } from "./skill-version-retention-notifications.js";
import { agentAppearanceSchema, createAgentHireSchema, randomAgentAppearance, supportedEnvironmentDriversForAdapter } from "@paperclipai/shared";
import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { agents, toolConnectionInstalls, principalPermissionGrants, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { notFound, unprocessable } from "../errors.js";
import { assertNoNewAgentLegacyPromptTemplate } from "../adapters/instructions-capability.js";
import { checkAgentProtectedEnvironmentKeys } from "./protected-environment-keys.js";
import { agentRecordQueries, isPlainRecord, configPatchFromApprovalPayload, normalizeRuntimeConfigForNewAgent,
  deduplicateAgentName, type CreateAgentData, type CreateAgentOptions, type AgentConfigurationPatch, type AgentHireRecord } from "../lib/agent-records.js";
import { CEO_HIRING_DENIAL_KEY, normalizeAgentPermissions, permissionsImplyLowTrust, NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS,
  newStandardAgentGrantScope } from "../lib/agent-permissions.js";
import { readBuiltInAgentMarker } from "../lib/built-in-agent-metadata.js";
import { secretService, assertClaudeOAuthBindingInvariant } from "./secrets.js";
import { agentCredentialService } from "./agent-credentials.js";
import { agentIdentityService } from "./agent-identity.js";
import { initializePrimaryAgent } from "./primary-agent.js";
import { assertEnvironmentSelectionForCompany } from "./environment-selection.js";
import { environmentService } from "./environments.js";
import { assertFreshPaperclipRunnerProvider } from "./fresh-runner-provider.js";
import { assertPiHireExecutionChoices, prepareHireRunnerSelection } from "./hire-runner-selection.js";
import { assertEnabledHireAdapter, assertKnownAdapterType, assertStoredPiRunnerAvailable, isPiRunnerInput, resolveAgentRunnerTaskDriverForCompany, resolveNewAgentRunnerForCompany } from "./agent-runner-selection.js";
import { instanceSettingsService } from "./instance-settings.js";
import { assertProviderApiPlacementPolicy, isProviderApiSetupDraft, resolveProviderApiPlacement } from "./native-runtime/provider-api-placement.js";

type HireTarget = Pick<AgentHireRecord, "adapterType" | "adapterConfig" | "defaultEnvironmentId" | "companyId" | "status">;

async function prepareProposalRunner(db: Db, companyId: string, payload: Record<string, unknown>, pending: HireTarget | null | undefined, agentRequested: boolean, submitted = false) {
  // A missing target cannot supply the identity of an old partial proposal.
  if (pending === null && (payload.adapterType == null || (payload.adapterType === "paperclip_runner"
    && (!isPlainRecord(payload.adapterConfig) || payload.adapterConfig.provider == null)))) {
    throw unprocessable("The proposed hire no longer has a pending agent in this company.");
  }
  const adapterType = typeof payload.adapterType === "string" ? payload.adapterType.trim()
    : pending?.adapterType ?? (pending === null ? "paperclip_runner" : "process");
  const defaultEnvironmentId = Object.hasOwn(payload, "defaultEnvironmentId")
    ? typeof payload.defaultEnvironmentId === "string" ? payload.defaultEnvironmentId : null : pending?.defaultEnvironmentId;
  const snapshot = isPlainRecord(payload.requestedConfigurationSnapshot) ? payload.requestedConfigurationSnapshot : null;
  const topConfig = isPlainRecord(payload.adapterConfig) ? payload.adapterConfig : undefined;
  const savedSnapshot = !submitted && topConfig !== undefined && snapshot?.adapterType === adapterType
    && isDeepStrictEqual(snapshot.adapterConfig, redactEventPayload(topConfig));
  const replayAgent = !submitted && pending && adapterType === pending.adapterType
    && (!Object.hasOwn(payload, "adapterConfig") || ((savedSnapshot || payload.runner == null)
      && (isDeepStrictEqual(topConfig, pending.adapterConfig) || isDeepStrictEqual(topConfig, redactEventPayload(pending.adapterConfig)))));
  // A partial revision naming no card or runner changes settings on the linked execution adapter.
  const resolved = Boolean(savedSnapshot || replayAgent || (pending && payload.adapterType == null && payload.runner == null));
  const requested = (replayAgent ? pending.adapterConfig : topConfig) ?? {};
  // A replacement inherits identity, not the superseded model or reasoning choice.
  const linkedConfig = pending && adapterType === pending.adapterType ? pending.adapterConfig : undefined;
  let adapterConfig = linkedConfig && requested.provider == null ? { ...requested, provider: linkedConfig.provider } : requested;
  if (linkedConfig?.provider === "acpx" && adapterConfig.provider === "acpx" && adapterConfig.acpxAgent == null) {
    adapterConfig = { ...adapterConfig, acpxAgent: linkedConfig.acpxAgent };
  }
  const input = { adapterType, adapterConfig, defaultEnvironmentId };
  // Only unrelated proposals retain the old unmodified config. A Pi card can select Legacy.
  if (!isPiRunnerInput(input)) return;
  if (pending !== undefined && (!pending || pending.companyId !== companyId || pending.status !== "pending_approval")) {
    throw unprocessable("The proposed hire no longer has a pending agent in this company.");
  }
  let selected;
  if (resolved) {
    selected = input;
    assertPiHireExecutionChoices(selected, agentRequested);
    await assertStoredPiRunnerAvailable(db, companyId, selected);
  } else {
    const intent = createAgentHireSchema.shape.runner.safeParse(payload.runner);
    if (!intent.success) throw unprocessable("Expected auto, paperclip or legacy for runner");
    selected = (await prepareHireRunnerSelection(db, companyId, { ...input, runner: intent.data }, requested, { agentRequested })).runner;
  }
  await assertEnabledHireAdapter(db, assertKnownAdapterType(selected.adapterType));
  await assertFreshPaperclipRunnerProvider(db, companyId, selected.adapterType, selected.adapterConfig);
  assertNoNewAgentLegacyPromptTemplate(selected.adapterType, selected.adapterConfig);
  await assertEnvironmentSelectionForCompany(environmentService(db), companyId, defaultEnvironmentId, {
    allowedDrivers: supportedEnvironmentDriversForAdapter(selected.adapterType),
  });
  await checkAgentProtectedEnvironmentKeys(db, selected.adapterConfig, defaultEnvironmentId);
  return { runner: { ...selected, defaultEnvironmentId }, resolved };
}

export async function resolveApprovedHireRunner(db: Db, companyId: string, payload: Record<string, unknown>, pending?: HireTarget | null, agentRequested = false) {
  return (await prepareProposalRunner(db, companyId, payload, pending, agentRequested))?.runner;
}

/** Validate a submitted replacement or replay the locked stored proposal without rewriting it. */
export async function prepareHireProposal(db: Db, companyId: string, payload: Record<string, unknown>, submitted: boolean, agentRequested: boolean, stored?: Record<string, unknown>) {
  const storedLink = stored?.agentId;
  if (submitted && payload.adapterType != null && typeof payload.adapterType !== "string") throw unprocessable("Expected an adapter type string");
  if (submitted && typeof storedLink === "string") {
    if (Object.hasOwn(payload, "agentId") && payload.agentId !== storedLink) throw unprocessable("The proposal no longer refers to this agent.");
    payload = { ...payload, agentId: storedLink };
  }
  const link = payload.agentId;
  let target: HireTarget | null | undefined;
  if (typeof link === "string") {
    if (!createAgentHireSchema.shape.setupAgentId.safeParse(link).success) throw notFound("Pending agent not found");
    const [row] = await db.select({ companyId: agents.companyId, status: agents.status, adapterType: agents.adapterType,
      adapterConfig: agents.adapterConfig, defaultEnvironmentId: agents.defaultEnvironmentId }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, link))).for("no key update");
    target = row ?? null;
  }
  // Editing other fields of a saved proposal does not turn its execution snapshot back into a card.
  const sameSelection = submitted && stored && isPlainRecord(stored.requestedConfigurationSnapshot)
    && isPlainRecord(stored.adapterConfig) && isDeepStrictEqual(payload.adapterConfig, stored.adapterConfig)
    && payload.adapterType === stored.adapterType && payload.runner === stored.runner;
  if (sameSelection) payload = { ...payload, requestedConfigurationSnapshot: stored.requestedConfigurationSnapshot };
  const prepared = await prepareProposalRunner(db, companyId, payload, target, agentRequested, submitted && !sameSelection);
  if (!submitted && (!prepared || prepared.resolved)) return payload;
  if (typeof payload.agentId === "string" && target?.status !== "pending_approval") throw notFound("Pending agent not found");
  if (prepared) {
    const { adapterType, adapterConfig } = prepared.runner;
    payload = { ...payload, ...prepared.runner, adapterConfig: normalizePaperclipRunnerAdapterConfig(adapterType, adapterConfig) };
  }
  const normalized = await secretService(db).normalizeHireApprovalPayloadForPersistence(companyId, payload, {
    strictMode: process.env.PAPERCLIP_SECRETS_STRICT_MODE === "true",
  });
  if (!prepared) return normalized;
  // Only record the selected snapshot after validation and persistence normalization.
  return { ...normalized, requestedConfigurationSnapshot: { adapterType: normalized.adapterType,
    adapterConfig: redactEventPayload(normalized.adapterConfig as Record<string, unknown>) } };
}

export async function prepareAgentHire(db: Db, companyId: string, input: CreateAgentData, options?: CreateAgentOptions): Promise<CreateAgentData> {
  assertNoInitialAgentInteractionPermissions(input.permissions);
  await assertAgentInteraction(db, { companyId, actorAgentId: options?.createdByAgentId, actorCompanyId: options?.createdByAgentCompanyId,
    operation: "mention", texts: [JSON.stringify(input), ...(options?.interactionTexts ?? [])], lock: "update" });
  await notifyAttentionRetentionWork(db, { companyId });
  const { runner, ...data } = input;
  const selection = options?.runnerResolved
    ? { adapterType: data.adapterType ?? "process", adapterConfig: isPlainRecord(data.adapterConfig) ? data.adapterConfig : {} }
    : await resolveNewAgentRunnerForCompany(db, companyId, {
        ...data, adapterConfig: isPlainRecord(data.adapterConfig) ? data.adapterConfig : {}, runner,
      });
  data.adapterType = selection.adapterType;
  data.adapterConfig = selection.adapterConfig;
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
  const profile = { adapterType, adapterConfig };
  const providerApiDraft = options?.setupOnly === true && isProviderApiSetupDraft(profile);
  const providerApi = providerApiDraft ? null : resolveProviderApiPlacement({ agent: profile });
  if (providerApi) assertProviderApiPlacementPolicy(await instanceSettingsService(db).getGeneral());
  const taskDriver = !providerApiDraft && !providerApi && adapterType === "paperclip_runner" && !["openai_dot", "grok_bot", "muse"].includes(String(adapterConfig.provider))
    ? await resolveAgentRunnerTaskDriverForCompany(db, companyId, data.defaultEnvironmentId) : undefined;
  const runtimeConfig = normalizeRuntimeConfigForNewAgent(data.runtimeConfig, taskDriver?.defaultMaxConcurrentRuns);
  if (taskDriver?.warmTaskVersion === 1) {
    adapterConfig.lifecycleMode = "warm";
  }
  await agentCredentialService(db).enforceClaudeOAuthBindingClaim(db, {
    companyId, consume: true, environmentId: data.defaultEnvironmentId ?? null,
    childAdapterConfig: adapterConfig, claudeLogin: options?.claudeLogin,
    decision: assertClaudeOAuthBindingInvariant({ adapterType, nextConfig: adapterConfig }),
  });
  if (options?.setupAgentId) await notifySkillVersionRetention(db, companyId);
  return { ...data, name: uniqueName,
    appearance: data.appearance == null ? randomAgentAppearance() : agentAppearanceSchema.parse(data.appearance),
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
    await tx.insert(toolConnectionInstalls).values(connectionIds.map(connectionId => ({
      companyId, connectionId,
      targetType: "agent" as const, targetId: created.id,
      createdByUserId: install.createdByUserId,
    }))).onConflictDoNothing();
  }
  await agentCredentialService(txDb).syncAgentSecretBindings(created, txDb);
  if (!options?.setupOnly && options?.createdByUserId && !readBuiltInAgentMarker(created.metadata)) {
    await initializePrimaryAgent(txDb, companyId, options.createdByUserId, created.id);
  }
}

export async function prepareAgentHireApproval(txDb: Db, existing: AgentHireRecord, approvedPayload?: Record<string, unknown> | null): Promise<AgentConfigurationPatch> {
  const approvedPatch = approvedPayload ? configPatchFromApprovalPayload(approvedPayload) : {};
  const patch = { ...approvedPatch } as AgentConfigurationPatch;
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
  if (patch.adapterConfig !== undefined) await notifySkillVersionPinChange(txDb, existing.companyId, existing.adapterConfig ?? {}, patch.adapterConfig);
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

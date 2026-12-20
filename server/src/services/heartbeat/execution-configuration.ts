import { supportsPaperclipRunnerPreconfiguredHome } from "../native-runtime/provider-profile.js";
import { agentHarnessType } from "@paperclipai/shared";
import { observabilitySecretValues } from "@paperclipai/adapter-utils/agent-observability";
import { agentObservabilityService, unavailableAgentObservability, type ResolvedAgentObservability } from "../agent-observability.js";
import { agentObservabilityLaunch } from "../agent-observability-launch.js";
import { withSkillActor } from "../skill-access.js";
import type { AuthorizationActor } from "../authorization.js";
import { readExecutionConfigurationRows, assertExecutionConfigurationCurrent, configurationChangedBeforeLaunch,
  executionEnvironmentConfigurationFingerprint, type PlainLaunchSources } from "./execution-configuration-fence.js";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, projects, type Db, type agents } from "@paperclipai/db";
import type { AiConnectionBinding } from "@paperclipai/shared";
import { readPaperclipSkillSyncPreference, resolvePaperclipDesiredSkillNames, resolveLegacyPaperclipDesiredSkillNames,
  writePaperclipSkillSyncPreference } from "@paperclipai/adapter-utils/server-utils";
import { parseObject } from "../../adapters/utils.js";
import { logger } from "../../middleware/logger.js";
import { AI_CONNECTION_BUSY_RETRY_REASON, extractWakeCommentIds, isNonAssigneeWorkspaceBusyRetry } from "../../modules/run-dispatch/index.js";
import { createAgentIdentityRedactor, secretEnvironmentValues, secretOutputForms } from "../agent-identity-redaction.js";
import { attachRunOutputRedactor } from "../run-protected-text.js";
import { agentIdentityService, supportsManagedAgentIdentity } from "../agent-identity.js";
import { readAiConnectionConfigurationFailure, readAiCredentialAccessFailure } from "../ai-connection-configuration-failure.js";
import { AI_AUTH_ENV_KEYS, isAiConnectionBusy, prepareManagedAiRuntime, stripAiAuthBindings } from "../ai-connection-runtime.js";
import { getDefaultCloudTrialInferenceController } from "../cloud-trial-inference.js";
import { isAgentUsingCloudTrialInference } from "@paperclipai/shared";
import { managedAiSessionIdentityCompatible } from "../ai-connection-session.js";
import type { companySkillService } from "../company-skills.js";
import { connectionIntentService } from "../connection-intents.js";
import {
  PLUGIN_RUNNER_AI_CONNECTION_REQUIRED,
  pluginEnvironmentRunnerTaskDriver,
  pluginRunnerAiConnectionRequiredMessage,
  requiresPluginRunnerAiConnection,
} from "../plugin-runner-ai-connection.js";
import { prepareConnectionInstructionDelivery } from "../connection-instructions.js";
import { applyConnectorSkills, prepareConnectorSkillDelivery, resolveConnectorAssignments } from "../connector-runtime.js";
import { resolveManagedGitHubIdentitySelection } from "../git-credentials.js";
import { hasAssignedMcpGateway, resolveAssignedConnectionInstructionsForRun, resolveMcpConnectionSkillsForRun } from "../native-runtime/assigned-mcp-tools.js";
import { applyMcpConnectionSkills } from "../mcp-skill-runtime.js";
import { recordFailedSkillPreparation, type NativeRunHistoricalSpan } from "../native-runtime/native-run-trace.js";
import { collectRunFailureSecretValues } from "../run-failure-diagnostics.js";
import { skillVersionSelectionMap } from "../runtime-skill-selections.js";
import { environmentSkillConfig } from "../environment-skills.js";
import type { selectHeartbeatEnvironment } from "./environment-selection.js";
import type { createHeartbeatRetries } from "./retries.js";
import type { createHeartbeatLifecycle } from "./run-lifecycle.js";
import { createHeartbeatPreparationTiming } from "./preparation-timing.js";
import { mcpAppViewsService, renderMcpAppRunContext } from "../mcp-app-views.js";
import { readGitHubReviewOpening, renderMaskedGitHubReviewOpening } from "../chat-channels/github/review-opening-context.js";
import { providerInputRedactor } from "../provider-input-redaction.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import {
  ConfigurationIncompleteFailure, applyRunScopedMentionedSkillKeys, connectionsLeftOutForHealth, resolveExecutionRunAdapterConfig,
  resolveRunScopedMentionedSkillKeys, type createHeartbeatRunPreparation, type resolveAcceptedPlanWakeRoutingDecision,
} from "./run-preparation.js";
import { buildExecutionWorkspaceConfigSnapshot, stripWorkspaceRuntimeFromExecutionRunConfig } from "./workspaces.js";
import type { HeartbeatWorkspacePreparationInput } from "./workspace-preparation.js";

const ACCEPTED_PLAN_CONVERSION_SKILL_KEY =
  "paperclipai/paperclip/paperclip-converting-plans-to-tasks";

type ManagedAiRuntime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type EnvironmentSelection = Awaited<ReturnType<typeof selectHeartbeatEnvironment>>;

/** Preparation and routing must use the same immutable mode as native recovery. */
export function bindHeartbeatRunnerHomeMode(config: Record<string, unknown>, persistedExecution: unknown): Record<string, unknown> {
  const saved = parseObject(persistedExecution);
  if (Object.keys(saved).length === 0) return config;
  // Execution schemas before v7 always used isolated homes.
  const homeMode = saved.homeMode ?? "isolated";
  // Omission already means isolated. Recovery must not add a fingerprinted
  // configuration property merely to restate that unchanged default.
  if (homeMode === "isolated" && config.homeMode === undefined) return config;
  return { ...config, homeMode };
}

export interface HeartbeatExecutionConfigurationInput {
  run: typeof heartbeatRuns.$inferSelect;
  agent: typeof agents.$inferSelect;
  task: {
    issueId: string | null;
    issueLaunchConfiguration?: PlainLaunchSources["issue"];
    context: Record<string, unknown>;
    responsibleUserId: string | null;
    acceptedPlanContinuationWake: boolean;
    acceptedPlanWakeRoutingDecision: Awaited<ReturnType<typeof resolveAcceptedPlanWakeRoutingDecision>> | null;
    taskProjectContext: Pick<typeof projects.$inferSelect, "id" | "env"> | null;
    routineEnvContext: Awaited<ReturnType<ReturnType<typeof createHeartbeatRunPreparation>["getRoutineEnvForExecutionIssueWithFence"]>>;
    /** Resolved from the durable Studio test row by task-context, never wake input. */
    pinnedSkillTest?: { key: string; versionId: string } | null;
    /** Restart recovery is reconnecting to this run's live remote Runner. */
    adoptingLiveRunner?: boolean;
  };
  config: {
    sourceWorkspaceConfig: Record<string, unknown>;
    aiBinding: AiConnectionBinding | undefined;
  };
  policy: Pick<HeartbeatWorkspacePreparationInput["policy"],
    "trustPreset" | "useIsolatedTaskDirectory" | "requestedExecutionWorkspaceMode"> & { explicitTaskDirectory: boolean };
  environment: Pick<EnvironmentSelection,
    "selectedEnvironmentId" | "selectedEnvironmentForConfig" | "resolvedInstanceSettings" | "persistedNativeExecutionInput" | "environmentSelectionSnapshot">;
  services: {
    secretsSvc: Parameters<typeof resolveExecutionRunAdapterConfig>[0]["secretsSvc"];
    companySkills: Pick<ReturnType<typeof companySkillService>, "withRuntimeSkillEntries">;
    appendRunEvent: ReturnType<typeof createHeartbeatLifecycle>["appendRunEvent"];
    finalizeAiConnectionBusyDeferral: ReturnType<typeof createHeartbeatRetries>["finalizeAiConnectionBusyDeferral"];
  };
  // The executor must observe these before a later preparation step can throw.
  onFailureSecretsResolved: (readSecrets: () => string[]) => void;
  onManagedAiRuntimeAcquired: (runtime: ManagedAiRuntime) => void;
  onCloudTrialRuntimeCleanup?: (cleanup: () => Promise<void>) => void;
  onIdentityRedactorPrepared: (redactor: ReturnType<typeof createAgentIdentityRedactor>) => void;
}

export function buildHeartbeatWorkspaceConfiguration(
  sourceWorkspaceConfig: Record<string, unknown>,
  { useIsolatedTaskDirectory, explicitTaskDirectory, requestedExecutionWorkspaceMode }: HeartbeatExecutionConfigurationInput["policy"],
  selectedEnvironmentId: string | null,
) {
  const forceDirectoryStrategy = useIsolatedTaskDirectory || (explicitTaskDirectory && (
    requestedExecutionWorkspaceMode === "agent_default" || Object.keys(parseObject(sourceWorkspaceConfig.workspaceStrategy)).length > 0
  ));
  const mergedConfig: Record<string, unknown> = {
    ...sourceWorkspaceConfig,
    // The base below is already task-owned. Keep directory transport while
    // preserving isolated mode and the mandatory sandbox preflight.
    ...(forceDirectoryStrategy ? { workspaceStrategy: { type: "project_primary" } } : {}),
  };
  return { mergedConfig, configSnapshot: buildExecutionWorkspaceConfigSnapshot(mergedConfig, selectedEnvironmentId) };
}

/** Assembles effective run configuration; the executor retains cleanup ownership. */
export async function prepareHeartbeatExecutionConfiguration(db: Db, input: HeartbeatExecutionConfigurationInput) {
  const { run, agent, onFailureSecretsResolved, onManagedAiRuntimeAcquired, onIdentityRedactorPrepared } = input;
  const time = createHeartbeatPreparationTiming(run.id);
  const { issueId, context, responsibleUserId, acceptedPlanContinuationWake, acceptedPlanWakeRoutingDecision, taskProjectContext, routineEnvContext, pinnedSkillTest } = input.task;
  const { selectedEnvironmentId, selectedEnvironmentForConfig, resolvedInstanceSettings, persistedNativeExecutionInput } = input.environment;
  const supersessions = Number(parseObject(run.resultJson?.configurationSupersession).attempt ?? 0);
  const configurationRows = !persistedNativeExecutionInput ? await readExecutionConfigurationRows(db, {
    companyId: agent.companyId, environmentId: selectedEnvironmentForConfig?.id ?? null, projectId: taskProjectContext?.id ?? null,
    environmentSelection: input.environment.environmentSelectionSnapshot,
    plainSources: { agentId: agent.id, agentEnv: parseObject(agent.adapterConfig).env, agentDefaultEnvironmentId: agent.defaultEnvironmentId,
      issue: input.task.issueLaunchConfiguration ?? null,
      liveRoutine: routineEnvContext.liveRoutineId ? { id: routineEnvContext.liveRoutineId, env: routineEnvContext.env } : null },
  }) : null;
  if (configurationRows?.environment && selectedEnvironmentForConfig) {
    // Selection already used driver/config to choose transport and workspace.
    // Do not silently substitute a newer transport into that preparation.
    if (executionEnvironmentConfigurationFingerprint({ ...selectedEnvironmentForConfig, env: configurationRows.environment.env }) !== configurationRows.environmentFingerprint) {
      throw configurationChangedBeforeLaunch(supersessions);
    }
    selectedEnvironmentForConfig.envVars = configurationRows.environment.env as typeof selectedEnvironmentForConfig.envVars;
  }
  if (configurationRows?.project && taskProjectContext) taskProjectContext.env = configurationRows.project.env;
  const useSshHostAuth = selectedEnvironmentForConfig?.driver === "ssh" && selectedEnvironmentForConfig.config.useHostAuth !== false && !persistedNativeExecutionInput;
  let sshRunnerHomeMode: "isolated" | "preconfigured" | undefined;
  if (agent.adapterType === "paperclip_runner" && selectedEnvironmentForConfig?.driver === "ssh" && !persistedNativeExecutionInput) {
    sshRunnerHomeMode = useSshHostAuth && supportsPaperclipRunnerPreconfiguredHome(agent.adapterConfig, { companyId: agent.companyId }) ? "preconfigured" : "isolated";
  }
  const sourceWorkspaceConfig = agent.adapterType === "paperclip_runner"
    ? { ...input.config.sourceWorkspaceConfig,
        homeMode: bindHeartbeatRunnerHomeMode({ ...parseObject(agent.adapterConfig), ...(sshRunnerHomeMode ? { homeMode: sshRunnerHomeMode } : {}) }, persistedNativeExecutionInput).homeMode }
    : input.config.sourceWorkspaceConfig;
  const preconfiguredHome = agent.adapterType === "paperclip_runner" && sourceWorkspaceConfig.homeMode === "preconfigured";
  if (preconfiguredHome && pinnedSkillTest) {
    throw new ConfigurationIncompleteFailure("Skill tests require an isolated Runner home to deliver the saved version.", {
      configurationIncomplete: { reason: "skill_unavailable", actionUrl: `/agents/${agent.id}/runtime` },
    });
  }
  // A plugin Runner-task environment runs only managed AI connections or Cloud
  // starter-trial inference. Refuse a new admission before secrets, leases, or
  // provider calls. Resumed native input keeps the contract it was admitted under.
  if (requiresPluginRunnerAiConnection({
    adapterType: agent.adapterType,
    preconfiguredHome,
    hasAiBinding: Boolean(input.config.aiBinding),
    runtimeConfig: agent.runtimeConfig,
  }) && !persistedNativeExecutionInput
    && selectedEnvironmentForConfig && await pluginEnvironmentRunnerTaskDriver(db, selectedEnvironmentForConfig)) {
    throw new ConfigurationIncompleteFailure(pluginRunnerAiConnectionRequiredMessage(preconfiguredHome), {
      configurationIncomplete: { reason: PLUGIN_RUNNER_AI_CONNECTION_REQUIRED, actionUrl: `/agents/${agent.id}/runtime`,
        ...(preconfiguredHome ? { homeMode: "preconfigured" } : {}) },
    });
  }
  const initialHarness = agentHarnessType(agent.adapterType, sourceWorkspaceConfig);
  const observabilityKind = (harness: string) => harness === "codex_local" ? "codex" as const
    : harness === "claude_local" ? "claude" as const
      : harness === "opencode_local" && agent.adapterType === "paperclip_runner" ? "opencode" as const : undefined;
  const unsupportedObservability = !observabilityKind(initialHarness)
    ? "unsupported_harness" as const : preconfiguredHome && initialHarness === "codex_local" ? "unsupported_home_mode" as const : undefined;
  const observabilitySnapshot: ResolvedAgentObservability = await agentObservabilityService(db).resolve(agent.companyId, { runId: run.id, agentId: agent.id, responsibleUserId, issueId, unavailableReason: unsupportedObservability })
    .catch(() => unavailableAgentObservability(agent.companyId, "configuration_invalid"));
  const identityRedactor = attachRunOutputRedactor(run.id, createAgentIdentityRedactor());
  const earlyObservability = unsupportedObservability === undefined && observabilityKind(initialHarness)
    ? agentObservabilityLaunch(observabilitySnapshot, { kind: observabilityKind(initialHarness)!, companyId: agent.companyId, agentId: agent.id }) : undefined;
  identityRedactor.values.push(...observabilitySecretValues(earlyObservability));
  onIdentityRedactorPrepared(identityRedactor);
  // The executor keeps these values in its failure redactor before any later
  // preparation step can fail. Subsequent provider/identity values extend it.
  onFailureSecretsResolved(() => []);
  const aiBinding = preconfiguredHome || useSshHostAuth ? undefined : input.config.aiBinding;
  if (selectedEnvironmentForConfig?.driver === "ssh" && selectedEnvironmentForConfig.config.useHostAuth === false && !aiBinding && !persistedNativeExecutionInput) {
    throw new ConfigurationIncompleteFailure("Select an AI account for this agent or enable authentication configured on the remote machine in the SSH environment's advanced settings.", {
      configurationIncomplete: { reason: "ssh_ai_connection_required", actionUrl: `/agents/${agent.id}/runtime` },
    });
  }
  const { trustPreset } = input.policy;
  const { secretsSvc, companySkills, appendRunEvent, finalizeAiConnectionBusyDeferral } = input.services;
  let managedAiRuntime: ManagedAiRuntime | undefined;
  const { mergedConfig, configSnapshot } = buildHeartbeatWorkspaceConfiguration(sourceWorkspaceConfig, input.policy, selectedEnvironmentId);
  const executionRunConfig =
    stripWorkspaceRuntimeFromExecutionRunConfig(mergedConfig);
  const skillActor: AuthorizationActor = { type: "agent", agentId: agent.id, companyId: agent.companyId,
    runId: run.id, source: "agent_jwt", onBehalfOfUserId: responsibleUserId === "local-board" ? null : responsibleUserId };
  const [mentionedSkills, githubIdentity] = await Promise.allSettled([
    preconfiguredHome || pinnedSkillTest ? Promise.resolve([]) : time("configuration_mentions", () => resolveRunScopedMentionedSkillKeys({
      db,
      companyId: agent.companyId,
      issueId,
      commentIds: extractWakeCommentIds(context),
      actor: skillActor,
    })),
    time("configuration_github_identity", () => resolveManagedGitHubIdentitySelection(db, agent.companyId, {
      agentId: agent.id, responsibleUserId, allowStandingDelegation: false,
    })),
  ]);
  if (mentionedSkills.status === "rejected") throw mentionedSkills.reason;
  if (githubIdentity.status === "rejected") throw githubIdentity.reason;
  const runScopedMentionedSkillKeys = mentionedSkills.value;
  const runScopedSkillKeys =
    !pinnedSkillTest && acceptedPlanContinuationWake &&
    !acceptedPlanWakeRoutingDecision?.suppressAcceptedContinuation
      ? [...runScopedMentionedSkillKeys, ACCEPTED_PLAN_CONVERSION_SKILL_KEY]
      : runScopedMentionedSkillKeys;
  const githubSelection = githubIdentity.value;
  const useHostGitHub =
    !githubSelection.configured &&
    trustPreset.kind === "standard" &&
    ["local", "ssh"].includes(
      selectedEnvironmentForConfig?.driver ?? "local",
    );

  const isCloudTrial = !aiBinding && isAgentUsingCloudTrialInference(agent.runtimeConfig);
  const stripAiEnv = Boolean(aiBinding) || isCloudTrial;
  // Launch-time identity is immutable even when accepted steering later changes
  // the run's responsibleUserId. Publish it before resolving user-secret values.
  if (!persistedNativeExecutionInput) {
    context.paperclipSecretIdentity = { responsibleUserId };
    // Safe content fingerprints and consumed selection, not resolved values.
    // Recovery retains these alongside its immutable admitted execution input.
    context.paperclipHeldConfiguration = {
      agentEnvFingerprint: configurationRows?.agentEnvFingerprint,
      agentDefaultEnvironmentId: agent.defaultEnvironmentId,
      selection: configurationRows?.environmentSelection ?? null,
    };
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ paperclipSecretIdentity: context.paperclipSecretIdentity, paperclipHeldConfiguration: context.paperclipHeldConfiguration })}::jsonb` })
      .where(eq(heartbeatRuns.id, run.id));
  }
  const resolveConfiguration = (environmentEnv: unknown, projectEnv: unknown) => resolveExecutionRunAdapterConfig({
      managedAiCredentials: stripAiEnv,
      managedGitHubCredentials: !useHostGitHub,
      companyId: agent.companyId,
      agentId: agent.id,
      adapterType: agent.adapterType,
      issueId,
      heartbeatRunId: run.id,
      environmentId: selectedEnvironmentForConfig?.id ?? null,
      environmentEnv: stripAiEnv ? stripAiAuthBindings(environmentEnv) : environmentEnv,
      environmentDriver: selectedEnvironmentForConfig?.driver ?? null,
      projectId: taskProjectContext?.id ?? null,
      routineId: routineEnvContext.routineId,
      responsibleUserId,
      executionRunConfig: stripAiEnv ? { ...executionRunConfig, env: stripAiAuthBindings(executionRunConfig.env) } : executionRunConfig,
      projectEnv: stripAiEnv ? stripAiAuthBindings(projectEnv) : projectEnv,
      routineEnv: stripAiEnv ? stripAiAuthBindings(routineEnvContext.env) : routineEnvContext.env,
      secretsSvc,
      trustPreset,
    });
  // Fingerprinting, resolution and the dispatch fence share the same content snapshot.
  const { resolvedConfig, configuredTaskEnvironment, secretKeys, secretManifest } =
    await time("configuration_secrets", () => resolveConfiguration(selectedEnvironmentForConfig?.envVars ?? null, taskProjectContext?.env ?? null));
  const assertConfigurationCurrent = async (transaction: unknown, ownershipIssueId: string | null, lockIssue: () => Promise<void>) => {
    if (!configurationRows) return lockIssue(); // Recovery owns its saved execution contract.
    return assertExecutionConfigurationCurrent(transaction as Db, configurationRows, secretManifest, supersessions, ownershipIssueId, lockIssue);
  };
  onFailureSecretsResolved(() => collectRunFailureSecretValues(resolvedConfig.env, secretKeys));
  identityRedactor.addSecretValues(secretEnvironmentValues(resolvedConfig.env, secretKeys));
  if (aiBinding) {
    try {
      managedAiRuntime = await time("configuration_ai_runtime", () => prepareManagedAiRuntime(db, { companyId: agent.companyId, agentId: agent.id, responsibleUserId, adapterType: agent.adapterType, binding: aiBinding, config: resolvedConfig }));
      onManagedAiRuntimeAcquired(managedAiRuntime);
    } catch (error) {
      // Only fresh executions can receive a pre-provider wait receipt. A
      // persisted native input may already have provider effects to recover.
      if (isAiConnectionBusy(error) && !persistedNativeExecutionInput) {
        // Use the authority recorded by the locked admission gate, never
        // the issue's mutable assignee observed during runtime preparation.
        const authorizedNonAssigneeWake =
          parseObject(run.runnerProfileJson).aiConnectionNonAssigneeCommentWake === true ||
          (run.scheduledRetryReason === AI_CONNECTION_BUSY_RETRY_REASON &&
            isNonAssigneeWorkspaceBusyRetry(run.scheduledRetryReason, parseObject(run.contextSnapshot)));
        await finalizeAiConnectionBusyDeferral(run, error, !authorizedNonAssigneeWake);
        return { prepared: false as const };
      }
      if (responsibleUserId && issueId) {
        await connectionIntentService(db).request({ sub: agent.id, company_id: agent.companyId, run_id: run.id, responsible_user_id: responsibleUserId }, aiBinding.provider, { purpose: "ai" }).catch(() => {
          logger.warn({ runId: run.id, agentId: agent.id }, "Could not attach AI connection request; runtime configuration action remains available");
        });
      }
      throw new ConfigurationIncompleteFailure(error instanceof Error ? error.message : "Configure this agent’s AI connection", {
        configurationIncomplete: { reason: "ai_connection_unavailable", companyId: agent.companyId, agentId: agent.id, responsibleUserId,
          ...(!persistedNativeExecutionInput && readAiConnectionConfigurationFailure(error)
            ? { selectionFailure: readAiConnectionConfigurationFailure(error) } : {}),
          ...(readAiCredentialAccessFailure(error)
            ? { credentialAccess: readAiCredentialAccessFailure(error) } : {}),
          provider: aiBinding.provider, method: aiBinding.method, actionUrl: `/agents/${agent.id}/runtime`,
          fingerprint: `ai:${agent.id}:${responsibleUserId}:${JSON.stringify(aiBinding)}` },
      });
    }
    const savedAiAccount = parseObject(run.contextSnapshot?.aiConnection);
    if (persistedNativeExecutionInput && !managedAiSessionIdentityCompatible(
      savedAiAccount.sessionIdentity ?? savedAiAccount.identity,
      managedAiRuntime.sessionIdentity,
      managedAiRuntime.identity,
    )) {
      throw new ConfigurationIncompleteFailure("The AI account changed while this native run was suspended. Start a new execution.", { configurationIncomplete: { reason: "ai_connection_changed", actionUrl: `/agents/${agent.id}/runtime` } });
    }
    Object.assign(resolvedConfig, managedAiRuntime.config);
    for (const key of AI_AUTH_ENV_KEYS) secretKeys.add(key);
    context.aiConnection = { ...managedAiRuntime.attribution, accountName: managedAiRuntime.accountName, identity: managedAiRuntime.identity, sessionIdentity: managedAiRuntime.sessionIdentity };
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ aiConnection: context.aiConnection, ...(context.aiRouterTaskKey ? { aiRouterTaskKey: context.aiRouterTaskKey } : {}), ...(context.aiRouterSelection ? { aiRouterSelection: context.aiRouterSelection } : {}) })}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
  } else if (isAgentUsingCloudTrialInference(agent.runtimeConfig)) {
    const cloudTrialRuntime = await time("configuration_ai_runtime", () =>
      getDefaultCloudTrialInferenceController().prepareCloudTrialRuntime(db, {
        companyId: agent.companyId,
        agentId: agent.id,
        runId: run.id,
        model: typeof resolvedConfig.model === "string" ? resolvedConfig.model : undefined,
      }),
    );
    input.onCloudTrialRuntimeCleanup?.(cloudTrialRuntime.cleanup);
    const currentEnv = parseObject(resolvedConfig.env);
    resolvedConfig.env = {
      ...stripAiAuthBindings(currentEnv),
      ...cloudTrialRuntime.env,
    };
    resolvedConfig.model = cloudTrialRuntime.defaultModel;
    for (const key of AI_AUTH_ENV_KEYS) secretKeys.add(key);
    identityRedactor.addSecretValues(cloudTrialRuntime.secretValues);
  }
  if (secretManifest.length > 0) {
    context.paperclipSecrets = {
      manifest: secretManifest,
    };
  } else {
    delete context.paperclipSecrets;
  }
  const storedVersions = parseObject(run.contextSnapshot?.skillVersions);
  const hasStoredVersions = Object.prototype.hasOwnProperty.call(run.contextSnapshot ?? {}, "skillVersions");
  if (hasStoredVersions && (!run.contextSnapshot?.skillVersions || typeof run.contextSnapshot.skillVersions !== "object"
    || Array.isArray(run.contextSnapshot.skillVersions) || Object.values(storedVersions).some(value =>
      typeof value !== "string" || !/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(value)))) {
    throw new ConfigurationIncompleteFailure("The saved skill selection is incomplete. Recover its exact versions before retrying.", {
      configurationIncomplete: { reason: "skill_unavailable", actionUrl: "/skills" },
    });
  }
  const savedShadowedSkills = Array.isArray(run.contextSnapshot?.shadowedSkills)
    ? run.contextSnapshot.shadowedSkills.flatMap(value => {
      const saved = parseObject(value);
      return typeof saved.key === "string" && typeof saved.shadowedBy === "string" && Object.hasOwn(storedVersions, saved.shadowedBy)
        ? [{ key: saved.key, shadowedBy: saved.shadowedBy }] : [];
    }) : [];
  const selectedConfig = pinnedSkillTest
    ? writePaperclipSkillSyncPreference(resolvedConfig, [pinnedSkillTest])
    : applyRunScopedMentionedSkillKeys(resolvedConfig, runScopedSkillKeys);
  const { config: effectiveResolvedConfig, skillKeys: environmentSkills, shadowedSkills } = hasStoredVersions
    ? { config: selectedConfig, skillKeys: [], shadowedSkills: savedShadowedSkills }
    : await environmentSkillConfig(db, agent.companyId, selectedEnvironmentForConfig, selectedConfig);
  if (shadowedSkills?.length) {
    context.shadowedSkills = shadowedSkills;
    if (!hasStoredVersions) await appendRunEvent(run, { eventType: "skills.shadowed", stream: "system", level: "warn",
      message: shadowedSkills.map(({ key, shadowedBy }) => `Skill "${key}" was skipped because required plugin skill "${shadowedBy}" uses the same name.`).join("\n"),
      payload: { shadowedSkills } });
  }
  const runtimeSkillPreference = readPaperclipSkillSyncPreference(
    effectiveResolvedConfig,
  );
  const nativeRunnerPreparationSpans: NativeRunHistoricalSpan[] = [];
  const skillsPrepareStartedAtMs = Date.now();
  let skillsPrepareEndedAtMs = skillsPrepareStartedAtMs;
  let skillDeliveryConfig = effectiveResolvedConfig;
  // A live remote Runner already holds the files of its admitted skill versions.
  // Reuse that exact selection instead of re-downloading it on this server.
  const reuseAdmittedSkills = input.task.adoptingLiveRunner === true && hasStoredVersions
    && persistedNativeExecutionInput != null && "runtimeContext" in persistedNativeExecutionInput;
  const prepareSkills = async () => {

    try {
      const versionSelections = hasStoredVersions
        ? new Map(Object.entries(storedVersions).filter((entry): entry is [string, string | null] => entry[1] === null || typeof entry[1] === "string"))
        : skillVersionSelectionMap(runtimeSkillPreference.desiredSkillEntries, {
          versionPinsEnabled: resolvedInstanceSettings.experimental.enableBetaSkills === true,
        });
      // Studio always executes its saved revision, independently of assignment
      // pins and the Beta skills preference. Recovery keeps the admitted map.
      if (!hasStoredVersions && pinnedSkillTest) versionSelections.set(pinnedSkillTest.key, pinnedSkillTest.versionId);
      return await withSkillActor(skillActor, () => companySkills.withRuntimeSkillEntries(agent.companyId, {
        versionSelections, ...(reuseAdmittedSkills ? { admittedVersionsOnly: true } : { snapshotLatest: true }),
        ...(hasStoredVersions
          ? { onlyKeys: new Set(Object.keys(storedVersions)) }
          : { selectionConfig: effectiveResolvedConfig, includeLegacy: agent.adapterType !== "paperclip_runner" }),
        selectVersions: async entries => {
          const available = hasStoredVersions ? entries.filter(entry => Object.prototype.hasOwnProperty.call(storedVersions, entry.key)) : entries;
          const availableKeys = new Set(available.map(entry => entry.key));
          if (!hasStoredVersions && pinnedSkillTest && (!availableKeys.has(pinnedSkillTest.key)
            || shadowedSkills?.some(skill => skill.key === pinnedSkillTest.key))) {
            throw new ConfigurationIncompleteFailure("The skill test's pinned skill is unavailable or no longer permitted.", {
              configurationIncomplete: { reason: "skill_unavailable", actionUrl: "/skills" },
            });
          }
          if (hasStoredVersions && Object.keys(storedVersions).some(key => !availableKeys.has(key))) {
            throw new ConfigurationIncompleteFailure("A pinned skill is unavailable or no longer permitted.", {
              configurationIncomplete: { reason: "skill_unavailable", actionUrl: "/skills" },
            });
          }
          const desiredKeys = hasStoredVersions
            ? Object.keys(storedVersions)
            : agent.adapterType === "paperclip_runner"
              ? resolvePaperclipDesiredSkillNames(effectiveResolvedConfig, available)
              : resolveLegacyPaperclipDesiredSkillNames(effectiveResolvedConfig, available);
          const selectedKeys = new Set(desiredKeys.filter(key => availableKeys.has(key)));
          const resolved = available.filter(entry => selectedKeys.has(entry.key));
          skillDeliveryConfig = writePaperclipSkillSyncPreference(effectiveResolvedConfig,
            resolved.map(entry => ({ key: entry.key, versionId: entry.versionId ?? null })));
          if (!hasStoredVersions) {
            const skillVersions = Object.fromEntries(resolved.map(entry => [entry.key, entry.versionId ?? entry.currentVersionId ?? null]));
            context.skillVersions = skillVersions;
            context.skillSelectionSnapshot = true;
            await db.update(heartbeatRuns).set({ contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ skillVersions, skillSelectionSnapshot: true, ...(shadowedSkills?.length ? { shadowedSkills } : {}) })}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
          }
          return selectedKeys;
        },
      }, async entries => {
        for (const key of [...runScopedMentionedSkillKeys.filter(key => !shadowedSkills?.some(skill => skill.key === key)), ...(hasStoredVersions ? [] : environmentSkills)]) {
          const entry = entries.find(candidate => candidate.key === key);
          if (!entry || entry.sourceStatus === "missing") {
            throw new ConfigurationIncompleteFailure("A referenced skill is unavailable. Restore its installed version or update the task's skill reference.", {
              configurationIncomplete: { reason: "skill_unavailable", skillKey: key, actionUrl: "/skills" },
            });
          }
        }
        return entries;
      }));
    } catch (error) {
      if (agent.adapterType === "paperclip_runner") {
        await recordFailedSkillPreparation({
          runId: run.id,
          startedAtMs: skillsPrepareStartedAtMs,
          onEvent: async (event) => {
            await appendRunEvent(run, event);
          },
        });
      }
      throw error;
    }
  };
  const skillsPreparation = (preconfiguredHome ? Promise.resolve([])
    : time(reuseAdmittedSkills ? "configuration_skills_adopted" : "configuration_skills", prepareSkills))
    .finally(() => { skillsPrepareEndedAtMs = Date.now(); });
  const assignmentsPreparation = preconfiguredHome ? Promise.resolve([]) : time("configuration_connector_assignments", () => resolveConnectorAssignments(db, { companyId: agent.companyId, agentId: agent.id, runId: run.id, issueId: typeof context.issueId === "string" ? context.issueId : undefined }));
  // Context that MCP Apps widgets on this task reported (`ui/update-model-context`).
  // One indexed read beside the other preparation; it never fails or delays the run on error.
  const mcpAppContextPreparation = typeof context.issueId === "string"
    ? time("configuration_mcp_app_context", () => mcpAppViewsService(db).runContextForIssue(agent.companyId, context.issueId as string))
      .then(renderMcpAppRunContext)
      .catch((error) => {
        logger.warn({ err: error, runId: run.id }, "App context from task widgets could not be loaded; the run continues without it");
        return null;
      })
    : Promise.resolve(null);
  // A GitHub review run's first reads (the PR's metadata, changed files with line counts, newest comments), made
  // beside the other preparation as the run's own read_pull_request calls through the tool gateway (policy with each
  // call's arguments, audit, result validation). It never fails or holds up the run.
  const githubReviewOpeningScope = { companyId: agent.companyId, agentId: agent.id, issueId: context.issueId as string, runId: run.id };
  // The run's managed identity, loaded once: by the opening before its first read (so an identity value quoted in
  // GitHub text is masked before the gateway stores anything), or else where the configuration needs it below.
  let agentIdentityPreparation: Promise<Awaited<ReturnType<ReturnType<typeof agentIdentityService>["ensureAgentIdentity"]>> | undefined> | undefined;
  const prepareAgentIdentity = () => {
    if (!agentIdentityPreparation) {
      agentIdentityPreparation = (supportsManagedAgentIdentity(agent.adapterType, agent.adapterConfig, run.runtimeMode === "native" ? run.driverKind : undefined)
        ? time("configuration_agent_identity", () => agentIdentityService(db).ensureAgentIdentity(agent.companyId, agent.id))
        : Promise.resolve(undefined)).then((identity) => {
          identityRedactor.values.push(...createAgentIdentityRedactor(identity?.privateKeyPem).values);
          identityRedactor.values.sort((a, b) => b.length - a.length);
          return identity;
        });
      // Awaited where it is used; a failure the run never reaches is not left unhandled.
      agentIdentityPreparation.catch(() => undefined);
    }
    return agentIdentityPreparation;
  };
  // The managed AI connection's resolved values (its credential among them). Only their key names reach the run's
  // secret keys, so the opening masks the values themselves; masking a model name in GitHub text as well costs nothing.
  const managedAiOpeningMask = () => {
    const values = managedAiRuntime ? secretEnvironmentValues(resolvedConfig.env, AI_AUTH_ENV_KEYS).filter((value) => value.length >= 8) : [];
    const redactor = values.length ? createAgentIdentityRedactor(undefined, values) : null;
    return <T>(value: T): T => (redactor ? redactor.redact(value) : value);
  };
  // Every value registered for the issue's runs (both registries) and this run's resolved secrets, managed AI
  // credential and identity.
  const githubReviewOpeningMasks = async (): Promise<Array<<T>(value: T) => T>> => [
    await providerInputRedactor(db, { companyId: agent.companyId, runId: run.id, issueId: githubReviewOpeningScope.issueId }),
    managedAiOpeningMask(),
    (value) => identityRedactor.redact(value),
  ];
  // A run that re-enters with its persisted native input (restart recovery, reattachment to a live runner) already
  // submitted its turn with the opening it was admitted with. It reads nothing again and keeps that opening exactly as
  // its run record saved it (absence included), so the record and the submitted turn agree. The task-context step has
  // rebuilt the wake by now, so the admitted opening is read from the saved record, which this run has not yet rewritten.
  const admittedGitHubReviewOpening = persistedNativeExecutionInput != null || input.task.adoptingLiveRunner === true
    ? db.select({ contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, agent.companyId)))
      .then(([saved]) => {
        const savedWake = parseObject(parseObject(saved?.contextSnapshot).paperclipWake);
        return Object.hasOwn(savedWake, "githubReviewOpening") ? { githubReviewOpening: savedWake.githubReviewOpening } : {};
      })
    : null;
  // Awaited where the wake is assembled; a failure the run never reaches is not left unhandled.
  admittedGitHubReviewOpening?.catch(() => undefined);
  const githubReviewOpeningReads = !admittedGitHubReviewOpening && typeof context.issueId === "string" &&
    parseObject(context.paperclipWake).externalChatProvider === "github"
    ? time("configuration_github_review_opening", async () => {
        // The values this run resolved are registered before the first read (the heartbeat registers them again after
        // configuration), so the gateway's stored summary of each call masks them as well.
        await createRunOutputSecretStore(db).registerAll(agent.companyId, run.id,
          identityRedactor.secretSources.filter((value) => secretOutputForms([value]).length > 0));
        await prepareAgentIdentity();
        const masks = await githubReviewOpeningMasks();
        // Masked in GitHub's answer before the gateway validates or stores it, so whole values are masked before
        // redaction or any cut can change them.
        return readGitHubReviewOpening(db, githubReviewOpeningScope,
          { mask: <T>(value: T) => masks.reduce<T>((masked, mask) => mask(masked), value) });
      }).catch(() => null)
    : Promise.resolve(null);
  // Masked once more with everything known by now (identity values added after the read), then bounded and rendered.
  const githubReviewOpeningSection = () => githubReviewOpeningReads.then(async (reads) =>
    reads && renderMaskedGitHubReviewOpening(reads, await githubReviewOpeningMasks(), new Date())).catch(() => null);
  // Approved skills from connected apps load beside company skills. A skill
  // that cannot load now is left out with a warning; it never fails the run.
  const mcpSkillsPreparation = preconfiguredHome ? Promise.resolve(null)
    : time("configuration_mcp_skills", () => resolveMcpConnectionSkillsForRun(db, { companyId: agent.companyId, agentId: agent.id, runId: run.id }))
      .catch((error) => {
        logger.warn({ err: error, runId: run.id }, "Skills from connected apps could not be prepared; the run continues without them");
        return null;
      });
  const [preparedSkills, preparedAssignments, preparedInstructions] = await Promise.allSettled([
    skillsPreparation,
    assignmentsPreparation,
    assignmentsPreparation.then(() => time("configuration_connection_instructions", async () => {
      // Tell the run about a permitted connection the left-out rule drops for its health (optional: a failed read leaves the
      // notice out). The two reads are independent, so they run together, each in its own span; both settle before an error.
      const binding = { companyId: agent.companyId, agentId: agent.id, runId: run.id }, gateway = hasAssignedMcpGateway(db);
      const [leftOutForHealth, snapshot] = await Promise.allSettled([preconfiguredHome || !gateway ? [] : time("configuration_connection_health",
        () => connectionsLeftOutForHealth({ db, agent, runId: run.id })).catch((error) => {
          logger.warn({ err: error, runId: run.id }, "Connections left out for their health could not be read; the run continues without the notice");
          return []; }), gateway ? time("configuration_connection_instruction_read", () => resolveAssignedConnectionInstructionsForRun(db, binding)) : resolveAssignedConnectionInstructionsForRun(db, binding)]);
      if (snapshot.status === "rejected") throw snapshot.reason;
      return { snapshot: snapshot.value, leftOutForHealth: leftOutForHealth.status === "fulfilled" ? leftOutForHealth.value : [] };
    })),
  ]);
  if (preparedSkills.status === "rejected") throw preparedSkills.reason;
  if (preparedAssignments.status === "rejected") throw preparedAssignments.reason;
  if (preparedInstructions.status === "rejected") throw preparedInstructions.reason;
  const runtimeSkillEntries = preparedSkills.value;
  if (reuseAdmittedSkills) {
    await appendRunEvent(run, { eventType: "lifecycle", stream: "system", level: "info",
      message: "Reconnecting to the running agent with the skills it already has",
      payload: { skillPreparation: "reused_admitted", skills: runtimeSkillEntries.length } });
  }
  nativeRunnerPreparationSpans.push({
    name: "skills.prepare",
    parentName: "task.prepare",
    startedAtMs: skillsPrepareStartedAtMs,
    endedAtMs: skillsPrepareEndedAtMs,
  });
  const connectorAssignments = preparedAssignments.value;
  const appliedConnectorSkills = await time("configuration_connector_skills", () => applyConnectorSkills(skillDeliveryConfig, runtimeSkillEntries, connectorAssignments));
  const mcpSkills = await mcpSkillsPreparation;
  if (mcpSkills?.skipped.length) {
    await appendRunEvent(run, { eventType: "skills.mcp_unavailable", stream: "system", level: "warn",
      message: mcpSkills.skipped.map(({ skillName, appName, reason }) => skillName ? `Skill "${skillName}" from ${appName} was not loaded: ${reason}` : reason).join("\n"),
      payload: { skipped: mcpSkills.skipped } });
  }
  const connectorSkillConfig = mcpSkills?.loaded.length
    ? await time("configuration_mcp_skill_bundles", () => applyMcpConnectionSkills(appliedConnectorSkills, mcpSkills.loaded))
    : appliedConnectorSkills;
  // Both CLI adapters and native context materialization use the same resolved set.
  runtimeSkillEntries.splice(0, runtimeSkillEntries.length, ...connectorSkillConfig.paperclipRuntimeSkills);
  const connectorDelivery = await time("configuration_connector_delivery", () => prepareConnectorSkillDelivery(connectorSkillConfig, agent.adapterType));
  // Always replace this runtime-only field; caller wake data cannot supply skills.
  // App context is server-owned too: a caller's wake data cannot supply it.
  // Server-owned: a caller's wake data cannot supply the opening either.
  const wakeWithoutOpening = { ...parseObject(context.paperclipWake) };
  delete wakeWithoutOpening.githubReviewOpening;
  context.paperclipWake = {
    ...wakeWithoutOpening,
    connectorSkillInstructions: connectorDelivery.instructions,
    mcpAppContext: await mcpAppContextPreparation,
    ...(admittedGitHubReviewOpening ? await admittedGitHubReviewOpening : { githubReviewOpening: await githubReviewOpeningSection() }),
  };
  let runtimeConfig = await prepareConnectionInstructionDelivery({
    resolve: async () => preparedInstructions.value.snapshot,
    leftOutForHealth: preparedInstructions.value.leftOutForHealth,
    context, config: connectorDelivery.config, native: agent.adapterType === "paperclip_runner",
  });
  const agentIdentity = await prepareAgentIdentity();
  const harness = agentHarnessType(agent.adapterType, runtimeConfig);
  const observability = unsupportedObservability !== "unsupported_home_mode" && observabilityKind(harness)
    ? agentObservabilityLaunch(observabilitySnapshot, { kind: observabilityKind(harness)!, companyId: agent.companyId, agentId: agent.id }) : undefined;
  identityRedactor.values.push(...observabilitySecretValues(observability));
  identityRedactor.values.sort((a, b) => b.length - a.length);
  if (observabilitySnapshot.state === "unavailable") {
    logger.warn({ runId: run.id, reason: observabilitySnapshot.reason }, "Agent observability unavailable; execution continues without export");
    const reason = observabilitySnapshot.reason;
    await appendRunEvent(run, { eventType: "agent_observability.unavailable", stream: "system", level: "warn",
      message: reason === "unsupported_home_mode"
        ? "Company observability was not applied: automatic configuration of caller-owned Codex homes is unsupported."
        : reason === "unsupported_harness" ? "Company observability was not applied: this harness is not supported."
          : "Company observability is unavailable. Execution continues without company export.",
      payload: { reason, revision: observabilitySnapshot.revision } }).catch(() => {
        logger.warn({ runId: run.id }, "Could not record the agent observability availability diagnostic");
      });
  }
  onIdentityRedactorPrepared(identityRedactor);
  if (agentIdentity) secretKeys.add("PAPERCLIP_AGENT_PRIVATE_KEY");
  return {
    prepared: true as const,
    mergedConfig, configSnapshot, runScopedMentionedSkillKeys, githubSelection, useHostGitHub,
    resolvedConfig, configuredTaskEnvironment, secretKeys, secretManifest, assertConfigurationCurrent,
    runtimeSkillEntries, nativeRunnerPreparationSpans, runtimeConfig, agentIdentity, observability,
  };
}

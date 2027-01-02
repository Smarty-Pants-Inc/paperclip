import { lockHeldNativeSettingsConsumers, requestHeldNativeConfigurationEndForSettings } from "./native-runtime/held-native-turn.js";
import { retryDeadlockedTransactionOnce } from "./transient-lock-contention.js";
import { notifyPluginAvailability } from "./delivery-work-notifications.js";
import { notifyLiveRunRecovery, notifyLiveResourceRecovery } from "./live-run-recovery-notifications.js";
import { notifyDeferredExecutionEligibility } from "./deferred-execution-notifications.js";
import { notifyQueuedRunDispatch, notifyRunDispatch } from "./run-dispatch-notifications.js";
import { notifyStatusCardEvaluation } from "./status-card-notifications.js";
import { notifyNativeEnvironmentSettlement } from "./native-environment-settlement-notifications.js";
import { notifyMuseContactVerification, notifyExternalAgentSettlement } from "../modules/external-agents/index.js";
import { notifyExternalConversationSettlement } from "./external-conversation-settlement-notifications.js";
import { notifyNativeRecoveryNotices } from "./native-recovery-notice-notifications.js";
import { notifyNativeRunProjection } from "./native-run-projection-notifications.js";
import { notifyNativeResultCommit } from "./native-result-commit-notifications.js";
import { notifyNativeWorkspaceFinalization } from "./native-workspace-finalization-notifications.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "./instruction-collection-notifications.js";
import { notifyDirectoryCleanup } from "./directory-cleanup-notifications.js";
import { notifyInstructionCommit } from "./instruction-commit-notifications.js";
import { notifyScheduledRetryCancellation } from "./scheduled-retry-cancellation-notifications.js";
import { notifyToolConnectionHealth } from "./tool-connection-health-notifications.js";
import { notifyExternalObjectRefresh } from "./external-object-refresh-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { publishDatabaseWorkHint, publishDatabaseWorkSettled } from "@paperclipai/db/work-signals";
import { PgTransaction } from "drizzle-orm/pg-core";
import { setResolvedCloudTrialInferenceEnabled } from "./cloud-posthog-cohort.js";
import type { Db } from "@paperclipai/db";
import { companies, instanceSettings } from "@paperclipai/db";

/**
 * A `Db` or an open transaction handle — the subset of query builders the
 * settings writes use. Lets `update` run inside a caller's transaction so
 * it commits atomically with a sibling write.
 */
type InstanceSettingsTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
export type InstanceSettingsWriteDb = Pick<
  Db | InstanceSettingsTransaction,
  "select" | "insert" | "update"
>;
import {
  DEFAULT_FEEDBACK_DATA_SHARING_PREFERENCE,
  DEFAULT_BACKUP_RETENTION,
  PAPERCLIP_CLOUD_MANAGED_BY,
  instanceGeneralSettingsSchema,
  readSavedModelAfterRefusal,
  type InstanceGeneralSettings,
  instanceExperimentalSettingsSchema,
  type InstanceExperimentalSettings,
  type InstanceExperimentalSettingsWithManaged,
  type ManagedExperimentalFeatureKey,
  type ManagedSettingMetadata,
  type PatchInstanceGeneralSettings,
  type InstanceSettings,
  type PatchInstanceSettings,
  type PatchInstanceExperimentalSettings,
} from "@paperclipai/shared";
import {
  INSTANCE_FEATURE_CATALOG,
  applyOperatorGeneralDefaults,
  stripOperatorGeneralEchoes,
} from "@paperclipai/shared";
import { and, eq, is, getTableColumns, sql } from "drizzle-orm";
import { getManagedInstanceConfig, type ManagedInstanceConfig } from "./managed-config.js";
import { getOperatorSettingDefaults } from "./setting-defaults.js";
import { isCloudStagingExperimentalSetting, isCloudStagingInstance } from "./cloud-instance.js";
import { resolveVisibleExperimentalSettings } from "./settings-visibility.js";
import { forbidden } from "../errors.js";
import { announceInstanceSettingsChange, peekInstanceSettings, readChildInstanceSettings, readThroughInstanceSettings } from "./instance-settings-cache.js";
import { primaryAgentLinkSettingsAfterCommitHook, primaryAgentLinkSettingsSwitchHook } from "./primary-agent-link-settings-hook.js";
import { isDatabaseTransaction } from "./membership-read-cache.js";
import { retryIdempotentDatabaseOperation } from "../database-retry.js";

const DEFAULT_SINGLETON_KEY = "default";
type LinkSwitches = Pick<typeof instanceSettings.$inferSelect, "primaryAgentLinksStopped" | "primaryAgentLinksEnabled">;
type EverydayRow = Omit<typeof instanceSettings.$inferSelect, keyof LinkSwitches>;
/** What every log line and every run reads. The switches of links are not in it: only links and the settings page need them. */
const { primaryAgentLinksStopped: _linksStopped, primaryAgentLinksEnabled: _linksEnabled, ...EVERYDAY_COLUMNS } = getTableColumns(instanceSettings);
const instanceGeneralSettingsStorageSchema = instanceGeneralSettingsSchema.strip();
const instanceExperimentalSettingsStorageSchema = instanceExperimentalSettingsSchema.strip();
const TRUTHY_RUNTIME_ENV_VALUES = new Set(["1", "true", "yes", "on"]);

interface InstanceSettingsServiceOptions {
  runtimeEnv?: Record<string, string | undefined>;
  now?: () => Date;
}

type WorktreeRunExecutionSuppressedReason =
  | "not_worktree_runtime"
  | "flag_disabled"
  | "missing_cutoff"
  | "missing_instance_id"
  | "instance_id_mismatch"
  | "settings_read_error";

export type WorktreeRunExecutionActivationState =
  | {
      armed: true;
      cutoff: string;
      activationInstanceId: string;
      reason: null;
    }
  | {
      armed: false;
      cutoff: null;
      activationInstanceId: string | null;
      reason: WorktreeRunExecutionSuppressedReason;
    };

export function isTruthyRuntimeEnvValue(value: string | undefined) {
  return typeof value === "string" && TRUTHY_RUNTIME_ENV_VALUES.has(value.trim().toLowerCase());
}

function getRuntimeInstanceId(env: Record<string, string | undefined>) {
  const instanceId = env.PAPERCLIP_INSTANCE_ID?.trim();
  return instanceId ? instanceId : null;
}

function stripServerManagedExperimentalPatchFields(
  patch: PatchInstanceExperimentalSettings | Record<string, unknown>,
): PatchInstanceExperimentalSettings {
  const {
    worktreeRunExecutionActivatedAt: _ignoredActivatedAt,
    worktreeRunExecutionActivationInstanceId: _ignoredActivationInstanceId,
    ...patchable
  } = patch as Record<string, unknown>;
  return patchable as PatchInstanceExperimentalSettings;
}

export function applyExperimentalSettingsPatch(
  current: unknown,
  patch: PatchInstanceExperimentalSettings | Record<string, unknown>,
  options: InstanceSettingsServiceOptions = {},
): InstanceExperimentalSettings {
  const previousExperimental = normalizeExperimentalSettings(current);
  const patchable = stripServerManagedExperimentalPatchFields(patch);
  const nextExperimental = normalizeExperimentalSettings({
    ...previousExperimental,
    ...patchable,
  });
  const hasWorktreeRunExecutionPatch = Object.prototype.hasOwnProperty.call(
    patchable,
    "enableWorktreeRunExecution",
  );

  if (!hasWorktreeRunExecutionPatch) {
    return nextExperimental;
  }

  if (nextExperimental.enableWorktreeRunExecution !== true) {
    return {
      ...nextExperimental,
      worktreeRunExecutionActivatedAt: null,
      worktreeRunExecutionActivationInstanceId: null,
    };
  }

  if (previousExperimental.enableWorktreeRunExecution === true) {
    return nextExperimental;
  }

  const runtimeEnv = options.runtimeEnv ?? process.env;
  if (!isTruthyRuntimeEnvValue(runtimeEnv.PAPERCLIP_IN_WORKTREE)) {
    return nextExperimental;
  }

  return {
    ...nextExperimental,
    worktreeRunExecutionActivatedAt: (options.now ?? (() => new Date()))().toISOString(),
    worktreeRunExecutionActivationInstanceId: getRuntimeInstanceId(runtimeEnv),
  };
}

function suppressWorktreeRunExecution(
  reason: WorktreeRunExecutionSuppressedReason,
  activationInstanceId: string | null = null,
): WorktreeRunExecutionActivationState {
  return {
    armed: false,
    cutoff: null,
    activationInstanceId,
    reason,
  };
}

export function resolveWorktreeRunExecutionActivation(
  experimental: InstanceExperimentalSettings,
  currentInstanceId: string | null | undefined,
): WorktreeRunExecutionActivationState {
  if (experimental.enableWorktreeRunExecution !== true) {
    return suppressWorktreeRunExecution(
      "flag_disabled",
      experimental.worktreeRunExecutionActivationInstanceId,
    );
  }
  if (!experimental.worktreeRunExecutionActivatedAt) {
    return suppressWorktreeRunExecution(
      "missing_cutoff",
      experimental.worktreeRunExecutionActivationInstanceId,
    );
  }
  if (!currentInstanceId) {
    return suppressWorktreeRunExecution(
      "missing_instance_id",
      experimental.worktreeRunExecutionActivationInstanceId,
    );
  }
  if (experimental.worktreeRunExecutionActivationInstanceId !== currentInstanceId) {
    return suppressWorktreeRunExecution(
      "instance_id_mismatch",
      experimental.worktreeRunExecutionActivationInstanceId,
    );
  }
  return {
    armed: true,
    cutoff: experimental.worktreeRunExecutionActivatedAt,
    activationInstanceId: currentInstanceId,
    reason: null,
  };
}

export async function resolveWorktreeRunExecutionActivationState(options: {
  getExperimental: () => Promise<InstanceExperimentalSettings>;
  runtimeEnv?: Record<string, string | undefined>;
}): Promise<WorktreeRunExecutionActivationState> {
  const runtimeEnv = options.runtimeEnv ?? process.env;
  if (!isTruthyRuntimeEnvValue(runtimeEnv.PAPERCLIP_IN_WORKTREE)) {
    return suppressWorktreeRunExecution("not_worktree_runtime");
  }
  try {
    return resolveWorktreeRunExecutionActivation(
      await options.getExperimental(),
      getRuntimeInstanceId(runtimeEnv),
    );
  } catch {
    return suppressWorktreeRunExecution("settings_read_error");
  }
}

function mergeModelSlots(current: InstanceGeneralSettings["runSlotsByModel"], patch: NonNullable<PatchInstanceGeneralSettings["runSlotsByModel"]>) {
  const result = { ...current };
  for (const key of ["claude", "gpt", "claudeHelpers", "gptHelpers"] as const) {
    const value = patch[key];
    if (value === null) delete result[key];
    else if (value !== undefined) result[key] = value;
  }
  return result;
}

function normalizeGeneralSettings(raw: unknown): InstanceGeneralSettings {
  // Fork: the lists of models are read apart, so that a damaged one costs no other setting.
  const { modelAfterRefusal: savedLists, ...others } = raw && typeof raw === "object" ? raw as Record<string, unknown> : {};
  const parsed = instanceGeneralSettingsStorageSchema.safeParse(others);
  if (parsed.success) {
    const listedCompanies = Object.entries(readSavedModelAfterRefusal(savedLists)).filter(([, list]) => !Array.isArray(list) || list.length > 0);
    return {
      censorUsernameInLogs: parsed.data.censorUsernameInLogs ?? false,
      feedbackDataSharingPreference:
        parsed.data.feedbackDataSharingPreference ?? DEFAULT_FEEDBACK_DATA_SHARING_PREFERENCE,
      backupRetention: parsed.data.backupRetention ?? DEFAULT_BACKUP_RETENTION,
      // Absent => unrestricted; only carry through an explicit policy.
      ...(parsed.data.executionMode ? { executionMode: parsed.data.executionMode } : {}),
      uiTheme: parsed.data.uiTheme ?? null,
      productName: parsed.data.productName ?? null,
      // Fork: absent => Inline; only carry through an explicit default.
      ...(parsed.data.reasoningDisplayDefault ? { reasoningDisplayDefault: parsed.data.reasoningDisplayDefault } : {}),
      // Fork: see model-after-refusal.fork.ts.
      ...(listedCompanies.length ? { modelAfterRefusal: Object.fromEntries(listedCompanies) } : {}),
      ...(parsed.data.runSlotsByModel ? { runSlotsByModel: parsed.data.runSlotsByModel } : {}),
    };
  }
  return {
    censorUsernameInLogs: false,
    feedbackDataSharingPreference: DEFAULT_FEEDBACK_DATA_SHARING_PREFERENCE,
    backupRetention: DEFAULT_BACKUP_RETENTION,
    uiTheme: null,
    productName: null,
  };
}

/** The product name last read from the settings, for text the server writes without waiting on the database. */
let lastReadProductName: string | null = null;
export const currentProductName = () => lastReadProductName;

export function normalizeExperimentalSettings(raw: unknown): InstanceExperimentalSettings {
  const parsed = instanceExperimentalSettingsStorageSchema.safeParse(raw ?? {});
  if (parsed.success) {
    return {
      enableEnvironments: parsed.data.enableEnvironments ?? false,
      enableNativeRunner: parsed.data.enableNativeRunner ?? true,
      enableAiConnectionRouters: parsed.data.enableAiConnectionRouters ?? false,
      enableManagedSandboxOnly: parsed.data.enableManagedSandboxOnly ?? false,
      enableIsolatedWorkspaces: parsed.data.enableIsolatedWorkspaces ?? false,
      remoteWorkspaceStorageEnabled: parsed.data.remoteWorkspaceStorageEnabled ?? true,
      enableStalledRunStop: parsed.data.enableStalledRunStop ?? false,
      enableIsolatedWorkspacesByDefault: parsed.data.enableIsolatedWorkspacesByDefault ?? false,
      enableStreamlinedLeftNavigation: parsed.data.enableStreamlinedLeftNavigation ?? true,
      enableStreamlinedUi: parsed.data.enableStreamlinedUi ?? true,
      // Apps graduated from Experimental. Ignore historical off values while
      // continuing to accept the compatibility key in stored settings.
      enableApps: true,
      enableMcpAggregators: true,
      // Assistant connections (MCP) graduated from Experimental; ignore historical off values.
      enablePublicMcp: true,
      // The AWS connector graduated from Experimental; ignore historical off values.
      enableAwsConnector: true,
      enableAzureFoundry: parsed.data.enableAzureFoundry ?? false,
      enableOpenAiDot: parsed.data.enableOpenAiDot ?? false,
      enableMuse: parsed.data.enableMuse ?? false,
      // Left out while it is off.
      ...(parsed.data.enableOwnComputer ? { enableOwnComputer: true } : {}),
      enableGrokBot: parsed.data.enableGrokBot ?? false,
      enableChatConnectors: parsed.data.enableChatConnectors ?? false,
      // GitHub review bots graduated from Experimental; ignore historical off values.
      enableGitHubReviewBots: true,
      enableMemoryConnectors: parsed.data.enableMemoryConnectors ?? false,
      enablePaperclipNotebook: parsed.data.enablePaperclipNotebook ?? false,
      enableGoogleWorkspaceConnector: parsed.data.enableGoogleWorkspaceConnector ?? false,
      enableDreamdataConnector: parsed.data.enableDreamdataConnector ?? false,
      enableGoogleWorkspaceSelfManagedConnector: parsed.data.enableGoogleWorkspaceSelfManagedConnector ?? true,
      enableAgentChat: true,
      enableCombinedInboxTasks: parsed.data.enableCombinedInboxTasks ?? false,
      enableArtifactsV1: parsed.data.enableArtifactsV1 ?? true,
      enableConferenceRoomChat: parsed.data.enableConferenceRoomChat ?? false,
      enableClassicTaskInterface: parsed.data.enableClassicTaskInterface ?? false,
      enableLegacyComposerSubmit: parsed.data.enableLegacyComposerSubmit ?? false,
      enableIssuePlanDecompositions: parsed.data.enableIssuePlanDecompositions ?? false,
      enableExperimentalFileViewer: parsed.data.enableExperimentalFileViewer ?? false,
      enableExternalObjects: parsed.data.enableExternalObjects ?? false,
      enableSmokeLab: parsed.data.enableSmokeLab ?? false,
      enableBuiltInAgents: parsed.data.enableBuiltInAgents ?? false,
      enableBetaSkills: parsed.data.enableBetaSkills ?? false,
      enableSummaries: parsed.data.enableSummaries ?? false,
      enableStatusCards: parsed.data.enableStatusCards ?? false,
      enableResponsibilities: parsed.data.enableResponsibilities ?? false,
      enableRecords: parsed.data.enableRecords ?? false,
      enableSmarts: parsed.data.enableSmarts ?? false,
      enableDecisions: parsed.data.enableDecisions ?? false,
      enableFastResponses: parsed.data.enableFastResponses ?? false,
      enableDecisionPrioritization: parsed.data.enableDecisionPrioritization ?? false,
      enableGoalsSidebarLink: parsed.data.enableGoalsSidebarLink ?? false,
      enableServerInfoDebugView: parsed.data.enableServerInfoDebugView ?? false,
      enablePaperclipDeveloperMode: parsed.data.enablePaperclipDeveloperMode ?? false,
      enableSimplifiedEnglishInteractions: parsed.data.enableSimplifiedEnglishInteractions ?? false,
      enableFirstTaskPlanProposal: parsed.data.enableFirstTaskPlanProposal ?? false,
      enableCloudTrialInference: parsed.data.enableCloudTrialInference ?? false,
      enableQueuedMessageSteerCountdown: parsed.data.enableQueuedMessageSteerCountdown ?? false,
      autoRestartDevServerWhenIdle: parsed.data.autoRestartDevServerWhenIdle ?? false,
      enableWorkspaceBranchReconcileForward: parsed.data.enableWorkspaceBranchReconcileForward ?? true,
      enableWorkspaceDirtyQuarantineRepair: parsed.data.enableWorkspaceDirtyQuarantineRepair ?? true,
      enableOwnerInstanceAdmin: parsed.data.enableOwnerInstanceAdmin ?? false,
      enableSandboxDuplexBridge: parsed.data.enableSandboxDuplexBridge ?? false,
      enableMcpTasks: parsed.data.enableMcpTasks ?? false,
      enableAntigravitySwarm: parsed.data.enableAntigravitySwarm ?? false,
      enableAssistantQuestionCards: parsed.data.enableAssistantQuestionCards ?? false,
      enableRunnerPreviewIngress: parsed.data.enableRunnerPreviewIngress ?? false,
      enableWorktreeRunExecution: parsed.data.enableWorktreeRunExecution ?? false,
      enableInteractiveDecisionViews: parsed.data.enableInteractiveDecisionViews ?? false,
      enableCodeMode: parsed.data.enableCodeMode ?? false,
      // Absent while unset, so the settings object stays as it was before the key existed.
      ...(parsed.data.principalAgentIds ? { principalAgentIds: parsed.data.principalAgentIds } : {}),
      worktreeRunExecutionActivatedAt: parsed.data.worktreeRunExecutionActivatedAt ?? null,
      worktreeRunExecutionActivationInstanceId:
        parsed.data.worktreeRunExecutionActivationInstanceId ?? null,
    };
  }
  // Every default, as an empty object parses.
  return {
    ...normalizeExperimentalSettings({}),
    // An unrelated malformed field must not erase an explicit enrollment opt-out.
    remoteWorkspaceStorageEnabled: !(
      raw !== null && typeof raw === "object" && !Array.isArray(raw)
      && "remoteWorkspaceStorageEnabled" in raw && raw.remoteWorkspaceStorageEnabled === false
    ),
  };
}

export type ManagedExperimentalKeyMetadata = Partial<
  Record<ManagedExperimentalFeatureKey, ManagedSettingMetadata>
>;

/**
 * Overlay the cloud managed-config feature values over normalized settings.
 *
 * Read-time precedence: code floor (cloud) > managed overlay > tenant DB
 * value > schema default. (No code floors are expressed as flags today —
 * floors are enforced in code at the guarded routes, independent of any
 * flag value.) The overlay is deliberately never persisted: it re-asserts on
 * every read, so a DB restore or manual row edit cannot resurrect a
 * capability the harness has disabled.
 */
export function applyManagedExperimentalOverlay(
  experimental: InstanceExperimentalSettings,
  managedConfig: ManagedInstanceConfig | null,
): { experimental: InstanceExperimentalSettings; managedKeys: ManagedExperimentalKeyMetadata } {
  if (!managedConfig) return { experimental, managedKeys: {} };
  const next: InstanceExperimentalSettings = { ...experimental };
  const managedKeys: ManagedExperimentalKeyMetadata = {};
  for (const [key, value] of Object.entries(managedConfig.features) as Array<
    [ManagedExperimentalFeatureKey, boolean]
  >) {
    // Existing Cloud stack configs may still carry retired flags. Accept the
    // document during rollout, but never let retired flags disable Apps, Agent Chat, MCP aggregators,
    // Assistant connections (MCP), the AWS connector, or GitHub review bots.
    if (
      key === "enableApps"
      || key === "enableAgentChat"
      || key === "enableMcpAggregators"
      || key === "enablePublicMcp"
      || key === "enableAwsConnector"
      || key === "enableGitHubReviewBots"
    ) continue;
    next[key] = value;
    managedKeys[key] = { managed: true, managedBy: PAPERCLIP_CLOUD_MANAGED_BY };
  }
  return { experimental: next, managedKeys };
}

/**
 * Flags whose `cloudDefault: true` elevates instance authority and must stay
 * opt-in via explicit `PAPERCLIP_MANAGED_CONFIG` rather than being auto-enabled
 * by `applyCloudCatalogDefaults`.
 */
const CLOUD_DEFAULT_OPT_IN_ONLY_KEYS = new Set<string>(["enableOwnerInstanceAdmin"]);

function isGuardedCloudCatalogDefault(
  key: string,
  entry: { cloudDefault: boolean; selfHostedDefault: boolean },
): boolean {
  return entry.cloudDefault !== entry.selfHostedDefault && !CLOUD_DEFAULT_OPT_IN_ONLY_KEYS.has(key);
}

/**
 * Apply catalog-declared Cloud defaults when Cloud and self-hosted diverge.
 *
 * The experimental schema carries one default per flag, and the feature
 * catalog pins it to `selfHostedDefault`. A flag whose `cloudDefault` differs
 * from `selfHostedDefault` would therefore normalize to the self-hosted default
 * on a managed instance whose tenant row and managed overlay both leave it
 * unset. Re-assert the declared `cloudDefault` for those flags (except
 * authority-elevating flags in `CLOUD_DEFAULT_OPT_IN_ONLY_KEYS`, which require
 * explicit managed config). An explicit tenant value or a managed feature value
 * still wins (the overlay is applied afterwards).
 */
export function applyCloudCatalogDefaults(
  experimental: InstanceExperimentalSettings,
  rawStored: unknown,
  managedConfig: ManagedInstanceConfig | null,
): InstanceExperimentalSettings {
  if (!managedConfig) return experimental;
  const stored =
    rawStored && typeof rawStored === "object" && !Array.isArray(rawStored)
      ? (rawStored as Record<string, unknown>)
      : {};
  const next: InstanceExperimentalSettings = { ...experimental };
  for (const [key, entry] of Object.entries(INSTANCE_FEATURE_CATALOG)) {
    if (!isGuardedCloudCatalogDefault(key, entry)) continue;
    if (typeof stored[key] === "boolean") continue;
    if (typeof managedConfig.features[key as ManagedExperimentalFeatureKey] === "boolean") continue;
    (next as unknown as Record<string, unknown>)[key] = entry.cloudDefault;
  }
  return next;
}

/**
 * Keep the write path from freezing a self-hosted default into a Cloud row.
 *
 * `updateExperimental` persists the whole normalized object, and the schema
 * normalizes an omitted flag to its self-hosted default. Without this step an
 * unrelated experimental write (say, turning on Decisions) would store
 * `enableNativeRunner: true` or `enableChatConnectors: false` on a managed
 * instance whose tenant row had never mentioned the flag; every later read
 * would then treat the stored boolean as an explicit tenant choice and stop
 * re-asserting the Cloud default.
 *
 * For each guarded flag (see `applyCloudCatalogDefaults`), the stored key is
 * left absent unless the tenant already stored a boolean or this patch sets
 * the flag to something other than the Cloud default. A patch value equal to
 * the Cloud default is a full-GET echo of the read-time overlay, not a
 * choice, and is stripped the same way `stripOperatorGeneralEchoes` treats
 * operator defaults. Self-hosted rows are returned untouched.
 */
export function stripCloudCatalogDefaultEchoes(
  rawStored: unknown,
  patch: PatchInstanceExperimentalSettings | Record<string, unknown>,
  next: InstanceExperimentalSettings,
  managedConfig: ManagedInstanceConfig | null,
): Partial<InstanceExperimentalSettings> {
  if (!managedConfig) return next;
  const stored =
    rawStored && typeof rawStored === "object" && !Array.isArray(rawStored)
      ? (rawStored as Record<string, unknown>)
      : {};
  const patchRecord = patch as Record<string, unknown>;
  const result: Record<string, unknown> = { ...next };
  for (const [key, entry] of Object.entries(INSTANCE_FEATURE_CATALOG)) {
    if (!isGuardedCloudCatalogDefault(key, entry)) continue;
    if (typeof stored[key] === "boolean") continue;
    if (
      Object.prototype.hasOwnProperty.call(patchRecord, key) &&
      typeof patchRecord[key] === "boolean" &&
      patchRecord[key] !== entry.cloudDefault
    ) {
      continue;
    }
    delete result[key];
  }
  return result as Partial<InstanceExperimentalSettings>;
}

export function instanceSettingsService(db: Pick<Db, "select" | "insert" | "update" | "transaction">, options: InstanceSettingsServiceOptions = {}) {
  // Fail closed: a malformed PAPERCLIP_MANAGED_CONFIG throws here (and at
  // boot in index.ts) rather than silently running without the overlay.
  const runtimeEnv = options.runtimeEnv ?? process.env;
  const managedConfig = getManagedInstanceConfig(runtimeEnv);
  const explicitVisible = resolveVisibleExperimentalSettings(runtimeEnv);
  const stagingFallback = !explicitVisible.configured && isCloudStagingInstance(runtimeEnv);
  const hasVisibleExperimentalOverrides = explicitVisible.configured
    ? explicitVisible.keys.size > 0
    : stagingFallback;
  const isVisibleExperimentalSetting = explicitVisible.configured
    ? (key: string) => explicitVisible.keys.has(key)
    : isCloudStagingExperimentalSetting;
  const enforcedManagedConfig = hasVisibleExperimentalOverrides && managedConfig
    ? {
      ...managedConfig,
      features: Object.fromEntries(Object.entries(managedConfig.features)
        .filter(([key, enabled]) => enabled || !isVisibleExperimentalSetting(key))),
    }
    : managedConfig;
  // Same posture for PAPERCLIP_SETTING_DEFAULTS: parsed once, applied per
  // read, never persisted (see applyOperatorGeneralDefaults) — including on
  // the write path, where a full-GET echo of the overlaid value is stripped
  // back to the schema default (see stripOperatorGeneralEchoes).
  const operatorDefaults = getOperatorSettingDefaults(runtimeEnv);

  type StoredSettings = Pick<EverydayRow, "general"> & Partial<LinkSwitches>;
  type StoredExperimental = Pick<EverydayRow, "experimental"> & Partial<LinkSwitches>;

  function toGeneralView(row: StoredSettings): InstanceGeneralSettings {
    return {
      ...applyOperatorGeneralDefaults(normalizeGeneralSettings(row.general), operatorDefaults),
      // Absent => links run; only carry through the kill switch while it is on.
      ...(row.primaryAgentLinksStopped ? { primaryAgentLinksStopped: true } : {}),
    };
  }

  function projectExperimental(row: StoredExperimental): InstanceExperimentalSettingsWithManaged {
    const raw: unknown = row.experimental;
    const stored = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : {};
    const defaults = hasVisibleExperimentalOverrides ? { ...managedConfig?.features, ...stored } : raw;
    const { experimental, managedKeys } = applyManagedExperimentalOverlay(
      {
        ...applyCloudCatalogDefaults(normalizeExperimentalSettings(defaults), defaults, managedConfig),
        // The links guard is its own column, off until an instance admin turns it on. Left out by a read that does not ask for it.
        enablePrimaryAgentLinks: row.primaryAgentLinksEnabled,
      },
      enforcedManagedConfig,
    );
    // Self-hosted responses stay byte-identical: no managedKeys field at all.
    return managedConfig ? { ...experimental, managedKeys } : experimental;
  }

  function toExperimentalView(row: StoredExperimental): InstanceExperimentalSettingsWithManaged {
    const experimental = projectExperimental(row);
    if (!options.runtimeEnv) {
      setResolvedCloudTrialInferenceEnabled(experimental.enableCloudTrialInference === true);
    }
    return experimental;
  }

  function toInstanceSettings(row: EverydayRow & Partial<LinkSwitches>, experimental = toExperimentalView(row)): InstanceSettings {
    return {
      id: row.id,
      defaultEnvironmentId: row.defaultEnvironmentId ?? null,
      general: toGeneralView(row),
      experimental,
      createdAt: new Date(row.createdAt.getTime()),
      updatedAt: new Date(row.updatedAt.getTime()),
    } as InstanceSettings;
  }
  async function getOrCreateRow(runner: InstanceSettingsWriteDb = db, lock = false): Promise<EverydayRow> {
    const query = runner
      .select(EVERYDAY_COLUMNS)
      .from(instanceSettings)
      .where(eq(instanceSettings.singletonKey, DEFAULT_SINGLETON_KEY));
    const existing = await (lock ? query.for("update") : query).then((rows) => rows[0] ?? null);
    if (existing) return existing;

    const now = new Date();
    const [created] = await runner
      .insert(instanceSettings)
      .values({
        singletonKey: DEFAULT_SINGLETON_KEY,
        general: {},
        experimental: {},
        createdAt: now,
        updatedAt: now,
      })
      .onConflictDoUpdate({
        target: [instanceSettings.singletonKey],
        set: {
          updatedAt: now,
        },
      })
      .returning(EVERYDAY_COLUMNS);

    if (created) return created;

    const raced = await runner
      .select(EVERYDAY_COLUMNS)
      .from(instanceSettings)
      .where(eq(instanceSettings.singletonKey, DEFAULT_SINGLETON_KEY))
      .then((rows) => rows[0] ?? null);
    if (raced) return raced;

    throw new Error("Failed to initialize instance settings row");
  }

  /**
   * The two switches of links, asked for where they are needed: the settings page and the links themselves. Never cached.
   * A save that names a switch locks the row with this read, so of saves in the same moment each sees what the one before it wrote.
   */
  async function readLinkSwitches(runner: Pick<Db, "select"> = db, lock = false): Promise<LinkSwitches> {
    const query = runner.select({
      primaryAgentLinksStopped: instanceSettings.primaryAgentLinksStopped, primaryAgentLinksEnabled: instanceSettings.primaryAgentLinksEnabled,
    }).from(instanceSettings).where(eq(instanceSettings.singletonKey, DEFAULT_SINGLETON_KEY));
    const [row] = lock ? await query.for("update") : await query;
    return row ?? { primaryAgentLinksStopped: false, primaryAgentLinksEnabled: false };
  }

  function getCachedRow(runner: InstanceSettingsWriteDb = db) {
    return readThroughInstanceSettings(runner, () => getOrCreateRow(runner), { clone: false });
  }

  return {
    get: async (readOptions?: { withLinkSwitches?: boolean }): Promise<InstanceSettings> =>
      toInstanceSettings({ ...await getCachedRow(), ...(readOptions?.withLinkSwitches ? await readLinkSwitches() : {}) }),

    /** The guard and the kill switch of links between a person's primary agents, as they are now. */
    getLinkSwitches: async (runner: Pick<Db, "select"> = db): Promise<{ enabled: boolean; stopped: boolean }> => {
      const switches = await readLinkSwitches(runner);
      return { enabled: projectExperimental({ experimental: {}, ...switches }).enablePrimaryAgentLinks === true, stopped: switches.primaryAgentLinksStopped };
    },

    /** Uncached, non-creating read for fresh selection and its content fence. */
    getReadOnly: async (): Promise<InstanceSettings | null> => {
      const [row] = await db.select(EVERYDAY_COLUMNS).from(instanceSettings)
        .where(eq(instanceSettings.singletonKey, DEFAULT_SINGLETON_KEY));
      return row ? toInstanceSettings(row) : null;
    },

    update: async (
      patch: PatchInstanceSettings,
      writeOptions?: { db?: InstanceSettingsWriteDb },
    ): Promise<InstanceSettings> => {
      // The write may run inside a caller-supplied transaction so it commits
      // atomically with a sibling write (e.g. clearing the managed-default
      // stamp on the environment row alongside a defaultEnvironmentId
      // change). Reads use the same runner so the row is visible to the tx.
      const save = async (runner: InstanceSettingsWriteDb) => {
      const consumers = Object.hasOwn(patch, "defaultEnvironmentId")
        ? await lockHeldNativeSettingsConsumers(runner as Db) : undefined;
      const current = await getOrCreateRow(runner);
      const now = new Date();
      const [updated] = await runner
        .update(instanceSettings)
        .set({
          ...(Object.prototype.hasOwnProperty.call(patch, "defaultEnvironmentId")
            ? { defaultEnvironmentId: patch.defaultEnvironmentId ?? null }
            : {}),
          updatedAt: now,
        })
        .where(eq(instanceSettings.id, current.id))
        .returning();
      await announceInstanceSettingsChange(runner);
      const settings = toInstanceSettings(updated ?? current);
      if (Object.hasOwn(patch, "defaultEnvironmentId")) {
        await requestHeldNativeConfigurationEndForSettings(runner as Db, settings, consumers);
      }
      return settings;
      };
      // A caller-owned transaction must retry its whole operation, not this
      // nested save. The managed-default writer does so at its outer boundary.
      return writeOptions?.db ? save(writeOptions.db) : retryDeadlockedTransactionOnce(() => db.transaction(save));
    },

    getGeneral: async (
      readOptions?: { db?: InstanceSettingsWriteDb; withLinkSwitches?: boolean },
    ): Promise<InstanceGeneralSettings> => {
      const row = await getCachedRow(readOptions?.db);
      const general = toGeneralView(readOptions?.withLinkSwitches ? { ...row, ...await readLinkSwitches(readOptions.db) } : row);
      lastReadProductName = general.productName ?? null;
      return general;
    },

    getExperimentalReadOnly: async (runner: Pick<Db, "select"> = db): Promise<InstanceExperimentalSettingsWithManaged> => {
      const [row] = await runner.select({ experimental: instanceSettings.experimental }).from(instanceSettings)
        .where(eq(instanceSettings.singletonKey, DEFAULT_SINGLETON_KEY));
      return toExperimentalView(row ?? { experimental: {} });
    },

    getExperimental: async (
      readOptions?: { db?: InstanceSettingsWriteDb; withLinkSwitches?: boolean },
    ): Promise<InstanceExperimentalSettingsWithManaged> => {
      const row = await getCachedRow(readOptions?.db);
      return toExperimentalView(readOptions?.withLinkSwitches ? { ...row, ...await readLinkSwitches(readOptions.db) } : row);
    },

    getChildWorkspaceDecision: async (tx: InstanceSettingsTransaction) => {
      const row = await readChildInstanceSettings(db, () => getOrCreateRow(tx));
      return toExperimentalView(row).enableIsolatedWorkspaces;
    },

    /** The experimental settings if this process still remembers them, else undefined. Asks nothing, so it is safe while locks are held. */
    peekExperimental: (): InstanceExperimentalSettingsWithManaged | undefined => {
      const row = peekInstanceSettings<EverydayRow>(db);
      return row && projectExperimental(row);
    },

    updateGeneral: async (patch: PatchInstanceGeneralSettings,
      audit?: (tx: Db, previous: InstanceGeneralSettings, updated: InstanceSettings) => Promise<void>,
    ): Promise<InstanceSettings> => {
      // Fork: the settings are one object, so a save writes only over the settings that it read. One that another save overtook
      // starts again in a transaction with the row locked, and neither is lost.
      const save = async (runner: InstanceSettingsWriteDb): Promise<InstanceSettings> => {
      const inTransaction = runner !== db;
      const consumers = Object.hasOwn(patch, "executionMode")
        ? await lockHeldNativeSettingsConsumers(runner as Db) : undefined;
      // Every General writer replaces one JSON object, even if it only changes an unrelated field.
      // Read it under the row lock. The first writer's upsert takes the same lock when there was no row.
      const current = await getOrCreateRow(runner, true);
      const storedGeneral = normalizeGeneralSettings(current.general);
      // A full-GET echo carries the overlaid operator value for a field the
      // user never chose; stripping it keeps the overlay strictly read-time,
      // so changing or unsetting the variable later still takes effect.
      const nextGeneral = stripOperatorGeneralEchoes(
        storedGeneral,
        normalizeGeneralSettings({ ...storedGeneral, ...patch,
          // Fork: a save names the companies it changes; the others keep their lists.
          ...(patch.modelAfterRefusal ? { modelAfterRefusal: { ...storedGeneral.modelAfterRefusal, ...patch.modelAfterRefusal } } : {}),
          ...(patch.runSlotsByModel ? { runSlotsByModel: mergeModelSlots(storedGeneral.runSlotsByModel, patch.runSlotsByModel) } : {}),
        }),
        operatorDefaults,
      );
      const switchesBefore = Object.hasOwn(patch, "primaryAgentLinksStopped") ? await readLinkSwitches(runner, true) : null;
      // Raising or removing a model limit can free a place without a run ending.
      const slotsChanged = patch.runSlotsByModel
        && JSON.stringify(storedGeneral.runSlotsByModel ?? {}) !== JSON.stringify(nextGeneral.runSlotsByModel);
      if (slotsChanged) await notifyQueuedRunDispatch(runner);
      const now = new Date();
      // Storage only: keep the last effective change across clears, no-op patches and unrelated saves.
      const runSlotsByModelChangedAt = slotsChanged ? now.getTime() : current.general.runSlotsByModelChangedAt;
      const [updated] = await runner
        .update(instanceSettings)
        .set({
          general: { ...nextGeneral, ...(typeof runSlotsByModelChangedAt === "number" ? { runSlotsByModelChangedAt } : {}) },
          // Written only by a save that names it: no other save, and no older build, touches the kill switch.
          ...(Object.hasOwn(patch, "primaryAgentLinksStopped") ? { primaryAgentLinksStopped: patch.primaryAgentLinksStopped === true } : {}),
          updatedAt: now,
        })
        .where(and(eq(instanceSettings.id, current.id),
          inTransaction ? undefined : sql`${instanceSettings.general} = ${JSON.stringify(current.general)}::jsonb`))
        .returning();
      if (!updated && !inTransaction) return retryDeadlockedTransactionOnce(() => db.transaction(save));
      await announceInstanceSettingsChange(runner);
      // Feedback held while sharing was not allowed resumes once it is, without a new vote. Compared as the effective
      // values the feedback export reads (operator defaults applied), so a change back to the default wakes it too.
      if (toGeneralView({ ...current, general: { ...nextGeneral } }).feedbackDataSharingPreference === "allowed"
        && toGeneralView({ ...current, general: { ...storedGeneral } }).feedbackDataSharingPreference !== "allowed") {
        // As the settings change itself is announced: locally, and to other server processes (the controller).
        publishDatabaseWorkSettled(runner, DELIVERY_QUEUES.feedback);
        if (!is(runner, PgTransaction)) await publishDatabaseWorkHint(runner, DELIVERY_QUEUES.feedback).catch(() => undefined);
      }
      const settings = toInstanceSettings(updated ?? current);
      if (audit) await audit(runner as Db, storedGeneral, settings);
      if (Object.hasOwn(patch, "executionMode")) {
        await requestHeldNativeConfigurationEndForSettings(runner as Db, settings, consumers);
      }
      const linksStopped = patch.primaryAgentLinksStopped === true;
      const linkSwitchHook = primaryAgentLinkSettingsSwitchHook();
      linkSwitch = null;
      if (switchesBefore && switchesBefore.primaryAgentLinksStopped !== linksStopped && linkSwitchHook) {
        await linkSwitchHook(runner as Db, { kind: "kill_switch", on: linksStopped });
        linkSwitch = { kind: "kill_switch", on: linksStopped };
      }
      return settings;
      };
      // Only a real change of the links' kill switch is passed on, after the commit; saving its value again is not.
      let linkSwitch: { kind: "kill_switch"; on: boolean } | null = null;
      // Execution-policy writes commit with held-turn retirement; the links' kill switch with the links' stop history.
      const saved = await retryDeadlockedTransactionOnce(() => db.transaction(save));
      const afterCommit = primaryAgentLinkSettingsAfterCommitHook();
      if (linkSwitch && afterCommit) await afterCommit(db as Db, linkSwitch);
      return saved;
    },

    updateExperimental: async (patch: PatchInstanceExperimentalSettings): Promise<InstanceSettings> => retryDeadlockedTransactionOnce(async () => {
      // Only a real change of the links' guard is passed on, after the commit; saving its value again is not.
      let linkSwitch: { kind: "links_enabled"; on: boolean } | null = null;
      for (const [key, enabled] of Object.entries(managedConfig?.features ?? {})) {
        // Retired always-on keys are ignored on read, so an old client's write must not be rejected.
        if (key === "enablePublicMcp" || key === "enableAwsConnector" || key === "enableGitHubReviewBots") continue;
        if (enabled && patch[key as ManagedExperimentalFeatureKey] === false) {
          throw forbidden(`${key} is enabled by Paperclip Cloud and cannot be disabled on this instance`, {
            code: "settings_operator_managed",
          });
        }
      }
      const current = await getOrCreateRow();
      const currentView = projectExperimental(current);
      const effectivePatch: PatchInstanceExperimentalSettings = { ...patch };
      if (enforcedManagedConfig) {
        for (const [key, managedValue] of Object.entries(enforcedManagedConfig.features) as Array<
          [ManagedExperimentalFeatureKey, boolean]
        >) {
          if (
            Object.prototype.hasOwnProperty.call(effectivePatch, key)
            && effectivePatch[key] === managedValue
          ) {
            delete effectivePatch[key];
          }
        }
      }
      // Build from the raw stored record so enforced managed overlays never
      // overwrite unrelated saved choices. Guarded Cloud flags stay absent from
      // the row unless chosen, so the read-time catalog default keeps applying
      // (see stripCloudCatalogDefaultEchoes).
      const patchedExperimental = applyExperimentalSettingsPatch(
        current.experimental,
        effectivePatch,
        options,
      );
      const nextExperimental: Partial<InstanceExperimentalSettings> = hasVisibleExperimentalOverrides
        ? { ...patchedExperimental }
        : stripCloudCatalogDefaultEchoes(
          current.experimental,
          effectivePatch,
          patchedExperimental,
          managedConfig,
        );
      if (hasVisibleExperimentalOverrides) {
        const stored =
          current.experimental && typeof current.experimental === "object" && !Array.isArray(current.experimental)
            ? (current.experimental as Record<string, unknown>)
            : null;
        for (const key of Object.keys(INSTANCE_FEATURE_CATALOG) as ManagedExperimentalFeatureKey[]) {
          if (typeof stored?.[key] !== "boolean" && !Object.prototype.hasOwnProperty.call(effectivePatch, key)) {
            delete nextExperimental[key];
          }
        }
      }
      // Do not turn this build's opt-in default into an explicit choice on an unrelated save.
      const storedSwitch = (current.experimental as Record<string, unknown> | null)?.enableStalledRunStop;
      if (typeof patch.enableStalledRunStop !== "boolean" && typeof storedSwitch !== "boolean") {
        delete nextExperimental.enableStalledRunStop;
      }
      // The links guard is a column of its own (below), written only by a save that names it.
      delete nextExperimental.enablePrimaryAgentLinks;
      const linksGuard = typeof patch.enablePrimaryAgentLinks === "boolean" ? { primaryAgentLinksEnabled: patch.enablePrimaryAgentLinks } : {};
      const now = new Date();
      const nextView = projectExperimental({ ...current, experimental: { ...nextExperimental } });
      const [updated] = await db.transaction(async tx => {
        const consumers = Object.hasOwn(patch, "enableManagedSandboxOnly") ||
          currentView.enableManagedSandboxOnly !== nextView.enableManagedSandboxOnly
          ? await lockHeldNativeSettingsConsumers(tx as unknown as Db) : undefined;
        await announceInstanceSettingsChange(tx);
        if (patch.enableStatusCards !== undefined) await notifyStatusCardEvaluation(tx);
        await notifyPluginAvailability(tx);
        if (patch.enableMcpTasks !== undefined) await notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpTasks);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpIngressHandoffs);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpClientMirror);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpRevocationIndex, "*");
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpEvents, "*");
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.dotEvents, "*");
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.grokDispatch);
        if (currentView.enableMuse !== nextView.enableMuse || currentView.enableOwnComputer !== nextView.enableOwnComputer || currentView.enableNativeRunner !== nextView.enableNativeRunner) await notifyMuseContactVerification(tx);
        if (patch.enableExternalObjects !== undefined) await notifyExternalObjectRefresh(tx);
        if (patch.enableWorktreeRunExecution !== undefined) await notifyScheduledRetryCancellation(tx);
        if (patch.enableWorktreeRunExecution !== undefined) {
          await notifyRunDispatch(tx);
          await notifyDeferredExecutionEligibility(tx);
          await notifyLiveRunRecovery(tx);
          await notifyLiveResourceRecovery(tx);
          await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
          await notifyExternalAgentSettlement(tx);
          await notifyInstructionCommit(tx);
          await notifyDirectoryCleanup(tx);
          await notifyInstructionCollection(tx);
          await notifyCancelledWorkspacePreservation(tx);
          await notifyExternalConversationSettlement(tx);
          await notifyNativeRecoveryNotices(tx);
          await notifyNativeRunProjection(tx);
          await notifyNativeEnvironmentSettlement(tx);
          await notifyNativeResultCommit(tx);
          await notifyNativeWorkspaceFinalization(tx);
        }
        await notifyToolConnectionHealth(tx, "*");
        const switchesBefore = typeof patch.enablePrimaryAgentLinks === "boolean" ? await readLinkSwitches(tx, true) : null;
        const rows = await tx
          .update(instanceSettings)
          .set({
            experimental: { ...nextExperimental },
            ...linksGuard,
            updatedAt: now,
          })
          .where(eq(instanceSettings.id, current.id))
          .returning();
        const row = rows[0] ?? current;
        const settings = toInstanceSettings(row, projectExperimental(row));
        const linkSwitchHook = primaryAgentLinkSettingsSwitchHook();
        linkSwitch = null;
        if (switchesBefore && linkSwitchHook
          && (projectExperimental({ ...current, ...switchesBefore }).enablePrimaryAgentLinks === true) !== (settings.experimental.enablePrimaryAgentLinks === true)) {
          linkSwitch = { kind: "links_enabled", on: settings.experimental.enablePrimaryAgentLinks === true };
          await linkSwitchHook(tx as unknown as Db, linkSwitch);
        }
        if (Object.hasOwn(patch, "enableManagedSandboxOnly") ||
          currentView.enableManagedSandboxOnly !== settings.experimental.enableManagedSandboxOnly) {
          await requestHeldNativeConfigurationEndForSettings(tx as unknown as Db, settings, consumers);
        }
        return rows;
      });
      const afterCommit = primaryAgentLinkSettingsAfterCommitHook();
      if (linkSwitch && afterCommit) await afterCommit(db as Db, linkSwitch);
      return toInstanceSettings(updated ?? current);
    }),

    listCompanyIds: async (): Promise<string[]> => {
      const read = () => db
        .select({ id: companies.id })
        .from(companies)
        .then((rows) => rows.map((row) => row.id));
      return isDatabaseTransaction(db) ? read() : retryIdempotentDatabaseOperation(read);
    },
  };
}

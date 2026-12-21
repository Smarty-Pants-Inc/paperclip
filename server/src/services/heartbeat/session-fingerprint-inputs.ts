import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
import { aiRoutingHarness, aiRoutingModel, type AiProviderRouting } from "@paperclipai/shared";
import { isOpenRouterUrl } from "@paperclipai/shared/openrouter-attribution";
import { PI_SESSION_THINKING_LEVELS } from "../native-runtime/native-session-resume.js";
import { isUnchosenPiTaskLevel, PaperclipRunnerProviderProfileError, piRpcThinking, PI_TASK_LEVEL_KEYS } from "../native-runtime/provider-profile.js";
import {
  isPaperclipRunnerProvider,
  PAPERCLIP_RUNNER_PERMISSION_CAPABILITIES,
} from "@paperclipai/adapter-utils";

export type SessionFingerprintClassification =
  | { kind: "kept"; reason: string }
  | { kind: "excluded"; reason: string };

const kept = (reason: string): SessionFingerprintClassification => ({ kind: "kept", reason });
const excluded = (reason: string): SessionFingerprintClassification => ({ kind: "excluded", reason });

const LIVE_AGENT_IDENTITY =
  "Agent tools read this from the agent row at call time; the thread holds no frozen copy, and the native execution input does not carry it.";
const NATIVE_LIFECYCLE =
  "Becomes part of session.lifecyclePolicy. The native session digest compares that policy before a follow-up turn attaches to its warm Runner, so a change needs a new session.";

const PI_REATTACH =
  "Not for a Pi session: there it only re-attaches the saved session through a new Runner (PI_REATTACH_ENVIRONMENT_CONFIG_KEYS).";

export const AGENT_REVISION_FIELD_SESSION_INPUTS = {
  adapterType: kept("Hashed as adapter.adapterType."),
  adapterConfig: kept("Hashed by content as adapterConfig."),
  runtimeConfig: kept("Hashed by content as agentRuntimeConfig."),
  defaultEnvironmentId: kept("Resolves to environment.selectedEnvironmentId, which is hashed."),
  name: excluded(LIVE_AGENT_IDENTITY),
  role: excluded(`${LIVE_AGENT_IDENTITY} Permission checks also read it per request.`),
  title: excluded(LIVE_AGENT_IDENTITY),
  capabilities: excluded(LIVE_AGENT_IDENTITY),
  reportsTo: excluded(LIVE_AGENT_IDENTITY),
  icon: excluded("Board display only."),
  appearance: excluded("Board display only."),
  budgetMonthlyCents: excluded("Budget admission runs before a run starts; it is not run input."),
  metadata: excluded("No run preparation or native execution path reads agent metadata."),
} as const satisfies Record<string, SessionFingerprintClassification>;

export const PAPERCLIP_RUNNER_ADAPTER_CONFIG_SESSION_INPUTS = {
  provider: kept("Selects the harness."),
  model: kept("Selects the model; excluded from admitted native Pi session compatibility, not live process identity."),
  acpxAgent: kept("Selects the ACP agent."),
  acpxSessionMode: kept("Cursor session mode."),
  codexPermissionMode: kept("Codex approval policy, when Codex is the provider; dropped for another provider."),
  opencodePermissionMode: kept("OpenCode tool permissions, when OpenCode is the provider; dropped for another provider."),
  acpxPermissionMode: kept("ACP tool permissions, when ACPX is the provider; dropped for another provider."),
  search: kept("Codex web search, when Codex is the provider; dropped for another provider."),
  lifecycleMode: kept(`${NATIVE_LIFECYCLE} An explicit switch to warm also deliberately starts a new session.`),
  idleTimeoutMs: kept(NATIVE_LIFECYCLE),
  managedProfileId: kept("Managed agent profile."),
  managedAgentsRetentionAcknowledged: kept("Managed agent retention terms."),
  maxSessionListCostUsd: kept("Managed agent spend ceiling."),
  agentCoreProfileId: kept("AgentCore profile."),
  agentCoreRetentionAcknowledged: kept("AgentCore retention terms."),
  maxEstimatedSessionCostUsd: kept("AgentCore spend ceiling."),
  maxIterations: kept("AgentCore invocation limit."),
  maxOutputTokens: kept("AgentCore invocation limit."),
  timeoutSeconds: kept("AgentCore invocation limit."),
  repoUrl: kept("Cursor Cloud repository."),
  repoRef: kept("Cursor Cloud repository ref."),
  prUrl: kept("Cursor Cloud pull request."),
  cloudEnvName: kept("Cursor Cloud environment."),
  workOnCurrentBranch: kept("Cursor Cloud branch policy."),
  autoCreatePR: kept("Cursor Cloud pull request policy."),
  skipReviewerRequest: kept("Cursor Cloud review policy."),
  cwd: kept("Workspace location."),
  instructionsFilePath: kept("Instructions; replaced by a content hash for managed bundles."),
  env: kept("Process environment and secret bindings."),
  workspaceStrategy: kept("Workspace strategy."),
  workspaceRuntime: kept("Workspace runtime services."),
  sessionContinuity: excluded("Controls session reuse and next-turn framing, not retained session compatibility."),
  timeoutSec: excluded("Whole-turn time limit; the executor receives it apart from the native execution input."),
  graceSec: excluded("Legacy child-process kill grace; the native runner path never reads it."),
} as const satisfies Record<string, SessionFingerprintClassification>;

export const ENVIRONMENT_CONFIG_SESSION_INPUTS = {
  provider: kept("Sandbox provider."),
  image: kept("Sandbox image."),
  pluginKey: kept("Environment plugin."),
  driverKey: kept("Environment plugin driver."),
  driverConfig: kept("Plugin-owned driver configuration; every key under it is kept."),
  runnerLifecycleMode: kept(`${NATIVE_LIFECYCLE} An explicit switch to warm also deliberately starts a new session. ${PI_REATTACH}`),
  runnerIdleTimeoutMs: kept(`${NATIVE_LIFECYCLE} ${PI_REATTACH}`),
  reuseLease: kept(`Decides whether a remote sandbox run defaults to warm. ${NATIVE_LIFECYCLE} ${PI_REATTACH}`),
  useHostAuth: kept("SSH authentication."),
  tailscaleConnectionId: kept("SSH network path."),
  tailscaleDeviceId: kept("SSH target machine."),
  network: kept("SSH network path."),
  tailscaleAuthKey: kept("SSH network credential."),
  tailscaleAuthKeySecretRef: kept("SSH network credential."),
  host: kept("SSH target machine."),
  port: kept("SSH target machine."),
  username: kept("SSH account."),
  remoteWorkspacePath: kept("SSH workspace location."),
  privateKey: kept("SSH credential."),
  privateKeySecretRef: kept("SSH credential."),
  knownHosts: kept("SSH host identity."),
  strictHostKeyChecking: kept("SSH host identity policy."),
  archiveOnRelease: excluded("What happens to a released sandbox; lease reuse decisions already ignore it."),
  streamRunLogs: excluded("Host log streaming during a run."),
  timeoutMs: excluded("Sandbox provider RPC timeout."),
  // An operator tuning the sandbox pool rotated every conversation on the environment.
  spares: excluded("Warm spare sandboxes kept ready for new runs; none of them holds this conversation."),
  spareCreateCapPerHour: excluded("Rate limit on creating spare sandboxes."),
  skipFreshCreateHydration: excluded("How a freshly created sandbox is prepared; the run's workspace is restored either way."),
  ttlSeconds: excluded("How long the provider keeps an idle sandbox; a resumed session does not depend on it."),
  apiKey: excluded("Reference to the sandbox provider's API credential, not run behavior."),
  from: kept(`Sandbox source the box is created from. ${PI_REATTACH}`),
} as const satisfies Record<string, SessionFingerprintClassification>;

export const AGENT_RUNTIME_CONFIG_SESSION_INPUTS = {
  aiConnection: kept("Provider account and credentials."),
  heartbeat: excluded("Wake scheduling, concurrency, daily caps, and max-turn continuation; none of it reaches the thread or the native execution input."),
} as const satisfies Record<string, SessionFingerprintClassification>;

export const SELECTED_ENVIRONMENT_SESSION_INPUTS = {
  id: kept("A different environment is a different machine."),
  driver: kept("Execution driver."),
  config: kept("Hashed by key, as classified in ENVIRONMENT_CONFIG_SESSION_INPUTS."),
  configRevisionAt: excluded(
    "The row's update time. It moves on status, name, and description changes; the config is hashed by content.",
  ),
} as const satisfies Record<string, SessionFingerprintClassification>;

export const ENVIRONMENT_SELECTION_SESSION_INPUTS = {
  selectedEnvironmentId: kept("A different environment is a different machine."),
  selectedEnvironment: kept("Hashed by field, as classified in SELECTED_ENVIRONMENT_SESSION_INPUTS."),
  executionPolicy: kept("Execution policy."),
  selectionSource: excluded("Records how the environment was chosen; nothing reads it to run."),
} as const satisfies Record<string, SessionFingerprintClassification>;

function excludedKeys(table: Record<string, SessionFingerprintClassification>): Set<string> {
  return new Set(Object.entries(table).filter(([, value]) => value.kind === "excluded").map(([key]) => key));
}

const RUNNER_EXCLUDED_KEYS = excludedKeys(PAPERCLIP_RUNNER_ADAPTER_CONFIG_SESSION_INPUTS);
const ENVIRONMENT_CONFIG_EXCLUDED_KEYS = excludedKeys(ENVIRONMENT_CONFIG_SESSION_INPUTS);
const RUNTIME_CONFIG_EXCLUDED_KEYS = excludedKeys(AGENT_RUNTIME_CONFIG_SESSION_INPUTS);
const SELECTED_ENVIRONMENT_EXCLUDED_KEYS = excludedKeys(SELECTED_ENVIRONMENT_SESSION_INPUTS);
const ENVIRONMENT_SELECTION_EXCLUDED_KEYS = excludedKeys(ENVIRONMENT_SELECTION_SESSION_INPUTS);
const CODEX_ONLY_KEYS = ["search"] as const;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function omitKeys(value: Record<string, unknown>, keys: Iterable<string>): Record<string, unknown> {
  const result = { ...value };
  for (const key of keys) delete result[key];
  return result;
}

// The gateway may offer a task model outside its saved hints. List membership
// is a property of the agent's selection, never of that turn's override.
export function sessionRoutingCatalog(config: Record<string, unknown>, selectedModel: unknown) {
  const routing = config.managedAiRouting;
  if (!isRecord(routing) || typeof selectedModel !== "string" || !selectedModel) return null;
  const { models, ...withoutModels } = routing;
  if (!Array.isArray(models)) return null;
  const harness = aiRoutingHarness("paperclip_runner", config.provider, config.acpxAgent);
  const listed = models.length === 0 || models.some((entry) =>
    isRecord(entry) && typeof entry.id === "string"
      && aiRoutingModel(routing as unknown as AiProviderRouting, harness, entry.id) === selectedModel);
  return { models, withoutModels, listed };
}

export function paperclipRunnerSessionAdapterConfig(config: Record<string, unknown>): Record<string, unknown> {
  const result = omitKeys(config, RUNNER_EXCLUDED_KEYS);
  const provider = config.provider ?? "codex";
  if (!isPaperclipRunnerProvider(provider)) return result;
  const active = PAPERCLIP_RUNNER_PERMISSION_CAPABILITIES[provider];
  const activeKey = active.configurable ? active.configKey : null;
  const inactivePermissionKeys = Object.values(PAPERCLIP_RUNNER_PERMISSION_CAPABILITIES)
    .flatMap(capability => capability.configurable ? [capability.configKey] : [])
    .filter(key => key !== activeKey);
  return omitKeys(result, [...inactivePermissionKeys, ...(provider === "codex" ? [] : CODEX_ONLY_KEYS)]);
}

function hasLegalPiLevels(config: Record<string, unknown>) {
  try {
    piRpcThinking(config);
    return true;
  } catch (error) {
    if (error instanceof PaperclipRunnerProviderProfileError && error.code === "pi_thinking_level_invalid") return false;
    throw error;
  }
}

function readPiOverrideConfig(overrides: unknown): Record<string, unknown> | null {
  if (overrides == null) return {};
  if (!isRecord(overrides)) return null;
  return overrides.adapterConfig == null ? {} : isRecord(overrides.adapterConfig) ? overrides.adapterConfig : null;
}

function withPiTaskConfig(overrides: unknown, config: Record<string, unknown>) {
  const original = isRecord(overrides) ? overrides : { useProjectWorkspace: null };
  const hasConfig = Object.keys(config).length > 0;
  // Mirror the parsed override shape. False and any other non-selection key remain binding.
  if (!hasConfig && Object.entries(original).every(([key, value]) =>
    key === "adapterConfig" || (key === "useProjectWorkspace" && value === null))) return null;
  return { ...original, adapterConfig: hasConfig ? config : null };
}

export function isQualifiedPiSessionModel(value: unknown): value is string {
  // Same provider/model shape as Pi admission, including namespaced model IDs.
  return typeof value === "string" && /^[^/\s]+\/\S+$/.test(value);
}

function hasPiModelSelection(adapterConfig: Record<string, unknown>, overrides: Record<string, unknown>): boolean {
  return isQualifiedPiSessionModel(adapterConfig.model)
    && (!Object.hasOwn(overrides, "model") || isQualifiedPiSessionModel(overrides.model));
}

export function canSwitchPiSessionModel(adapterConfig: Record<string, unknown>, issueOverrides: unknown): boolean {
  const overrides = readPiOverrideConfig(issueOverrides);
  return overrides !== null && hasPiModelSelection(adapterConfig, overrides)
    && hasLegalPiLevels(adapterConfig) && hasLegalPiLevels(overrides);
}

/** Before the choice, the parser omitted its fields. The next parser included them even when unset. */
export type PriorPiAccount = "original" | "parsed";

export function withoutPiGateway(config: Record<string, unknown>) {
  const route = config.managedAiRouting;
  if (!isRecord(config.managedAiConnection) || config.managedAiConnection.mode !== "shared" ||
      !isRecord(route) || route.kind !== "gateway" || !isRecord(config.env)) {
    return config;
  }
  // Only the values projected by managedProviderRouting for Pi. The agent's own
  // binding stays in agentRuntimeConfig; launch and warm process identity are unchanged.
  const keys = ["PAPERCLIP_AI_PROVIDER_URL", "PAPERCLIP_AI_PROVIDER_KEY", "PAPERCLIP_AI_PROVIDER_PROTOCOL", "PAPERCLIP_AI_PROVIDER_AUTH"];
  if (typeof route.baseUrl === "string" && isOpenRouterUrl(route.baseUrl)) keys.push("PAPERCLIP_AI_PROVIDER_HEADERS");
  // A list the catalog check did not omit is still binding, even on a managed gateway.
  return { ...omitKeys(config, ["managedAiConnection", "managedAiRouting"]), env: omitKeys(config.env, keys),
    ...(Array.isArray(route.models) ? { managedAiRouting: { models: route.models } } : {}) };
}

/** Pi applies model and level when opening the saved session in a new process. */
export function sessionPiTurnSettings(adapterConfig: Record<string, unknown>, issueOverrides: unknown, retainModel = false,
  priorAccount?: PriorPiAccount) {
  const overrides = readPiOverrideConfig(issueOverrides);
  if (!overrides || !hasLegalPiLevels(adapterConfig) || !hasLegalPiLevels(overrides)) {
    return { adapterConfig, issueOverrides };
  }
  const projectModel = !retainModel && hasPiModelSelection(adapterConfig, overrides);
  const keys = projectModel ? ["model", ...PI_TASK_LEVEL_KEYS] : PI_TASK_LEVEL_KEYS;
  // The parsed connection choice includes its actor and a validity flag, even on reset.
  // Compare the account at the credential gate. Keep every other override, including false.
  const task = isRecord(issueOverrides) && issueOverrides.aiConnectionInvalid === false
    ? priorAccount === "parsed"
      ? { ...issueOverrides, aiConnection: null, personPick: null }
      : omitKeys(issueOverrides, ["aiConnection", "aiConnectionInvalid", "personPick"])
    : issueOverrides;
  return {
    adapterConfig: omitKeys(adapterConfig, keys),
    issueOverrides: (task !== issueOverrides || projectModel || keys.some(key => Object.hasOwn(overrides, key)))
      ? withPiTaskConfig(task, omitKeys(overrides, keys)) : issueOverrides,
  };
}

/** Replay only legal historical level shapes; the caller verifies the full hash. */
export function* previousPiSessionLevelInputs(adapterConfig: Record<string, unknown>, issueOverrides: unknown, agentConfig: Record<string, unknown>) {
  const overrides = readPiOverrideConfig(issueOverrides);
  if (!overrides || !hasLegalPiLevels(adapterConfig) || !hasLegalPiLevels(overrides) || !hasLegalPiLevels(agentConfig)) return;
  const taskLevel = overrides.piRpcThinkingLevel;
  if (taskLevel !== undefined && taskLevel !== adapterConfig.piRpcThinkingLevel) return;
  // Keep the existing canonical replay strict. In particular, do not combine a
  // newly recognized raw task alias with a guessed second task key.
  if ([adapterConfig, overrides, agentConfig].every(config => PI_TASK_LEVEL_KEYS.every(key =>
    config[key] === undefined || PI_SESSION_THINKING_LEVELS.some(level => level === config[key])))) {
    const defaultLevel = taskLevel === undefined ? adapterConfig.piRpcThinkingLevel : agentConfig.piRpcThinkingLevel;
    const config = omitKeys(adapterConfig, ["piRpcThinkingLevel"]);
    const taskConfig = omitKeys(overrides, ["piRpcThinkingLevel"]);
    const withLevel = (base: Record<string, unknown>, level: unknown) => level === undefined ? base : { ...base, piRpcThinkingLevel: level };
    yield { adapterConfig: withLevel(config, defaultLevel), issueOverrides: withPiTaskConfig(issueOverrides, taskConfig) };
    if (taskLevel === undefined) yield { adapterConfig: config, issueOverrides };
    for (const level of PI_SESSION_THINKING_LEVELS) {
      yield { adapterConfig: withLevel(config, level), issueOverrides: withPiTaskConfig(issueOverrides, withLevel(taskConfig, level)) };
      if (taskLevel === undefined) yield { adapterConfig: withLevel(config, level), issueOverrides };
    }
  }

  // The old fingerprint saw the workspace merge, not the native provider projection.
  // Agent creation can retain one submitted alias alongside its resolved canonical copy.
  const inheritedKeys = PI_TASK_LEVEL_KEYS.filter(key => agentConfig[key] !== undefined);
  const inherited = Object.fromEntries(inheritedKeys.map(key => [key, agentConfig[key]]));
  const inheritedAlias = inheritedKeys.find(key => key !== "piRpcThinkingLevel");
  const taskKeys = PI_TASK_LEVEL_KEYS.filter(key => overrides[key] !== undefined);
  if (taskKeys.length > 1) return;
  const merged = { ...inherited, ...overrides };
  if (PI_TASK_LEVEL_KEYS.some(key => merged[key] !== adapterConfig[key])) return;

  const base = omitKeys(adapterConfig, PI_TASK_LEVEL_KEYS);
  const task = omitKeys(overrides, PI_TASK_LEVEL_KEYS);
  const replayTask = (levels: Record<string, unknown>) => ({
    adapterConfig: { ...base, ...inherited, ...levels },
    issueOverrides: withPiTaskConfig(issueOverrides, { ...task, ...levels }),
  });
  // The composer writes a canonical choice or no level (Default). In either
  // case, overlay these four historical task shapes on the same saved hire.
  if (!taskKeys.length || PI_SESSION_THINKING_LEVELS.some(level => level === taskLevel)) {
    yield replayTask({ effort: "auto", piRpcThinkingLevel: "low" });
    yield replayTask({ effort: "none", piRpcThinkingLevel: "off" });
    yield replayTask({ effort: " " });
    yield replayTask({ piRpcThinkingLevel: "none" });
  }

  if (inheritedKeys.length > 1 && !(inheritedKeys.length === 2 && inheritedAlias &&
      !isUnchosenPiTaskLevel(inherited[inheritedAlias]) &&
      inherited.piRpcThinkingLevel === piRpcThinking({ [inheritedAlias]: inherited[inheritedAlias] }))) return;

  const noTaskLevel = withPiTaskConfig(issueOverrides, task);
  yield { adapterConfig: { ...base, ...inherited }, issueOverrides: noTaskLevel };
  if (!taskKeys.length) yield { adapterConfig: base, issueOverrides: noTaskLevel };
  // Replay finite persisted spellings, not arbitrary whitespace that the provider can also read.
  const historicalLevels = [...PI_SESSION_THINKING_LEVELS, "none", "auto", null, ""];
  for (const key of PI_TASK_LEVEL_KEYS) {
    for (const level of historicalLevels) {
      const choice = { [key]: level };
      yield replayTask(choice);
      if (!taskKeys.length) {
        yield { adapterConfig: { ...base, ...choice }, issueOverrides: noTaskLevel };
        if (key !== "piRpcThinkingLevel" && !isUnchosenPiTaskLevel(level)) {
          yield { adapterConfig: { ...base, ...choice, piRpcThinkingLevel: piRpcThinking(choice) }, issueOverrides: noTaskLevel };
        }
      }
    }
  }
}

/** Replay both previous writer shapes; the caller must match the entire saved fingerprint. */
export function* previousPiSessionInputs(
  adapterConfig: Record<string, unknown>,
  issueOverrides: unknown,
  agentConfig: Record<string, unknown>,
  configuredModel: string | null,
) {
  const variants = [];
  if (!configuredModel || configuredModel === adapterConfig.model) variants.push({ adapterConfig, issueOverrides });
  const overrides = readPiOverrideConfig(issueOverrides);
  if (overrides && isQualifiedPiSessionModel(configuredModel) && canSwitchPiSessionModel(adapterConfig, issueOverrides)) {
    const inherited = omitKeys(overrides, ["model"]);
    for (const taskConfig of [inherited, { ...inherited, model: configuredModel }]) {
      variants.push({ adapterConfig: { ...adapterConfig, model: configuredModel }, issueOverrides: withPiTaskConfig(issueOverrides, taskConfig) });
    }
  }
  for (const variant of variants) {
    // The level redo already omitted levels. Earlier writers kept both settings.
    yield sessionPiTurnSettings(variant.adapterConfig, variant.issueOverrides, true);
    yield variant;
    yield* previousPiSessionLevelInputs(variant.adapterConfig, variant.issueOverrides, agentConfig);
  }
}

/** Classify saved live inputs without changing next-run session compatibility. */
export function heldNativeAgentConfigurationInputs(agent: Record<string, unknown>): Record<string, unknown> {
  const inputs = Object.fromEntries(Object.entries(AGENT_REVISION_FIELD_SESSION_INPUTS)
    .filter(([, classification]) => classification.kind === "kept").map(([key]) => [key, agent[key]]));
  if (agent.adapterType === "paperclip_runner" && isRecord(inputs.adapterConfig)) {
    inputs.adapterConfig = paperclipRunnerSessionAdapterConfig(normalizePaperclipRunnerAdapterConfig("paperclip_runner", inputs.adapterConfig));
  }
  inputs.runtimeConfig = sessionAgentRuntimeConfig(inputs.runtimeConfig);
  return inputs;
}

export function sessionAgentRuntimeConfig(runtimeConfig: unknown): unknown {
  return isRecord(runtimeConfig) ? omitKeys(runtimeConfig, RUNTIME_CONFIG_EXCLUDED_KEYS) : runtimeConfig;
}

/**
 * Environment keys that only decide how a Pi session's Runner lives on the same
 * machine: warm or per turn, its idle window, and whether the sandbox lease is
 * reused. None of them reaches the Pi conversation. A change makes the next turn
 * re-attach the saved session through a new Runner process instead of the warm
 * one: the native session digest still compares session.lifecyclePolicy, so the
 * old warm process is never reused under another policy (remote warm recovery
 * closes it and restores the session; a local warm entry is retired and the
 * session resumes from its checkpoint). The environment id stays hashed: a move
 * to another environment is another machine and still starts a fresh session.
 */
export const PI_REATTACH_ENVIRONMENT_CONFIG_KEYS = ["runnerLifecycleMode", "runnerIdleTimeoutMs", "reuseLease", "from"] as const;

/**
 * Environment config keys that sessions saved before the pool-key exclusion still hashed: the sandbox pool keys now excluded, and
 * `from`, which a Pi session now re-attaches across. A saved session matches one more compatible candidate built
 * with these keys put back, so this change itself does not start new sessions.
 */
export const ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION =
  ["spares", "spareCreateCapPerHour", "skipFreshCreateHydration", "ttlSeconds", "apiKey", "from"] as const;

export function sessionEnvironment(environment: unknown, options: {
  piReattach?: boolean;
  /** Compatibility candidates only: config keys to hash as an older saved session did. */
  retainConfigKeys?: readonly string[];
} = {}): unknown {
  if (!isRecord(environment)) return environment;
  const result = omitKeys(environment, ENVIRONMENT_SELECTION_EXCLUDED_KEYS);
  if (!isRecord(result.selectedEnvironment)) return result;
  const selected = omitKeys(result.selectedEnvironment, SELECTED_ENVIRONMENT_EXCLUDED_KEYS);
  if (isRecord(selected.config)) {
    const retained = new Set(options.retainConfigKeys ?? []);
    const omitted = [...ENVIRONMENT_CONFIG_EXCLUDED_KEYS, ...(options.piReattach ? PI_REATTACH_ENVIRONMENT_CONFIG_KEYS : [])];
    selected.config = omitKeys(selected.config, omitted.filter(key => !retained.has(key)));
  }
  return { ...result, selectedEnvironment: selected };
}

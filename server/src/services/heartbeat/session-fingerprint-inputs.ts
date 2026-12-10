import { normalizePaperclipRunnerAdapterConfig } from "@paperclipai/adapter-utils/server-utils";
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
  model: kept("Selects the model."),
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
  runnerLifecycleMode: kept(`${NATIVE_LIFECYCLE} An explicit switch to warm also deliberately starts a new session.`),
  runnerIdleTimeoutMs: kept(NATIVE_LIFECYCLE),
  reuseLease: kept(`Decides whether a remote sandbox run defaults to warm. ${NATIVE_LIFECYCLE}`),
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
  // Mirror the parsed override shape. False and any other non-level key remain binding.
  if (!hasConfig && Object.entries(original).every(([key, value]) =>
    key === "adapterConfig" || (key === "useProjectWorkspace" && value === null))) return null;
  return { ...original, adapterConfig: hasConfig ? config : null };
}

/** The Pi driver applies the level when a new process opens the saved session.
 * The level does not identify the conversation; process reuse still compares it. */
export function sessionPiTurnSettings(adapterConfig: Record<string, unknown>, issueOverrides: unknown) {
  const overrideConfig = readPiOverrideConfig(issueOverrides);
  if (!overrideConfig || !hasLegalPiLevels(adapterConfig) || !hasLegalPiLevels(overrideConfig)) {
    return { adapterConfig, issueOverrides };
  }
  return {
    adapterConfig: omitKeys(adapterConfig, PI_TASK_LEVEL_KEYS),
    issueOverrides: PI_TASK_LEVEL_KEYS.some(key => Object.hasOwn(overrideConfig, key))
      ? withPiTaskConfig(issueOverrides, omitKeys(overrideConfig, PI_TASK_LEVEL_KEYS)) : issueOverrides,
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
  // After the composer writes one canonical task level, replay only the documented raw tuples.
  if (PI_SESSION_THINKING_LEVELS.some(level => level === taskLevel)) {
    if (inheritedKeys.length === 1 && PI_SESSION_THINKING_LEVELS.some(level => level === inherited.piRpcThinkingLevel)) {
      yield replayTask({ effort: "auto", piRpcThinkingLevel: "low" });
      yield replayTask({ effort: "none", piRpcThinkingLevel: "off" });
      yield replayTask({ effort: " " });
    } else if (inheritedKeys.length === 2 && inherited.piRpcThinkingLevel === "off" && inherited.effort === null) {
      yield replayTask({ piRpcThinkingLevel: "none" });
    }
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

export function sessionEnvironment(environment: unknown): unknown {
  if (!isRecord(environment)) return environment;
  const result = omitKeys(environment, ENVIRONMENT_SELECTION_EXCLUDED_KEYS);
  if (!isRecord(result.selectedEnvironment)) return result;
  const selected = omitKeys(result.selectedEnvironment, SELECTED_ENVIRONMENT_EXCLUDED_KEYS);
  if (isRecord(selected.config)) selected.config = omitKeys(selected.config, ENVIRONMENT_CONFIG_EXCLUDED_KEYS);
  return { ...result, selectedEnvironment: selected };
}

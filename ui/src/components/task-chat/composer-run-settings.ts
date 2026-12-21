import { codexLocalReasoningEffortsForModel, isCodexLocalFastModeSupported, isCodexLocalKnownModel } from "@paperclipai/adapter-codex-local";
import { claudeLocalReasoningEffortsForModel } from "@paperclipai/adapter-claude-local";
import { PAPERCLIP_RUNNER_DEFAULT_ACPX_GROK_MODEL, resolvePaperclipRunnerModel } from "@paperclipai/adapter-utils";
import { DEFAULT_GROK_LOCAL_MODEL, grokLocalReasoningEffortsForModel } from "@paperclipai/adapter-grok-local";
import { DEFAULT_KIMI_LOCAL_MODEL, modelSupportsEffort, KIMI_SUPPORTED_EFFORTS } from "@paperclipai/adapter-kimi-local";
import { aiConnectionBindingSchema, aiRuntimeConnectionBindingSchema, agentHarnessType, type Agent, type IssueAssigneeAdapterOverrides } from "@paperclipai/shared";

export interface ComposerRunSettings {
  model: string | null;
  effort: string | null;
  fast: boolean;
  aiConnection?: IssueAssigneeAdapterOverrides["aiConnection"] | null;
}

export const DEFAULT_COMPOSER_RUN_SETTINGS: ComposerRunSettings = { model: null, effort: null, fast: false };
export const piModelName = (id: string) => id.replace(/^paperclip\//, "");
export const EFFORT_LABELS: Record<string, string> = {
  off: "Off", minimal: "Minimal", low: "Low", medium: "Medium", high: "High",
  xhigh: "Extra High", max: "Max", ultra: "Ultra",
};

const MODEL_ADAPTERS = new Set([
  "claude_local", "codex_local", "opencode_local", "pi_local", "kimi_local",
  "gemini_local", "cursor", "cursor_cloud", "grok_local", "hermes_local", "paperclip_runner",
]);

export function supportsComposerModel(agent: Agent | undefined): boolean {
  return Boolean(agent && MODEL_ADAPTERS.has(agent.adapterType)
    && !(agent.adapterType === "paperclip_runner" && agent.adapterConfig.provider === "muse"));
}

/** Resolve visible defaults; host environment and a local CLI's own config are unknown. */
export function composerDefaultModel(agent: Agent | undefined): string {
  if (!agent) return "";
  const config = agent.adapterConfig;
  const configured = typeof config.model === "string" ? config.model.trim() : "";
  if (configured) return configured;
  if (agent.adapterType === "claude_local") {
    const env = config.env && typeof config.env === "object" && !Array.isArray(config.env)
      ? config.env as Record<string, unknown> : {};
    // The server merges host env too, which may select a different model or
    // Bedrock/Vertex. Without an explicit agent setting, the default is unknown.
    return typeof env.ANTHROPIC_MODEL === "string" ? env.ANTHROPIC_MODEL.trim() : "";
  }
  if (agent.adapterType === "grok_local") return DEFAULT_GROK_LOCAL_MODEL;
  if (agent.adapterType === "kimi_local") return DEFAULT_KIMI_LOCAL_MODEL;
  if (agent.adapterType === "paperclip_runner") {
    const provider = composerCatalogProvider(agent);
    if (provider === "codex" || provider === "opencode") return resolvePaperclipRunnerModel(provider, config.model);
    if (provider === "acpx" && config.acpxAgent === "grok") return PAPERCLIP_RUNNER_DEFAULT_ACPX_GROK_MODEL;
    if (provider === "acpx" && (!config.acpxAgent || config.acpxAgent === "claude")) return resolvePaperclipRunnerModel(provider, config.model);
    if (provider === "acpx") return "";
  }
  return "";
}

export function composerCatalogProvider(agent: Agent | undefined): string | undefined {
  if (!agent) return undefined;
  if (agent.adapterType === "paperclip_runner") return String(agent.adapterConfig.provider ?? "codex");
  if (agent.adapterType !== "opencode_local") return undefined;
  const binding = aiConnectionBindingSchema.safeParse(agent.runtimeConfig?.aiConnection).data;
  const configuredModel = agent.adapterConfig.model;
  return binding?.provider === "openrouter" || typeof configuredModel === "string" && configuredModel.startsWith("openrouter/")
    ? "openrouter" : undefined;
}

/** `piLevels`: the pinned pack's levels per Pi chat model; null when the server lists no pinned catalog;
 * undefined while discovery has not answered. */
export function composerEfforts(agent: Agent | undefined, model: string, catalogIds: readonly string[],
  piLevels?: ReadonlyMap<string, readonly string[]> | null): readonly string[] {
  if (!agent) return [];
  const effectiveModel = model.trim() || (agent.adapterType === "grok_local" ? DEFAULT_GROK_LOCAL_MODEL
    : agent.adapterType === "kimi_local" ? DEFAULT_KIMI_LOCAL_MODEL : "");
  if (!effectiveModel) return [];
  // Pi RPC offers a listed model's pack levels. Only a confirmed absent catalog offers every level (startup admits
  // the exact requested one); unknown levels, or a model the catalog does not list, offer none.
  if (composerCatalogProvider(agent) === "pi_rpc") {
    // A bare chat model takes the saved model's provider, as the server qualifies it.
    const saved = typeof agent.adapterConfig.model === "string" ? agent.adapterConfig.model : "";
    const qualified = /[\s/]/.test(effectiveModel) || !/^[^/\s]+\/\S+$/.test(saved) ? effectiveModel : `${saved.slice(0, saved.indexOf("/"))}/${effectiveModel}`;
    // The pinned catalog governs only managed (paperclip/) models.
    if (piLevels === null || (piLevels && !qualified.startsWith("paperclip/"))) return ["off", "minimal", "low", "medium", "high", "xhigh", "max"];
    return piLevels?.get(qualified) ?? [];
  }
  const pool = aiRuntimeConnectionBindingSchema.safeParse(agent.runtimeConfig?.aiConnection).data?.mode === "router";
  if (pool && agent.adapterType === "paperclip_runner") return isCodexLocalKnownModel(effectiveModel) ? codexLocalReasoningEffortsForModel(effectiveModel) : /^claude-/.test(effectiveModel) ? claudeLocalReasoningEffortsForModel(effectiveModel) : [];
  if (agent.adapterType === "codex_local" || (agent.adapterType === "paperclip_runner" && composerCatalogProvider(agent) === "codex")) {
    return isCodexLocalKnownModel(effectiveModel) ? codexLocalReasoningEffortsForModel(effectiveModel) : [];
  }
  if (!catalogIds.includes(effectiveModel)) return [];
  if (agentHarnessType(agent.adapterType, agent.adapterConfig) === "claude_local") return claudeLocalReasoningEffortsForModel(effectiveModel);
  if (agentHarnessType(agent.adapterType, agent.adapterConfig) === "grok_local") return grokLocalReasoningEffortsForModel(effectiveModel);
  if (agent.adapterType === "pi_local") return ["off", "minimal", "low", "medium", "high", "xhigh"];
  if (agent.adapterType === "kimi_local" && typeof agent.adapterConfig.engine === "string"
    && agent.adapterConfig.engine.trim().toLowerCase() === "cli" && modelSupportsEffort(effectiveModel)) return KIMI_SUPPORTED_EFFORTS;
  return [];
}

export function composerFastAvailable(agent: Agent | undefined, model: string): boolean {
  return Boolean(agent && agent.adapterType === "codex_local" && isCodexLocalKnownModel(model) && isCodexLocalFastModeSupported(model));
}

/** In a task's Pi level, "auto", blank and null choose nothing (smarty-dev#22761). */
function isUnchosenPiTaskLevel(value: unknown): boolean {
  return value === undefined || value === null || value === "auto" || (typeof value === "string" && value.trim() === "");
}

/** The level a SAVED native Pi agent config runs at. Mirrors the server's piRpcThinking
 * (server/src/services/native-runtime/provider-profile.ts:314, `export function piRpcThinking`): canonical key first,
 * then the aliases; null and blank are absent; "auto" is medium and "none" off. Unset returns null, and the picker
 * falls back to medium, as the server does. */
function savedPiLevel(config: Record<string, unknown>): string | null {
  for (const key of ["piRpcThinkingLevel", "modelReasoningEffort", "reasoningEffort", "effort"]) {
    const value = config[key];
    if (value === undefined || value === null || (typeof value === "string" && value.trim() === "")) continue;
    return value === "auto" ? "medium" : value === "none" ? "off" : typeof value === "string" ? value : null;
  }
  return null;
}

/** `savedAgentConfig`: `overrides` holds the agent's own saved config, read as the server reads it (savedPiLevel). */
export function readComposerRunSettings(overrides: IssueAssigneeAdapterOverrides | null | undefined, adapterType: string | undefined, adapterConfig?: Agent["adapterConfig"], savedAgentConfig = false): ComposerRunSettings {
  const config = overrides?.adapterConfig ?? {};
  const effortKey = composerEffortKey(adapterType, adapterConfig);
  const aliases = adapterType === "codex_local" || adapterType === "paperclip_runner";
  const rawEffort = effortKey && (config[effortKey]
    ?? (aliases ? config.modelReasoningEffort ?? config.reasoningEffort ?? config.effort : undefined));
  let effortValue = effortKey === "piRpcThinkingLevel" && config.piRpcThinkingLevel === undefined
    ? rawEffort === "auto" ? "medium" : rawEffort === "none" ? "off" : rawEffort : rawEffort;
  if (effortKey === "piRpcThinkingLevel" && savedAgentConfig) effortValue = savedPiLevel(config);
  if (effortKey === "piRpcThinkingLevel" && !savedAgentConfig) {
    // Read a task's Pi level as the native Pi run reads it (projectPaperclipRunnerTaskConfig): unchosen values
    // are absent, so the picker shows the agent's own default, not Medium.
    const alias = aliases ? [config.modelReasoningEffort, config.reasoningEffort, config.effort].find(value => !isUnchosenPiTaskLevel(value)) : undefined;
    const chosen = !isUnchosenPiTaskLevel(config.piRpcThinkingLevel) ? config.piRpcThinkingLevel : alias;
    effortValue = chosen === "none" ? "off" : chosen;
  }
  return {
    model: typeof config.model === "string" ? config.model : null,
    effort: typeof effortValue === "string" ? effortValue : null,
    ...(overrides?.aiConnection ? { aiConnection: overrides.aiConnection } : {}),
    fast: adapterType === "codex_local" && config.fastMode === true,
  };
}

function composerEffortKey(adapterType: string | undefined, adapterConfig?: Agent["adapterConfig"]): string | null {
  if (adapterType === "paperclip_runner" && adapterConfig?.provider === "pi_rpc") return "piRpcThinkingLevel";
  if (adapterType === "codex_local" || adapterType === "paperclip_runner") return "modelReasoningEffort";
  if (adapterType === "claude_local" || adapterType === "kimi_local") return "effort";
  if (adapterType === "grok_local") return "reasoningEffort";
  if (adapterType === "pi_local") return "thinking";
  if (adapterType === "opencode_local") return "variant";
  return null;
}

export function mergeComposerRunSettings(
  previous: IssueAssigneeAdapterOverrides | null | undefined,
  adapterType: string | undefined,
  settings: ComposerRunSettings,
  reassigned = false,
  adapterConfig?: Agent["adapterConfig"],
): IssueAssigneeAdapterOverrides | null {
  const config = { ...(reassigned ? {} : previous?.adapterConfig) };
  delete config.model;
  delete config.modelReasoningEffort;
  delete config.reasoningEffort;
  delete config.effort;
  delete config.thinking;
  delete config.piRpcThinkingLevel;
  delete config.variant;
  delete config.fastMode;
  if (settings.model) config.model = settings.model;
  const effortKey = composerEffortKey(adapterType, adapterConfig);
  if (settings.effort && effortKey) config[effortKey] = settings.effort;
  if (settings.fast && adapterType === "codex_local") config.fastMode = true;
  const useProjectWorkspace = reassigned ? undefined : previous?.useProjectWorkspace;
  // Only the server writes the person record. Never carry an old connection into a reset or reassignment.
  const aiConnection = !reassigned && settings.model && effortKey === "piRpcThinkingLevel" ? settings.aiConnection : null;
  return Object.keys(config).length || useProjectWorkspace !== undefined || aiConnection
    ? { ...(Object.keys(config).length ? { adapterConfig: config } : {}),
        ...(aiConnection ? { aiConnection } : {}), ...(useProjectWorkspace !== undefined ? { useProjectWorkspace } : {}) }
    : null;
}

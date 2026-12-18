// Fork rules for hiring a native Pi agent (paperclip_runner with provider pi_rpc).
// Upstream's hire flow saves the Pi card as a setup draft and finishes it on the
// agent's Runtime tab; these rules keep the model and level explicit choices there
// (fork 57a812b9, df2fec67, 9594d8bf).

export const NATIVE_PI_THINKING_LEVELS = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];

// The keys a native Pi level may be saved under, in the order the server reads them.
const NATIVE_PI_LEVEL_KEYS = ["piRpcThinkingLevel", "piThinkingLevel", "thinking", "modelReasoningEffort", "reasoningEffort", "effort"];

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

export function isNativePiAgentConfig(adapterType: string | null | undefined, adapterConfig: unknown): boolean {
  return adapterType === "paperclip_runner" && record(adapterConfig).provider === "pi_rpc";
}

/** The saved, explicit level; "" when none was chosen ("auto" and blanks are no choice). */
export function savedNativePiThinkingLevel(adapterConfig: unknown): string {
  const config = record(adapterConfig);
  // Match setup-only alias handling in resolveNativePiRunnerConfig and piRpcThinking.
  const level = NATIVE_PI_LEVEL_KEYS
    .map(key => config[key]).map(value => typeof value === "string" ? value.trim() : value)
    .find(value => value != null && value !== "" && value !== "auto");
  if (level === "none") return "off";
  return typeof level === "string" && NATIVE_PI_THINKING_LEVELS.includes(level) ? level : "";
}

/** Why a native Pi draft cannot be hired yet, or null when it can (or is not native Pi). */
export function nativePiHireError(adapterType: string | null | undefined, adapterConfig: unknown): string | null {
  if (!isNativePiAgentConfig(adapterType, adapterConfig)) return null;
  const model = record(adapterConfig).model;
  if (typeof model !== "string" || !model.trim()) return "Select a model.";
  if (!savedNativePiThinkingLevel(adapterConfig)) return "Select a level.";
  return null;
}

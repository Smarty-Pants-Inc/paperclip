import { normalizeLegacyRunnerProvider } from "@paperclipai/adapter-utils";
import { ACPX_THINKING_EFFORT_KEYS, resolveAcpxThinkingEffort } from "@paperclipai/adapter-utils/acpx-engine/thinking-effort";
import { resolveClaudeExecutionEngine } from "@paperclipai/adapter-claude-local/server";
import { assertModelPolicy, loadModelPolicy } from "../services/model-policy.js";
import { assertPiHireModelPolicy } from "./pi-model-selection.js";

const nativeEffortKeys = ["modelReasoningEffort", "reasoningEffort", "effort"];

/** Antigravity names the effort in its model ID (for example gemini-4-neon-xhigh); it has no separate effort field. */
const ANTIGRAVITY_EFFORT_SUFFIXES: ReadonlyArray<readonly [string, string]> = [
  ["-extra_high", "xhigh"], ["-xhigh", "xhigh"], ["-high", "high"], ["-medium", "medium"], ["-low", "low"],
];

function antigravityModelEffort(model: unknown): string | undefined {
  if (typeof model !== "string") return undefined;
  const id = model.trim();
  return ANTIGRAVITY_EFFORT_SUFFIXES.find(([suffix]) => id.endsWith(suffix))?.[1];
}

export function hasHireModelChoice(config: Record<string, unknown> | undefined): boolean {
  return config !== undefined && ["model", "thinking", "piThinkingLevel", "piRpcThinkingLevel", "variant", ...ACPX_THINKING_EFFORT_KEYS]
    .some(key => config[key] != null);
}

function effortKeys(adapterType: string, config: Record<string, unknown>, claudeAcp: boolean): readonly string[] {
  switch (adapterType) {
    case "paperclip_runner": {
      // Match the provider profile's nullish defaults, including an explicit null in an approval payload.
      const provider = config.provider ?? "codex";
      if (provider === "codex") return nativeEffortKeys;
      if (provider !== "acpx") return [];
      const agent = config.acpxAgent ?? "claude";
      if (agent === "pi") return ["piThinkingLevel"];
      if (agent === "claude" || agent === "grok") return nativeEffortKeys;
      return [];
    }
    case "codex_local": return ["modelReasoningEffort", "reasoningEffort"];
    case "claude_local": return claudeAcp ? ACPX_THINKING_EFFORT_KEYS : ["effort"];
    case "kimi_local": return ["effort"];
    case "grok_local": return ["reasoningEffort"];
    case "pi_local": return ["thinking"];
    default: return [];
  }
}

/** Check the model ID and the reasoning field this adapter actually reads. Do not turn a bare ID into a
 * provider-qualified one: only the pinned table can enroll the exact ID the adapter will use. */
export function assertAdapterHireModelPolicy(role: string, adapterType: string, adapterConfig: Record<string, unknown>,
  agentId?: string | null, packageKey?: string): void {
  const config = adapterType === "paperclip_runner" ? normalizeLegacyRunnerProvider(adapterConfig) : adapterConfig;
  if (adapterType === "paperclip_runner" && config.provider === "pi_rpc") return assertPiHireModelPolicy(role, config, agentId, packageKey);
  if (adapterType === "paperclip_runner" && config.provider === "acpx" && config.acpxAgent === "antigravity") {
    // The effort is read from the model ID, and only a Google pick can run here.
    const policy = loadModelPolicy();
    if (!policy) return;
    return assertModelPolicy(policy, { point: "hire", role, agentId, packageKey, model: config.model, adapterModelId: true,
      thinkingField: "model", thinking: antigravityModelEffort(config.model), providerFamily: "google" });
  }
  const claudeAcp = adapterType === "claude_local" && resolveClaudeExecutionEngine(config).engine === "acp";
  const keys = effortKeys(adapterType, config, claudeAcp);
  // Opaque integrations without a model or reasoning choice are outside this policy. A named model with no
  // comparable effort (for example, an arbitrary OpenCode variant) cannot be admitted by saying it is high.
  if (!keys.length && !hasHireModelChoice(config)) return;
  const policy = loadModelPolicy();
  if (!policy) return;
  const thinkingField = keys.find(key => config[key] != null) ?? keys[0];
  const thinking = claudeAcp ? resolveAcpxThinkingEffort(config) : thinkingField === undefined ? undefined : config[thinkingField];
  assertModelPolicy(policy, { point: "hire", role, agentId, packageKey, model: config.model, adapterModelId: true, thinkingField, thinking });
}

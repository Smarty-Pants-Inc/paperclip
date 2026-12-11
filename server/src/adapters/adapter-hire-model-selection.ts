import { normalizeLegacyRunnerProvider } from "@paperclipai/adapter-utils";
import { assertModelPolicy, loadModelPolicy } from "../services/model-policy.js";

const nativeEffortKeys = ["modelReasoningEffort", "reasoningEffort", "effort"];

function effortKeys(adapterType: string, config: Record<string, unknown>): readonly string[] {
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
    case "claude_local":
    case "kimi_local": return ["effort"];
    case "grok_local": return ["reasoningEffort"];
    case "pi_local": return ["thinking"];
    default: return [];
  }
}

/** Check the model ID and the reasoning field this adapter actually reads. Do not turn a bare ID into a
 * provider-qualified one: only the pinned table can enroll the exact ID the adapter will use. */
export function assertAdapterHireModelPolicy(
  role: string,
  adapterType: string,
  adapterConfig: Record<string, unknown>,
  agentId?: string | null,
): void {
  const config = adapterType === "paperclip_runner" ? normalizeLegacyRunnerProvider(adapterConfig) : adapterConfig;
  // Native Pi already has its own explicit, provider-qualified choice check.
  if (adapterType === "paperclip_runner" && config.provider === "pi_rpc") return;
  const keys = effortKeys(adapterType, config);
  // Opaque integrations without a model or reasoning choice are outside this policy. A named model with no
  // comparable effort (for example, an arbitrary OpenCode variant) cannot be admitted by saying it is high.
  if (!keys.length && !["model", "thinking", "piThinkingLevel", "piRpcThinkingLevel", "variant", ...nativeEffortKeys]
    .some(key => config[key] != null)) return;
  const policy = loadModelPolicy();
  if (!policy) return;
  const thinkingField = keys.find(key => config[key] != null) ?? keys[0];
  assertModelPolicy(policy, { point: "hire", role, agentId, model: config.model,
    adapterModelId: true, thinkingField, thinking: thinkingField === undefined ? undefined : config[thinkingField] });
}

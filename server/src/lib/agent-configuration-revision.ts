import { createHmac } from "node:crypto";
import { agentConfigurationSpec, canonicalAgentConfiguration, type AgentConfigurationSource } from "@paperclipai/shared";
import { normalizeAgentPermissions } from "./agent-permissions.js";
import { resolveDecisionSigningSecret } from "../services/decision-signing.js";

export function agentConfigurationRevision(agent: AgentConfigurationSource & { permissions: Record<string, unknown> }) {
  return createHmac("sha256", resolveDecisionSigningSecret()).update("agent-configuration-v1:").update(canonicalAgentConfiguration({
    id: agent.id, ...agentConfigurationSpec(agent), permissions: normalizeAgentPermissions(agent.permissions, { role: agent.role }),
  })).digest("hex");
}

// Fork: one rule for every save, and lists are read by their options.
export { restoreHiddenSettings as restoreAgentConfigurationRedactions } from "./hidden-agent-settings.fork.js";

import { findActiveServerAdapter } from "./registry.js";
import { unprocessable } from "../errors.js";

// Legacy adapters predate the capability flags on their modules.
const legacyInstructionsPaths: Record<string, string> = {
  claude_local: "instructionsFilePath",
  codex_local: "instructionsFilePath",
  droid_local: "instructionsFilePath",
  gemini_local: "instructionsFilePath",
  kimi_local: "instructionsFilePath",
  opencode_local: "instructionsFilePath",
  cursor: "instructionsFilePath",
  pi_local: "instructionsFilePath",
};

export function adapterSupportsInstructionsBundle(adapterType: string): boolean {
  return findActiveServerAdapter(adapterType)?.supportsInstructionsBundle ?? Object.hasOwn(legacyInstructionsPaths, adapterType);
}

export function resolveInstructionsPathKey(adapterType: string): string | null {
  const adapter = findActiveServerAdapter(adapterType);
  if (adapter?.instructionsPathKey) return adapter.instructionsPathKey;
  if (adapter?.supportsInstructionsBundle === true) return "instructionsFilePath";
  if (adapter?.supportsInstructionsBundle === false) return null;
  return legacyInstructionsPaths[adapterType] ?? null;
}

export function assertNoNewAgentLegacyPromptTemplate(adapterType: string, config: Record<string, unknown>) {
  if (adapterSupportsInstructionsBundle(adapterType) && (Object.hasOwn(config, "promptTemplate") || Object.hasOwn(config, "bootstrapPromptTemplate"))) {
    throw unprocessable("New agents must use instructionsBundle/AGENTS.md instead of adapterConfig.promptTemplate or bootstrapPromptTemplate");
  }
}

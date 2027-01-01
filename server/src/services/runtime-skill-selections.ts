// Fork: these adapters keep links in a skills home between runs, so they need to know a skill's own folders.
const LINKED_SKILL_ADAPTERS = new Set(["cursor", "gemini_local", "hermes_local", "kimi_local", "opencode_local", "pi_local"]);
export const keepsSkillLinks = (adapterType: string) => LINKED_SKILL_ADAPTERS.has(adapterType);

export function skillVersionSelectionMap(
  entries: Array<{ key: string; versionId: string | null }>,
  options: { versionPinsEnabled?: boolean } = {},
) {
  const versionPinsEnabled = options.versionPinsEnabled ?? true;
  return new Map(entries.map((entry) => [entry.key, versionPinsEnabled ? entry.versionId : null] as const));
}

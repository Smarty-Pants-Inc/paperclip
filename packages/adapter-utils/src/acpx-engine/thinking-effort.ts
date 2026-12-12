export const ACPX_THINKING_EFFORT_KEYS = ["modelReasoningEffort", "reasoningEffort", "thinkingEffort", "effort"] as const;

/** ACPX uses the first nonempty string, then trims the selected value. */
export function resolveAcpxThinkingEffort(config: Record<string, unknown>): string {
  for (const key of ACPX_THINKING_EFFORT_KEYS) {
    const value = config[key];
    if (typeof value === "string" && value.length) return value.trim();
  }
  return "";
}

export const CONFIGURATION_INCOMPLETE_FAILURE_CODE = "configuration_incomplete";
export class ConfigurationIncompleteFailure extends Error {
  code = CONFIGURATION_INCOMPLETE_FAILURE_CODE;
  constructor(message: string, public resultJson: Record<string, unknown>) {
    super(message);
    this.name = "ConfigurationIncompleteFailure";
  }
}

export const INSTRUCTION_ENTRY_MISSING_REASON = "instruction_entry_missing";

export function isInstructionEntryMissingFailure(
  run: { error?: string | null; errorCode?: string | null; resultJson?: unknown } | null | undefined,
): boolean {
  if (!run) return false;
  const result = run.resultJson && typeof run.resultJson === "object" && !Array.isArray(run.resultJson)
    ? run.resultJson as Record<string, unknown>
    : {};
  const configuration = result.configurationIncomplete && typeof result.configurationIncomplete === "object"
    && !Array.isArray(result.configurationIncomplete)
    ? result.configurationIncomplete as Record<string, unknown>
    : {};
  if (configuration.reason === INSTRUCTION_ENTRY_MISSING_REASON) return true;
  return typeof run.error === "string" && /configured instruction entry is missing/i.test(run.error);
}

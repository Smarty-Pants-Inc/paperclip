export const CONFIGURATION_INCOMPLETE_FAILURE_CODE = "configuration_incomplete";
export const INSTRUCTION_ENTRY_MISSING_REASON = "instruction_entry_missing";
/** One text for both kinds of agent: the Instructions page cannot write to a folder outside Paperclip. */
export const INSTRUCTION_ENTRY_MISSING_NEXT_ACTION = "The agent's Instructions page names the file. Restore it there or, if the agent's instructions are in a folder outside Paperclip, in that folder. Then press Retry.";
export class ConfigurationIncompleteFailure extends Error {
  code = CONFIGURATION_INCOMPLETE_FAILURE_CODE;
  constructor(message: string, public resultJson: Record<string, unknown>) {
    super(message);
    this.name = "ConfigurationIncompleteFailure";
  }
}

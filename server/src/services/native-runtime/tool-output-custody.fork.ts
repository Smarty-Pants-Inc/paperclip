// A local output write failed after the operation could already have taken effect.
// Only a bound Pi terminal identifies it, never the message or a tool's result.
export const TOOL_OUTPUT_CUSTODY_FAILURE = "tool_output_custody_write_failed";
export const TOOL_OUTPUT_CUSTODY_ACTION = `A tool output could not be saved (${TOOL_OUTPUT_CUSTODY_FAILURE}). Check what the tool did and repair storage before continuing. Nothing was retried.`;

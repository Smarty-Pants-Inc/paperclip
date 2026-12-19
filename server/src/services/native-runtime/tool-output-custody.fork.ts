// A local output write failed after the operation could already have taken effect.
// Only a bound Pi terminal identifies it, never the message or a tool's result.
export const TOOL_OUTPUT_CUSTODY_FAILURE = "tool_output_custody_write_failed";
export const TOOL_OUTPUT_CUSTODY_ACTION = `A tool output could not be saved (${TOOL_OUTPUT_CUSTODY_FAILURE}). Check what the tool did and repair storage before continuing. Nothing was retried.`;

// Separate from provider delivery: the controller could not record a notice
// about a prior held result. This is a permanent stop, not a replay conflict.
export const TOOL_OUTPUT_REFUSAL_UNRECORDED = "tool_output_custody_refusal_unrecorded";
export const TOOL_OUTPUT_REFUSAL_CAUSE = "tool_output_custody_disposition_unmatched";
export const TOOL_OUTPUT_REFUSAL_ACTION = `Could not record the held tool output notice (${TOOL_OUTPUT_REFUSAL_UNRECORDED}: ${TOOL_OUTPUT_REFUSAL_CAUSE}). Check the original hold and repair storage before continuing. Automatic recovery is stopped.`;

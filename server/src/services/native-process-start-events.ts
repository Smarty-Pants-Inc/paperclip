export const PROCESS_START_REQUESTED = "native.process_start_requested";
export const PROCESS_IDENTITY_RECORDED = "native.process_identity_recorded";
/** Fork: written before the command that launches a Runner on another machine is sent. The identity is known only once the
 * Runner runs, so its absence alone doesn't say that none was launched. A start request says with `launchReceipt: true` that
 * its server writes this one. */
export const RUNNER_LAUNCH_SENT = "native.runner_launch_sent";

/** Server-authored events (no source event ID) that prove a run started its own process. */
export const OWN_PROCESS_START_EVENT_TYPES = [PROCESS_START_REQUESTED, PROCESS_IDENTITY_RECORDED] as const;

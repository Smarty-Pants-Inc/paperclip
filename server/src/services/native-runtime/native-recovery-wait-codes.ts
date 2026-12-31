// Dependency-free failure codes shared by native recovery modules. Keep this a
// leaf: checkpoint readers import it, and those readers are also loaded by
// standalone tools that must not pull in the heartbeat service graph.
/** A provider's process crashed: the error code of its run and the cause of the task's hold (native-terminal-hold.ts). */
export const NATIVE_PROVIDER_CRASH_HOLD_CAUSE = "native_provider_process_crashed";
export const NATIVE_RETAINED_OWNER_WAIT = "native_controller_recovery_waiting_for_owner";
export const NATIVE_AGENT_DIRECTORY_BUSY_WAIT = "agent_directory_operation_busy";
/** A same-run retry handed back after its preparation failed before any provider work. */
export const NATIVE_RESUME_PREPARATION_FAILED = "resume_preparation_failed";
/** A run's wait on a live controller that did not hand its warm session over within the bound: the run ends before
 * any provider turn, and the task keeps its session. */
export const NATIVE_WARM_OWNER_HANDOVER_TIMEOUT = "native_warm_owner_handover_timeout";
/** Named once per task and hour after repeated hand-over timeouts on the same task. */
export const NATIVE_WARM_OWNER_WEDGED = "native_warm_owner_wedged";

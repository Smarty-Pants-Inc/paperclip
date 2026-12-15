// Dependency-free failure codes shared by native recovery modules. Keep this a
// leaf: checkpoint readers import it, and those readers are also loaded by
// standalone tools that must not pull in the heartbeat service graph.
export const NATIVE_RETAINED_OWNER_WAIT = "native_controller_recovery_waiting_for_owner";
export const NATIVE_AGENT_DIRECTORY_BUSY_WAIT = "agent_directory_operation_busy";
/**
 * A same-run recovery whose sandbox provider refused to start the run's sandbox
 * until a time it named: the run waits for that time, then resumes the same lease.
 */
export const NATIVE_PROVIDER_START_WAIT = "environment_provider_start_wait";
/** A provider-start wait of restart recovery's incomplete bootstrap: only restart recovery resumes it. */
export function providerStartWaitResumesByRestart(coordinator: { failureCode?: string | null; failureDetail?: unknown }): boolean {
  const detail = coordinator.failureDetail;
  return coordinator.failureCode === NATIVE_PROVIDER_START_WAIT && detail !== null && typeof detail === "object"
    && (detail as Record<string, unknown>).restartRecovery === true;
}

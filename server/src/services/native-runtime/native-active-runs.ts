export const activeNativeExecutionRunIds = new Set<string>();
// Active runs whose execution here has released its coordinator lease: another controller may own the run now.
const leaseReleasedNativeRunIds = new Set<string>();
const listeners = new Set<() => void>();
export function setNativeExecutionActive(runId: string, active: boolean) {
  if (active) activeNativeExecutionRunIds.add(runId);
  else activeNativeExecutionRunIds.delete(runId);
  leaseReleasedNativeRunIds.delete(runId);
  for (const listener of listeners) listener();
}
/** The run's execution here released its coordinator lease; its cleanup may still run in this process. */
export function markNativeExecutionLeaseReleased(runId: string) {
  if (activeNativeExecutionRunIds.has(runId)) leaseReleasedNativeRunIds.add(runId);
}
/** The run executes in this process and still holds its coordinator lease here. */
export function nativeExecutionOwnedHere(runId: string): boolean {
  return activeNativeExecutionRunIds.has(runId) && !leaseReleasedNativeRunIds.has(runId);
}
export function subscribeActiveNativeExecutions(listener: () => void) {
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}
export const NATIVE_PREPARATION_FENCING_VERSION = 1;

import { isRunHandedOffForShutdown, revokeAdmittedRunCalls, runCallKey, type RunCallIdentity } from "../heartbeat/shutdown-handoff.js";

export const activeNativeExecutionRunIds = new Set<string>();
export type NativeExecutionBinding = RunCallIdentity & { leaseOwner: string; controllerGeneration: number };
const leases = new Map<string, NativeExecutionBinding>();
const listeners = new Set<() => void>();
export function setNativeExecutionActive(runId: string, active: boolean, companyId?: string) {
  if (active) activeNativeExecutionRunIds.add(runId);
  else {
    activeNativeExecutionRunIds.delete(runId);
    if (companyId) {
      const run = { companyId, runId };
      leases.delete(runCallKey(run));
      // Deliberate hand-over lets already admitted calls finish within its deadline.
      if (!isRunHandedOffForShutdown(runId)) revokeAdmittedRunCalls(run);
    }
  }
  for (const listener of listeners) listener();
}
/** Bind the exact committed execution claim. A finalizer on the same boot and generation is not that claim. */
export function bindNativeExecutionLease(binding: NativeExecutionBinding) {
  const key = runCallKey(binding);
  if (leases.has(key)) revokeAdmittedRunCalls(binding);
  leases.set(key, binding);
}
export function markNativeExecutionLeaseReleased(run: RunCallIdentity) {
  leases.delete(runCallKey(run));
  revokeAdmittedRunCalls(run);
}
export function nativeExecutionOwnedHere(run: RunCallIdentity): NativeExecutionBinding | undefined {
  return activeNativeExecutionRunIds.has(run.runId) ? leases.get(runCallKey(run)) : undefined;
}
export function subscribeActiveNativeExecutions(listener: () => void) {
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}
export const NATIVE_PREPARATION_FENCING_VERSION = 1;

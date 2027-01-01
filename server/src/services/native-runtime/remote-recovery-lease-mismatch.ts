/**
 * Reattaching a remote native run proves that the original sandbox lease, its
 * workspace, and its runner are still the ones the run saved. When a check
 * fails, the run fails with `native_remote_recovery_lease_mismatch`. The detail
 * names the step and the identity field that differed, using closed values
 * only (no identifiers), so an operator can tell which check failed.
 *
 * Consumers match the code exactly or as the `code: detail` prefix.
 */
export const NATIVE_REMOTE_RECOVERY_LEASE_MISMATCH = "native_remote_recovery_lease_mismatch";

export type RemoteRecoveryLeaseMismatchStage =
  | "workspace_preparation"
  | "environment_acquire"
  | "environment_resume"
  | "workspace_sync"
  | "runner_verification";

export type RemoteRecoveryLeaseMismatchField =
  | "run_id"
  | "workspace_reference"
  | "lease"
  | "lease_scope"
  | "lease_status"
  | "lease_expired"
  | "environment_driver"
  | "adapter_type"
  | "provider"
  | "provider_lease_id"
  | "remote_cwd"
  | "plugin_task"
  | "target"
  | "replacement_sandbox"
  | "identity_run_id"
  | "identity_session_id";

/** The provider's own observation that the exact allocation a reattach claim names has terminated. */
export type TerminatedRemoteAllocation = { providerLeaseId: string; state: "stopped" | "destroyed" };

const terminatedAllocations = new WeakMap<Error, TerminatedRemoteAllocation>();

/** Attaches that observation to the reattachment's failure; the failure itself is unchanged. */
export function withTerminatedRemoteAllocation(error: Error, terminated: TerminatedRemoteAllocation | null): Error {
  if (terminated) terminatedAllocations.set(error, terminated);
  return error;
}

/** The terminated allocation a failed reattachment observed, or null when there was no such observation. */
export function remoteRecoveryAllocationTerminated(error: unknown): TerminatedRemoteAllocation | null {
  return error instanceof Error ? terminatedAllocations.get(error) ?? null : null;
}

export function remoteRecoveryLeaseMismatch(
  stage: RemoteRecoveryLeaseMismatchStage,
  field: RemoteRecoveryLeaseMismatchField,
): Error {
  return new Error(`${NATIVE_REMOTE_RECOVERY_LEASE_MISMATCH}: stage=${stage} field=${field}`);
}

export function isRemoteRecoveryLeaseMismatchError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : typeof error === "string" ? error : "";
  return message === NATIVE_REMOTE_RECOVERY_LEASE_MISMATCH
    || message.startsWith(`${NATIVE_REMOTE_RECOVERY_LEASE_MISMATCH}: `);
}

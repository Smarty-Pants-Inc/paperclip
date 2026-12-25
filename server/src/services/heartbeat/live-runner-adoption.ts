import type { heartbeatRuns } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { NativeRestartRecoveryClaim } from "../native-runtime/native-restart-recovery.js";
import { sandboxRestartKey } from "../sandbox-snapshot-restore.js";

/**
 * True when restart recovery is reconnecting this exact run to its retained
 * remote Runner under the claim's own lease owner. Preparation may then reuse
 * what the Runner was admitted with instead of rebuilding it on this server.
 */
export function adoptsLiveRemoteRunner(input: {
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "runtimeMode">;
  restartRecovery?: NativeRestartRecoveryClaim;
  leaseOwner?: string;
}): boolean {
  const claim = input.restartRecovery;
  return claim?.kind === "reattach_remote_runner"
    && claim.runId === input.run.id
    && input.leaseOwner !== undefined
    && claim.leaseOwner === input.leaseOwner
    && input.run.runtimeMode === "native";
}

/**
 * True when restart recovery adopts this exact run's still-running Runner,
 * local or remote, under the claim's own lease owner. Such a dispatch hands no
 * newly resolved environment to a Runner. Every other recovery claim (a dead
 * Runner resumed from its checkpoint, an incomplete bootstrap) starts a fresh
 * Runner and must pass the dispatch fence's consumed-manifest check.
 *
 * A remote reattach claim is a request to verify a process, not proof that it
 * lives. When its Runner is already known to be gone (retired, or the realized
 * box reports a restart), the executor launches a replacement Runner with the
 * newly resolved environment, so that claim is not an adoption either.
 */
export function adoptsLiveRunner(input: Parameters<typeof adoptsLiveRemoteRunner>[0] & {
  executionTarget?: AdapterExecutionTarget | null;
}): boolean {
  const claim = input.restartRecovery;
  if (claim?.kind === "reattach_remote_runner" && reattachLaunchesReplacementRunner(claim, input.executionTarget)) return false;
  return adoptsLiveRemoteRunner(input) || (claim?.kind === "reattach_existing_runner"
    && claim.runId === input.run.id
    && input.leaseOwner !== undefined
    && claim.leaseOwner === input.leaseOwner
    && input.run.runtimeMode === "native");
}

/** The executor turns this reattach claim into a dead-Runner resume before any liveness check. */
export function reattachLaunchesReplacementRunner(claim: Extract<NativeRestartRecoveryClaim, { kind: "reattach_remote_runner" }>,
  executionTarget?: AdapterExecutionTarget | null): boolean {
  if (claim.retiredRunner) return true;
  return executionTarget?.kind === "remote" && executionTarget.transport === "sandbox"
    && sandboxRestartKey(executionTarget.sandboxLeaseAcquisition) !== undefined;
}

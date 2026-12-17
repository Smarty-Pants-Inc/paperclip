import type { heartbeatRuns } from "@paperclipai/db";
import type { NativeRestartRecoveryClaim } from "../native-runtime/native-restart-recovery.js";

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
 */
export function adoptsLiveRunner(input: Parameters<typeof adoptsLiveRemoteRunner>[0]): boolean {
  const claim = input.restartRecovery;
  return adoptsLiveRemoteRunner(input) || (claim?.kind === "reattach_existing_runner"
    && claim.runId === input.run.id
    && input.leaseOwner !== undefined
    && claim.leaseOwner === input.leaseOwner
    && input.run.runtimeMode === "native");
}

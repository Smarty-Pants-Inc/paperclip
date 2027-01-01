import { resolveRunnerIdleTimeoutMs } from "../runner-environment-lifecycle.js";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import {
  defaultsRemoteSandboxRunToWarm, defaultsToWarmFollowUp, requiresPerTurnNativeSession, requiresPerTurnOutsideTaskHost,
  supportsManagedNativeWarmSession,
} from "../native-runtime/native-warm-capability.js";

export type NativeLifecyclePolicy = NonNullable<NativeExecutionInput["session"]["lifecyclePolicy"]>;

export function resolveHeartbeatNativeLifecyclePolicy(input: {
  adapterType: string;
  backend: Parameters<typeof supportsManagedNativeWarmSession>[0]["backend"];
  acpxAgent?: unknown;
  agentMode: unknown;
  agentIdleTimeoutMs: unknown;
  environmentPolicy?: NativeLifecyclePolicy | null;
  persistedPolicy?: NativeLifecyclePolicy | null;
  managedAiSelected: boolean;
  managedAiAttribution?: { provider: string; method: string };
  taskOwned: boolean;
  /** The run executes on this controller's host (no remote transport). */
  localTarget?: boolean;
  /**
   * The run executes in a remote sandbox (not a plugin task). `reusableLease`
   * is true only when the acquired lease is reusable: configured, and
   * supported by the sandbox provider. `idleTimeoutMs` is the environment's
   * configured window, inherited when the agent has no valid override.
   */
  remoteSandboxTarget?: { reusableLease: boolean; idleTimeoutMs?: number };
}): NativeLifecyclePolicy {
  // An explicit choice wins. With none, a measured harness keeps its runner and
  // provider session between turns: on a local target, and on a remote sandbox
  // whose provider keeps the lease (the rule the run's environment view uses).
  const profile = { backend: input.backend, acpxAgent: input.acpxAgent };
  const explicit = input.agentMode === "warm" || input.agentMode === "per_turn";
  const localDefault = input.localTarget === true && defaultsToWarmFollowUp(profile, "local");
  const remoteDefault = input.remoteSandboxTarget !== undefined && defaultsRemoteSandboxRunToWarm({
    profile,
    reusableLeaseSupported: input.remoteSandboxTarget.reusableLease,
    managedAi: input.managedAiSelected ? { attribution: input.managedAiAttribution } : null,
  });
  const agentMode = explicit ? input.agentMode
    : input.adapterType === "paperclip_runner" && (localDefault || remoteDefault) ? "warm" : "per_turn";
  const supportsManagedWarm = input.adapterType === "paperclip_runner" && (input.taskOwned ||
    supportsManagedNativeWarmSession(profile, input.managedAiAttribution));
  // A harness qualified only per-turn runs per-turn even when a saved policy
  // says warm: no release admitted a warm turn for it, so none can be live.
  if (requiresPerTurnNativeSession(profile)) return { mode: "per_turn", idleTimeoutMs: null };
  if (input.persistedPolicy) return input.persistedPolicy;
  if ((input.managedAiSelected && !supportsManagedWarm) || (!input.taskOwned && requiresPerTurnOutsideTaskHost(profile))) {
    return { mode: "per_turn", idleTimeoutMs: null };
  }
  // A plugin task already bound its policy into the task placement fingerprint.
  if (input.taskOwned && input.environmentPolicy) return input.environmentPolicy;
  if ((input.environmentPolicy?.mode ?? agentMode) !== "warm") return { mode: "per_turn", idleTimeoutMs: null };
  const environmentMs = input.environmentPolicy?.idleTimeoutMs ?? input.remoteSandboxTarget?.idleTimeoutMs;
  return { mode: "warm", idleTimeoutMs: resolveRunnerIdleTimeoutMs(input.agentIdleTimeoutMs, environmentMs) };
}

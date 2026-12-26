import { RunSandboxLeftError } from "../run-sandbox-use.fork.js";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import {
  attachRemoteRunnerRecoveryDiagnostic,
  RemoteRunnerRecoveryError,
  type RemoteRunnerRecoveryDiagnostic,
} from "./remote-runner-recovery-diagnostics.js";
import { boatCommandUnconfirmedEvidence } from "./remote-provider-pack.js";
import { sandboxProviderFailureLabel } from "../remote-workspace-transport.js";

/** Fork: the mark of `markOwnSandboxStop` on a refused command. */
const sandboxStopConfirmed = (error: unknown) => (error as { sandboxStopConfirmed?: unknown } | null)?.sandboxStopConfirmed === true;

export const REMOTE_RUNNER_RECOVERY_PROBE_BUDGET_MS = 30_000;
export const REMOTE_RUNNER_PLUGIN_STALL_BUDGET_MS = 180_000;

export function isPluginRpcTimeout(error: unknown): boolean {
  let current: unknown = error;
  for (let depth = 0; depth < 5 && current instanceof Error; depth++) {
    if ((current as { code?: unknown }).code === PLUGIN_RPC_ERROR_CODES.TIMEOUT) return true;
    current = current.cause;
  }
  return false;
}

const PASSING_PROVIDER_FAILURES = new Set(["transport_timeout", "transport_closed", "sandbox_state_transition", "provider_rate_limited", "provider_unavailable"]);
/** Fork: a look at a Runner's process had no answer, and the next one may have: no result, a time limit, a dropped connection, a
 * provider that is busy or still restores the sandbox. All else is an answer: the sandbox is gone, stopped or not ours any more, the
 * provider refuses our key, or the fault is our own. */
export function remoteRunnerLookMayPass(error: unknown): boolean {
  if (error instanceof RemoteRunnerRecoveryError || isPluginRpcTimeout(error)) return true;
  if (!(error instanceof Error) || !["Error", "JsonRpcCallError"].includes(error.name) || /\bbox archived\b/i.test(error.message)) return false;
  return boatCommandUnconfirmedEvidence(error) !== null || /\bsandbox_restoring\b/.test(error.message)
    || PASSING_PROVIDER_FAILURES.has(sandboxProviderFailureLabel(error).label);
}

export interface RemoteRunnerPluginStall {
  deadline: number;
  observed: boolean;
}

export function remoteRunnerPluginStall(cap = Number.POSITIVE_INFINITY): RemoteRunnerPluginStall {
  return { deadline: Math.min(cap, Date.now() + REMOTE_RUNNER_PLUGIN_STALL_BUDGET_MS), observed: false };
}

export async function readRemoteRunnerRecoveryProbe(input: {
  runner: CommandManagedRuntimeRunner;
  request: Parameters<CommandManagedRuntimeRunner["execute"]>[0];
  stage: RemoteRunnerRecoveryDiagnostic["stage"];
  deadline: number;
  readOnly: boolean;
  stall?: RemoteRunnerPluginStall;
  attemptTimeoutMs?: number;
}) {
  let lastError: unknown = new RemoteRunnerRecoveryError({
    stage: input.stage, reason: "probe_timeout",
  });
  const attemptCapMs = input.attemptTimeoutMs ?? 10_000;
  const deadline = () => input.readOnly && input.stall?.observed
    ? Math.max(input.deadline, input.stall.deadline)
    : input.deadline;
  for (let attempt = 0; ; attempt++) {
    const remaining = deadline() - Date.now();
    if (!Number.isFinite(remaining) || remaining <= 0) break;
    try {
      const result = await input.runner.execute({
        ...input.request,
        timeoutMs: Math.min(attemptCapMs, remaining),
      });
      if (!result.timedOut) return result;
      lastError = new RemoteRunnerRecoveryError({ stage: input.stage, reason: "probe_timeout" });
    } catch (error) {
      // Fork: no more orders may go to this sandbox. A check we could not send does not prove the Runner exited.
      if (error instanceof RunSandboxLeftError) throw error;
      if (input.readOnly && input.stall && isPluginRpcTimeout(error)) input.stall.observed = true;
      lastError = attachRemoteRunnerRecoveryDiagnostic(error, {
        stage: input.stage, reason: "probe_transport_failed",
      });
      if (sandboxStopConfirmed(error)) break; // Fork: the answer stays the same until the time is up.
    }
    const delayMs = Math.min(250 * 2 ** Math.min(attempt, 3), 2_000);
    if (!input.readOnly || deadline() - Date.now() <= delayMs) break;
    await new Promise<void>(resolve => setTimeout(resolve, delayMs));
  }
  throw lastError;
}

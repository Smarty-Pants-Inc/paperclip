import { nativeSha256 } from "./canonical.js";
import { reconcilePiPackRestart } from "./pi-pack-restart.js";
import type { PiPackOwner } from "./pi-pack-readmission.js";
import { assertNoPendingPiPack, piPackBlocker, piPackHasRoom, piPackModelSupported, piPackSelected, waitForEndedPiPack } from "./pi-pack-readmission.js";
import type { ProviderPackIdentity } from "./provider-pack-compatibility.js";
import { providerPackWorkspaceId, resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import {
  type executePaperclipNativeSession, idleReadyHarnessStateIsSettled, readPiPackPredecessor,
  readRemoteRunnerProviderState, readRemoteRunnerState, resolveRemoteProviderPackSource, verifyRemoteProviderPackManifest,
} from "./native-session-executor.js";

type Dispatch = Pick<Parameters<typeof executePaperclipNativeSession>[0],
  "db" | "execution" | "runnerExecutionTarget" | "runnerRemoteProviderPackPath" | "onLog" | "useRunnerd" |
  "refreshTools" | "restartRecovery" | "instructionWorkingCopy"> & { protocol?: string; signal?: AbortSignal };

/** Read-only selection hint. Request the existing process refresh, not a new
 * session. Only the executor owns reuse, reservation, close and suspension.
 * The cold launch must prove the actual save and claim independently. */
async function needsPackRefresh(input: Dispatch, configured: string) {
  const { execution, runnerExecutionTarget: target } = input;
  if (execution.provider.kind !== "pi_rpc" || target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner ||
      execution.session.lifecyclePolicy.mode !== "warm" || input.restartRecovery ||
      (input.instructionWorkingCopy?.runId && !input.instructionWorkingCopy.checkpointWarm)) return false;
  const defer = async (reason: string) => {
    await input.onLog?.("stderr", `[paperclip-runner] pi_pack_deferred:${reason}\n`);
    return false;
  };
  try {
    const predecessor = readPiPackPredecessor(execution, target.remoteCwd);
    if (!predecessor) return false;
    const { root, source, stateDirectory } = predecessor;
    const { companyId, agentId, runId, executionWorkspaceId } = execution.binding;
    const missing = (): never => { throw Error("pi_pack_missing_authority"); };
    const prior = resolveRemoteProviderPackAuthority<ProviderPackIdentity>({ stateDirectory: root, reattach: true,
      current: missing, runnerArtifact: missing, binding: { companyId, agentId, remoteCwd: target.remoteCwd,
        workspaceId: providerPackWorkspaceId(executionWorkspaceId, runId, source.environmentLeaseId), sessionId: source.normalizedSessionId,
        runnerInstanceId: source.runnerInstanceId, environmentLeaseId: source.environmentLeaseId, providerDigest: nativeSha256(execution.provider) } });
    const next = resolveRemoteProviderPackSource(configured).manifest;
    if (next.digest === prior.manifest.digest) return false;
    const blocker = () => piPackBlocker(input.db, execution.binding, source, target.sandboxLeaseAcquisition?.providerLeaseId, target.environmentId);
    const held = await blocker();
    if (held) return defer(held);
    if (!await piPackHasRoom(target.runner, target.remoteCwd)) return defer("disk_headroom");
    if (!piPackModelSupported(next, execution.provider.model, input.protocol,
        execution.provider.piRpcThinkingLevel)) return defer("unsupported_model_or_effort");
    if ((await verifyRemoteProviderPackManifest(configured)).digest !== next.digest) return defer("admission_failed");
    const runner = await readRemoteRunnerState({ runner: target.runner, stateDirectory });
    const provider = await readRemoteRunnerProviderState({ runner: target.runner, stateDirectory, execution });
    if (Object.entries(source).some(([key, value]) => runner[key] !== value) || provider.startupAttempt != null ||
        !idleReadyHarnessStateIsSettled(runner, provider)) return defer("unsettled");
    const changed = await blocker();
    return changed ? defer(changed) : true;
  } catch { return defer("predecessor_or_pack_unproven"); }
}

export async function preparePiPackDispatch(input: Dispatch) {
  const { execution, runnerExecutionTarget: target, runnerRemoteProviderPackPath: path } = input;
  if (!input.useRunnerd || execution.provider.kind !== "pi_rpc" || target?.kind !== "remote" ||
      target.transport !== "sandbox" || !path || !piPackSelected(path)) {
    return { refreshTools: input.refreshTools };
  }
  const session = execution.session.normalizedSessionId ?? `session-${execution.binding.runId}`;
  if (!input.restartRecovery) await waitForEndedPiPack(input.db, execution.binding, session, input.signal);
  return {
    refreshTools: input.refreshTools || await needsPackRefresh(input, path.trim()),
    checkPiPack: async (owner: PiPackOwner) => {
      if (input.restartRecovery) {
        try { await reconcilePiPackRestart(input.db, execution, owner, target, path.trim()); }
        catch (error) {
          if (error instanceof Error && error.message.startsWith("pi_pack_readmission_held:")) throw error;
          throw Error("pi_pack_readmission_held:restart_evidence", { cause: error });
        }
      }
      await assertNoPendingPiPack(input.db, execution.binding, session);
    },
  };
}

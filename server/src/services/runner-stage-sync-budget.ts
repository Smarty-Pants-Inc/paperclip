// Fork (Smarty-Pants-Inc/paperclip, 616dcf1c): a runner file upload to a sandbox
// gets a size-based time budget, min(30 min, 60 s + 1 s per MiB), and 60 s when
// the size is unknown. Upstream stages runner files with a one-argument syncIn
// call, which leaves a provider without a configured timeout on the 30 s RPC
// default, so a fresh upload still pending after 30 s fails before launch. The
// sandbox execution target applies the budget here, so that call site stays as
// upstream wrote it. A larger caller minimum, and a larger configured provider
// timeout (environment-runtime takes the higher), are kept.
import { stat } from "node:fs/promises";
import {
  sandboxSyncMinimumTimeoutMs,
  type SandboxSyncOperation,
} from "@paperclipai/adapter-utils/sandbox-managed-runtime";

/** Operation id prefix of stageRemoteRunnerFile's single-file uploads. */
const RUNNER_STAGE_FILE_OPERATION = /^runner-stage-(?!dir-)/;

/**
 * The minimum sync timeout to send for a syncIn call: the caller's own when this
 * is not a runner file upload, otherwise the higher of the caller's and the
 * size-based budget.
 */
export async function runnerStageSyncMinimumTimeoutMs(
  operations: readonly SandboxSyncOperation[],
  requestedMs: number | undefined,
): Promise<number | undefined> {
  const isRunnerFileStage = operations.length > 0 && operations.every(operation =>
    RUNNER_STAGE_FILE_OPERATION.test(operation.operationId)
    && operation.files.length > 0
    && operation.files.every(file => file.kind === "file"));
  if (!isRunnerFileStage) return requestedMs;
  let byteSize: number | undefined = 0;
  for (const file of operations.flatMap(operation => operation.files)) {
    const size = await stat(file.sourcePath).then(info => info.size, () => undefined);
    if (size === undefined) {
      byteSize = undefined; // Unknown size: the 60 s floor.
      break;
    }
    byteSize += size;
  }
  return Math.max(requestedMs ?? 0, sandboxSyncMinimumTimeoutMs(byteSize));
}

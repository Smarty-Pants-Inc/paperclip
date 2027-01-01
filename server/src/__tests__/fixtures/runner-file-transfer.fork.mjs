import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { appendFile, chmod, cp, stat } from "node:fs/promises";
import { dirname, join } from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A directory-backed sandbox provider. Record the transfer the worker actually
// received, including the budget on a missing file, before attempting the copy.
async function transfer(direction, { lease, operations, minimumTimeoutMs }) {
  const file = operations[0].files[0];
  const directoryMode = (await stat(dirname(file.targetPath))).mode & 0o777;
  await appendFile(join(lease.metadata.remoteCwd, "transfers.jsonl"),
    JSON.stringify({ direction, operations, minimumTimeoutMs, directoryMode }) + "\n");
  await cp(file.sourcePath, file.targetPath, { recursive: true });
  await chmod(file.targetPath, file.mode);
  return { operations: [{ operationId: operations[0].operationId, filesTransferred: 1,
    bytesTransferred: (await stat(file.targetPath)).size }] };
}

runWorker(definePlugin({
  async setup() {},
  async onEnvironmentExecute({ lease, command, args, timeoutMs }) {
    const { stdout, stderr } = await promisify(execFile)(command, args, {
      cwd: lease.metadata.remoteCwd, timeout: timeoutMs, env: { PATH: "/usr/bin:/bin" },
    });
    return { exitCode: 0, timedOut: false, stdout, stderr };
  },
  onEnvironmentSyncIn: params => transfer("in", params),
  onEnvironmentSyncOut: params => transfer("out", params),
}), import.meta.url);

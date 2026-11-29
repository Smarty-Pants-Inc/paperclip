// Subprocess for the BUGS-42 integration row. The test kills this controller
// inside the real frozen-capture download, before a successful copy receipt.
import fs from "node:fs/promises";
import path from "node:path";
import { execFile } from "node:child_process";
import { createDb } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { withNativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";
import { resumeNativeWorkspaceSync } from "./native-workspace-sync.js";

const input = JSON.parse(await fs.readFile(process.argv[2], "utf8")) as {
  connectionString: string; companyId: string; runId: string; leaseId: string;
  providerKey: string; remoteCwd: string; providerLeaseId: string;
};
const db = createDb(input.connectionString);
const runner: CommandManagedRuntimeRunner = {
  execute: command => new Promise(resolve => {
    const child = execFile(command.command, command.args ?? [], {
      cwd: command.cwd, env: { ...process.env, ...command.env }, timeout: command.timeoutMs,
      maxBuffer: 32 * 1024 * 1024,
    }, (error, stdout, stderr) => resolve({ exitCode: error ? typeof error.code === "number" ? error.code : 1 : 0,
      signal: error?.signal ?? null, timedOut: error?.killed ?? false, stdout, stderr, pid: null, startedAt: null }));
    child.stdin?.on("error", () => {}); child.stdin?.end(command.stdin ?? "");
  }),
  syncIn: async () => { throw new Error("unexpected upload while resuming frozen copy"); },
  syncOut: async operations => {
    for (const operation of operations) for (const file of operation.files) {
      await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
      if (file.sourcePath.endsWith("/output")) {
        // Copy only one entry to the transfer's staging directory. No host
        // workspace publication has happened; SIGKILL prevents finally running.
        await fs.mkdir(file.targetPath, { recursive: true });
        const [first] = await fs.readdir(file.sourcePath);
        if (!first) throw new Error("empty frozen capture");
        await fs.cp(path.join(file.sourcePath, first), path.join(file.targetPath, first), { recursive: true });
        process.stdout.write("BUG42_COPY_IN_PROGRESS\n");
        await new Promise<void>(() => { setInterval(() => {}, 1000); });
      }
      await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
    }
    return { operations: operations.map(operation => ({ operationId: operation.operationId,
      filesTransferred: operation.files.length, bytesTransferred: 0 })) };
  },
};
const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", leaseId: input.leaseId,
  providerKey: input.providerKey, remoteCwd: input.remoteCwd, runner, timeoutMs: 30_000,
  sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: input.providerLeaseId } };
try {
  await withNativeWorkspaceFinalizationOwnership({ db, companyId: input.companyId, runId: input.runId }, ownership =>
    resumeNativeWorkspaceSync({ db, runId: input.runId, target, assertOwnership: ownership.assertHeld }));
  throw new Error("copy unexpectedly completed before SIGKILL");
} finally { await db.$client.end({ timeout: 1 }); }

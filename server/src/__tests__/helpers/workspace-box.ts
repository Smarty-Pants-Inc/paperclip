// A sandbox for tests: a folder of its own, in which the shipped scripts run. It needs no test around it, so a process of its own can use it too.
import { execFile } from "node:child_process";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { EnvironmentLease } from "@paperclipai/shared";
import type { workspaceArchive } from "../../services/remote-workspace-snapshot-archive.js";

const exec = promisify(execFile);

type Captured = Awaited<ReturnType<typeof workspaceArchive>>;
export type SaveOptions = {
  /** The agent is root in its box: what its box hands over instead of the archive that the shipped capture made. */
  handsOver?: (archivePath: string, stdout: string) => Promise<Captured>;
  /** A recovery saves for the run, which ended without a save. */
  recovers?: true;
  /** Told of each step of a save in the box, at the moment it is reached, and where on the server a file is going. The box waits for the answer. */
  onStep?: (step: BoxStep, targetPath?: string) => Promise<unknown> | void;
};
/** `reserved`: nothing is captured yet. `half fetched`: half of the archive is on the server. `committed`: only the box's own copies are left to remove. */
export type BoxStep = "reserved" | "captured" | "half fetched" | "committed";

/** A box is a private folder. The shipped scripts run in it as real processes, with the real Git. */
export function box(remoteCwd: string, lease: EnvironmentLease, { handsOver, onStep }: SaveOptions = {}): AdapterExecutionTarget {
  const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({ operations: await Promise.all(
    operations.map(async ({ operationId, files }) => {
      let bytesTransferred = 0;
      for (const file of files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        if (onStep && file.kind === "file" && file.sourcePath.endsWith(".pcws")) {
          const bytes = await fs.readFile(file.sourcePath);
          await fs.writeFile(file.targetPath, bytes.subarray(0, bytes.length / 2)); await onStep("half fetched", file.targetPath);
        }
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
        if (file.kind === "file") bytesTransferred += (await fs.stat(file.targetPath)).size;
      }
      return { operationId, filesTransferred: files.length, bytesTransferred };
    })) });
  const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
    const args = input.args ?? [];
    // Many providers send a command as one shell string, and Linux takes no longer one.
    if (Buffer.byteLength([input.command, ...args].join(" ")) > 131_071) throw new Error("E2BIG");
    const captures = args[1]?.includes("mkdtemp(path.join(directory,'capture-')");
    if (captures) await onStep?.("reserved");
    if (args[1]?.includes("remote_workspace_export_cleanup_failed")) await onStep?.("committed");
    const receipt = { pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
    try {
      const { stdout, stderr } = await exec(input.command, args, { cwd: input.cwd ?? remoteCwd,
        env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, timeout: input.timeoutMs });
      if (captures) await onStep?.("captured");
      // The receipt names the folder that the archive lies in.
      const layout = handsOver && /"layout":"(captured(?:-\d+)?)"/.exec(stdout)?.[1];
      if (!layout) return { ...receipt, stdout, stderr, exitCode: 0 };
      const published = path.join(args[4]!, layout), archivePath = path.join(published, "workspace.pcws");
      await fs.rm(archivePath);
      const captured = await handsOver(archivePath, stdout);
      await fs.writeFile(path.join(published, "receipt.json"), JSON.stringify(captured));
      return { ...receipt, stdout: JSON.stringify({ ...JSON.parse(stdout), ...captured }), stderr, exitCode: 0 };
    } catch (error) {
      const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
      return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? String(error) };
    }
  } };
  return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
    sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
}

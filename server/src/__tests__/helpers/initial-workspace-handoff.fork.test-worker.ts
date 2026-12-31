// Disposable controller for the first-save crash test. The parent owns the database and the sandbox.
import { execFile } from "node:child_process";
import { once } from "node:events";
import { promisify } from "node:util";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { createDb } from "@paperclipai/db";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { prepareRemoteWorkspace } from "../../services/remote-workspaces.js";

const [{ connectionString, home, workspace, lease, runId }] = await once(process, "message");
process.env.DATABASE_URL = connectionString;
const db = createDb(connectionString);
const storage = { ...createStorageService(createLocalDiskStorageProvider(home)), provider: "s3" as const };
const unexpected = async (): Promise<never> => { throw new Error("Unexpected transfer before the first boundary"); };
const runner: CommandManagedRuntimeRunner = {
  syncIn: unexpected, syncOut: unexpected,
  async execute(input) {
    const startedAt = new Date().toISOString();
    const { stdout, stderr } = await promisify(execFile)(input.command, input.args ?? [], {
      cwd: input.cwd ?? home, env: { HOME: home, PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, ...input.env }, timeout: input.timeoutMs,
    });
    // The helper was installed and inventory ran. The controller dies before it can record the reply.
    if (input.args?.[4]?.endsWith("/archive.cjs")) {
      process.send!("inventory");
      await once(process, "message");
    }
    return { exitCode: 0, pid: process.pid, signal: null, timedOut: false, startedAt, stdout, stderr };
  },
};
await prepareRemoteWorkspace({ db, workspace, lease, storage, runId, deferInitialSave: true,
  target: { kind: "remote", transport: "sandbox", runner, remoteCwd: home, leaseId: lease.id,
    providerKey: lease.provider, environmentId: lease.environmentId } });

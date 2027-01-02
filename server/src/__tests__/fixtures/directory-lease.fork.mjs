import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { promisify } from "node:util";
import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// Lease a directory under the test's private workspace. A new acquisition cannot
// pass for a resume: only the previous run's saved directory carries its marker.
runWorker(definePlugin({
  async setup() {},
  async onEnvironmentAcquireLease({ config, runId }) {
    const providerLeaseId = randomUUID();
    const remoteCwd = join(config.root, providerLeaseId);
    await mkdir(remoteCwd);
    await writeFile(join(remoteCwd, "window"), String(config.warmRunnerIdleTimeoutMs));
    await writeFile(join(remoteCwd, "owner"), runId);
    return { providerLeaseId, metadata: { remoteCwd } };
  },
  async onEnvironmentExecute({ lease, command, args, cwd, env, timeoutMs }) {
    // The local execution host can drain between a repository probe and its clone.
    const { admissionPort, remoteCwd } = lease.metadata;
    const response = await fetch(`http://127.0.0.1:${admissionPort}/ready`, { method: "HEAD" });
    if (!response.ok) throw new Error(`Request failed with status code ${response.status}`);
    if (cwd !== remoteCwd) throw new Error("Wrong lease directory");
    // Get a real ENOSPC from the kernel without filling the host or creating a file.
    if (lease.metadata.diskFull) await writeFile("/dev/full", "x", { flag: "r+" });
    const { stdout, stderr } = await promisify(execFile)(command, args, {
      cwd, env: { PATH: process.env.PATH, HOME: cwd, ...env }, timeout: timeoutMs,
    });
    return { exitCode: 0, timedOut: false, stdout, stderr };
  },
  async onEnvironmentReleaseLease({ leaseMetadata }) {
    const dir = leaseMetadata.remoteCwd;
    await rename(join(dir, "owner"), join(dir, "released"));
  },
  async onEnvironmentResumeLease({ config, providerLeaseId, lastRun, runId, leaseStatus, driverKey }) {
    const remoteCwd = join(config.root, providerLeaseId);
    if (driverKey === "tasks") {
      await readFile(join(remoteCwd, "owner"), "utf8");
      return { providerLeaseId, metadata: { remoteCwd } };
    }
    const previous = await readFile(join(remoteCwd, leaseStatus === "retained" ? "owner" : "released"), "utf8");
    if (previous !== lastRun?.id || lastRun.status !== "succeeded") throw new Error("Wrong predecessor");
    await writeFile(join(remoteCwd, "window"), String(config.warmRunnerIdleTimeoutMs));
    await writeFile(join(remoteCwd, "owner"), runId, { flag: leaseStatus === "retained" ? "w" : "wx" });
    return { providerLeaseId, metadata: { remoteCwd } };
  },
  async onEnvironmentDestroyLease({ leaseMetadata, providerLeaseId }) {
    await rename(leaseMetadata.remoteCwd, `${leaseMetadata.remoteCwd}.retired`);
    return { providerLeaseId, state: "destroyed" };
  },
}), import.meta.url);

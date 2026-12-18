import { randomUUID } from "node:crypto";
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
    await writeFile(join(remoteCwd, "owner"), runId);
    return { providerLeaseId, metadata: { remoteCwd } };
  },
  async onEnvironmentReleaseLease({ leaseMetadata }) {
    const dir = leaseMetadata.remoteCwd;
    await rename(join(dir, "owner"), join(dir, "released"));
  },
  async onEnvironmentResumeLease({ config, providerLeaseId, lastRun, runId }) {
    const remoteCwd = join(config.root, providerLeaseId);
    const previous = await readFile(join(remoteCwd, "released"), "utf8");
    if (previous !== lastRun?.id || lastRun.status !== "succeeded") throw new Error("Wrong predecessor");
    await writeFile(join(remoteCwd, "owner"), runId, { flag: "wx" });
    return { providerLeaseId, metadata: { remoteCwd } };
  },
  async onEnvironmentDestroyLease({ leaseMetadata }) {
    await rename(leaseMetadata.remoteCwd, `${leaseMetadata.remoteCwd}.retired`);
  },
}), import.meta.url);

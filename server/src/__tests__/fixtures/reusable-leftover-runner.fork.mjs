import { randomUUID } from "node:crypto";
import { appendFile, mkdir, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A reusable sandbox provider that keeps its directory until a test (or the
// product) asks to destroy it. Every provider call is recorded under the
// test's private root so assertions see whether a run resumed or created a box.
async function record(config, entry) {
  await appendFile(join(config.root, "provider-calls.jsonl"), `${JSON.stringify(entry)}\n`);
}

runWorker(definePlugin({
  async setup() {},
  async onEnvironmentAcquireLease({ config, runId }) {
    const providerLeaseId = `box-${randomUUID()}`;
    const remoteCwd = join(config.root, providerLeaseId);
    await mkdir(remoteCwd, { recursive: true });
    await writeFile(join(remoteCwd, "owner"), runId);
    await record(config, { method: "acquire", runId, providerLeaseId });
    return { providerLeaseId, metadata: { remoteCwd } };
  },
  async onEnvironmentResumeLease({ config, providerLeaseId, runId }) {
    const remoteCwd = join(config.root, providerLeaseId);
    await writeFile(join(remoteCwd, "owner"), runId);
    await record(config, { method: "resume", runId, providerLeaseId });
    return { providerLeaseId, metadata: { remoteCwd } };
  },
  async onEnvironmentReleaseLease({ config, providerLeaseId, runId }) {
    await record(config, { method: "release", runId, providerLeaseId });
    return { providerLeaseId, state: "stopped" };
  },
  async onEnvironmentStopLease({ config, providerLeaseId, runId }) {
    await record(config, { method: "stop", runId, providerLeaseId });
    return { providerLeaseId, state: "stopped" };
  },
  async onEnvironmentDestroyLease({ config, providerLeaseId }) {
    await rename(join(config.root, providerLeaseId), join(config.root, `${providerLeaseId}.retired`));
    await record(config, { method: "destroy", providerLeaseId });
    return { providerLeaseId, state: "destroyed" };
  },
}), import.meta.url);

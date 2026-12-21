import { randomUUID } from "node:crypto";
import { appendFile, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A real reusable sandbox provider worker. Its resume attests the predecessor's
// renewal record on the lease metadata, and its ingress credential is keyed by
// the run named by the host, falling back to that renewal record only when the
// host omits the current run (the historical bug).
runWorker(definePlugin({
  async setup() {},
  async onEnvironmentAcquireLease({ config, runId }) {
    const providerLeaseId = randomUUID();
    const remoteCwd = join(config.root, providerLeaseId);
    await mkdir(remoteCwd, { recursive: true });
    await writeFile(join(remoteCwd, "owner"), runId);
    return {
      providerLeaseId,
      metadata: { remoteCwd, providerMarker: "provider-owned" },
    };
  },
  async onEnvironmentResumeLease({ config, providerLeaseId, lastRun, runId }) {
    const remoteCwd = join(config.root, providerLeaseId);
    const previous = await readFile(join(remoteCwd, "released"), "utf8");
    if (previous !== lastRun?.id || lastRun.status !== "succeeded") {
      throw new Error("Wrong predecessor");
    }
    await writeFile(join(remoteCwd, "owner"), runId, { flag: "wx" });
    return {
      providerLeaseId,
      metadata: {
        remoteCwd,
        providerMarker: "provider-owned",
        runLeaseRenewal: { runId: lastRun.id, until: Date.now() + 60_000 },
      },
    };
  },
  async onEnvironmentReleaseLease({ leaseMetadata }) {
    await rename(join(leaseMetadata.remoteCwd, "owner"), join(leaseMetadata.remoteCwd, "released"));
  },
  async onEnvironmentDestroyLease({ leaseMetadata }) {
    await rename(leaseMetadata.remoteCwd, `${leaseMetadata.remoteCwd}.retired`);
  },
  async onEnvironmentRunnerIngressEndpoint(params) {
    await appendFile(
      join(params.config.root, "ingress-receipts.jsonl"),
      `${JSON.stringify({
        runId: params.runId ?? null,
        lease: params.lease,
        port: params.port,
        path: params.path,
      })}\n`,
    );
    const renewal = params.lease?.metadata?.runLeaseRenewal;
    const runKey = typeof params.runId === "string"
      ? params.runId
      : typeof renewal?.runId === "string" ? renewal.runId : "unknown";
    return {
      kind: "authenticated_websocket",
      websocketUrl: `wss://sandbox.invalid${params.path}`,
      secretHeaders: [{ name: "x-run-ingress", value: `token:${runKey}` }],
      generation: `gen:${runKey}`,
    };
  },
}), import.meta.url);

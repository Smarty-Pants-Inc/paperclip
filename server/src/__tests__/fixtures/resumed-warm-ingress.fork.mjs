import { createHash, randomUUID } from "node:crypto";
import { existsSync, unlinkSync } from "node:fs";
import { appendFile, mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

const sha256 = (value) => createHash("sha256").update(value).digest("hex");
const generationFor = (allocation, seed) => sha256(`fixture-generation:${allocation}:${seed}`);
const credentialFor = (allocation, generation) => sha256(`fixture-credential:${allocation}:${generation}`);
const runIdFromPath = (path) => /^\/api\/runner\/v1\/connect\/([^/?#]+)$/.exec(path)?.[1] ?? null;

// A real reusable sandbox provider worker. Its resume attests the predecessor's
// renewal record on the lease metadata. Like the production sandbox provider,
// the preview endpoint is keyed by allocation (providerLeaseId) and generation,
// and it reads the renewal record first (the historical bug: a predecessor
// renewal outranked the successor's current run). The receipt records only the
// credential's key name, allocation, generation and hashes, never its value.
runWorker(definePlugin({
  async setup() {},
  async onEnvironmentAcquireLease({ config, runId }) {
    const providerLeaseId = randomUUID();
    const remoteCwd = join(config.root, providerLeaseId);
    await mkdir(remoteCwd, { recursive: true });
    await writeFile(join(remoteCwd, "owner"), runId);
    return {
      providerLeaseId,
      metadata: {
        remoteCwd,
        providerMarker: "provider-owned",
        runLeaseRenewal: { runId, until: Date.now() + 60_000 },
      },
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
    const failMarker = join(params.config.root, "fail-next-ingress");
    if (existsSync(failMarker)) {
      unlinkSync(failMarker);
      throw new Error("Transient provider preview failure.");
    }
    const allocation = typeof params.lease?.providerLeaseId === "string"
      ? params.lease.providerLeaseId
      : "missing-allocation";
    const renewal = params.lease?.metadata?.runLeaseRenewal;
    const renewalRunId = typeof renewal?.runId === "string" ? renewal.runId : null;
    const requestedRunId = typeof params.runId === "string" ? params.runId : null;
    const pathRunId = runIdFromPath(params.path);
    const generationSeed = renewalRunId ?? requestedRunId ?? pathRunId ?? "unknown";
    const generation = generationFor(allocation, generationSeed);
    const keyName = "x-fixture-preview-token";
    const keyValue = credentialFor(allocation, generation);
    await appendFile(
      join(params.config.root, "ingress-receipts.jsonl"),
      `${JSON.stringify({
        requestedRunId,
        renewalRunId,
        pathRunId,
        allocation,
        generationSeed,
        generation,
        keyName,
        keySha256: sha256(keyValue),
        port: params.port,
        path: params.path,
      })}\n`,
    );
    return {
      kind: "authenticated_websocket",
      websocketUrl: `wss://sandbox.invalid${params.path}`,
      secretHeaders: [{ name: keyName, value: keyValue }],
      generation,
    };
  },
}), import.meta.url);

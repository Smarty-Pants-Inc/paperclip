import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// Fork: a sandbox provider whose answer to a creation request gets lost. It runs as a real plug-in worker, and its
// boxes are files, so they outlive the worker and the server, as a provider's boxes do.
const stateDir = process.env.LOST_CREATION_PROVIDER_DIR;
if (!stateDir) throw new Error("LOST_CREATION_PROVIDER_DIR is required");
mkdirSync(stateDir, { recursive: true });
const boxPath = id => path.join(stateDir, `${id}.json`);
const readJson = (file, otherwise) => existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : otherwise;
/** What the test asked of the provider: whether it makes the box, and what it says about a request without one. */
const control = () => ({ makesBox: true, withoutBox: "not visible", ...readJson(path.join(stateDir, "control.json"), {}) });

runWorker(definePlugin({
  async setup() {},
  async onEnvironmentAcquireLease(params) {
    const { companyId, environmentId, runId, creationOperationId: id } = params;
    if (control().makesBox) writeFileSync(boxPath(id), JSON.stringify({ companyId, environmentId, runId, state: "running" }));
    throw new Error("The provider's answer was lost");
  },
  async onEnvironmentInspectLease(params) {
    const { id, runId } = params.creationOperation;
    appendFileSync(path.join(stateDir, "asked.jsonl"), `${JSON.stringify({ id, companyId: params.companyId, runId })}\n`);
    const box = readJson(boxPath(id), null);
    if (box) {
      // A provider may name a found sandbox without knowing its state.
      return { providerLeaseId: id, state: "unknown", creationCleanup: { providerLeaseId: id, observedProviderLeaseId: id,
        companyId: box.companyId, environmentId: box.environmentId, runId: box.runId, attemptId: id,
        accountFingerprint: "a".repeat(64), labels: { "paperclip-acquire": id } } };
    }
    const { withoutBox } = control();
    if (withoutBox === "not visible") throw new Error("The creation request is not visible");
    return { providerLeaseId: id, state: withoutBox };
  },
  async onEnvironmentDestroyLease(params) {
    const id = params.providerLeaseId;
    writeFileSync(boxPath(id), JSON.stringify({ ...readJson(boxPath(id), {}), state: "destroyed" }));
    return { providerLeaseId: id, state: "destroyed" };
  },
}), import.meta.url);

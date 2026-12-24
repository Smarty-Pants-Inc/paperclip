import { appendFile } from "node:fs/promises";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// Deterministic cleanup provider for the pending-cleanup ordering guard.
// Each release call is appended to the test's private log before it either
// confirms termination or fails, so the sweep's page ordering is observable.
runWorker(definePlugin({
  async setup() {},
  async onEnvironmentReleaseLease({ providerLeaseId, leaseMetadata }) {
    const logPath = leaseMetadata?.callLogPath;
    if (typeof logPath === "string") await appendFile(logPath, `${providerLeaseId}\n`);
    if (leaseMetadata?.failRelease === true) {
      throw new Error("provider teardown refused");
    }
    return { providerLeaseId, state: "stopped" };
  },
}), import.meta.url);

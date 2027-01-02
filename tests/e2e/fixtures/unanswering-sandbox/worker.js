import { randomUUID } from "node:crypto";
import { existsSync, watch } from "node:fs";
import { dirname } from "node:path";
import { definePlugin, runWorker } from "../../../../packages/plugins/sdk/dist/index.js";

const running = new Set();
/** Somebody asks it to stop a computer. The answer comes once the file is there. */
async function stop({ config, providerLeaseId }) {
  await new Promise(resolve => {
    const watcher = watch(dirname(config.answersOnce), look);
    function look() { if (existsSync(config.answersOnce)) { watcher.close(); resolve(); } }
    look();
  });
  running.delete(providerLeaseId);
}

const plugin = definePlugin({
  async setup() {},
  async onHealth() { return { status: "ok" }; },
  async onEnvironmentValidateConfig({ config }) { return { ok: true, normalizedConfig: config }; },
  async onEnvironmentProbe() { return { ok: true, summary: "Ready." }; },
  async onEnvironmentAcquireLease() {
    const providerLeaseId = randomUUID();
    running.add(providerLeaseId);
    return { providerLeaseId, metadata: {} };
  },
  async onEnvironmentInspectLease({ providerLeaseId }) { return { providerLeaseId, state: running.has(providerLeaseId) ? "active" : "destroyed" }; },
  onEnvironmentReleaseLease: stop,
  onEnvironmentDestroyLease: stop,
});
export default plugin;
runWorker(plugin, import.meta.url);

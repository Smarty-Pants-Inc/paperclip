import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";

// A file-backed catalog lets the real host refresh its connection between turns.
runWorker(definePlugin({
  async setup() {},
  async onGetAiProviderCatalog() {
    const ids = JSON.parse(await readFile(process.env.CATALOG_FILE, "utf8"));
    return { available: true, models: ids.map(id => ({ id, label: id })) };
  },
  async onPrepareAiProviderRuntime({ model }) {
    return { baseUrl: "http://127.0.0.1:9/v1", apiKey: "test-only", model, leaseId: randomUUID() };
  },
  async onRevokeAiProviderRuntime() {},
}), import.meta.url);

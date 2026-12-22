// test-budget:allow-standalone-db: the case runs its own server process on its own database.
// Fork suite. An AI provider plugin's connection is written while the plugin is installed and while providers are
// listed. When the database refuses that write, the server says so in its log, and the line names the error only by its
// class and code: a database error's message holds every value of its query, here the connection's settings. Real
// server process, real Postgres and a real plugin worker; what is read is the server's log.
import { mkdir, mkdtemp, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe } from "vitest";
import { createDb } from "@paperclipai/db";
import { maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const MODEL = "model-named-in-the-saved-settings";
const AUTO_ENABLE = "Failed to auto-enable managed AI provider connection for company";
const LISTING = "Failed to resolve managed AI provider connection";
type Line = { msg?: string; companyId?: string; pluginKey?: string };

/** A plugin on disk that offers one model and has its connection made for every company. */
async function writePlugin(root: string) {
  const manifest = { id: "test.catalog", apiVersion: 1, version: "1.0.0", author: "Tests", displayName: "Catalog", description: "Offers one model",
    categories: ["connector"], capabilities: ["ai.providers.provide", "http.outbound"], entrypoints: { worker: "worker.mjs" },
    aiProvider: { name: "Catalog", protocol: "responses", description: "Offers one model",
      managedHarness: { baseHarness: "codex_local", autoEnable: true, hideModelSelector: false, hideFromPlugins: true } } };
  await writeFile(path.join(root, "package.json"), JSON.stringify({ name: "test-catalog", version: "1.0.0", type: "module",
    paperclipPlugin: { manifest: "./manifest.mjs", worker: "./worker.mjs" } }));
  await writeFile(path.join(root, "manifest.mjs"), `export default ${JSON.stringify(manifest)};\n`);
  await writeFile(path.join(root, "worker.mjs"), `import { definePlugin, runWorker } from "@paperclipai/plugin-sdk";
runWorker(definePlugin({
  async setup() {},
  async onGetAiProviderCatalog() { return { available: true, models: [{ id: ${JSON.stringify(MODEL)}, label: "One model" }] }; },
  async onPrepareAiProviderRuntime({ model }) { return { baseUrl: "http://127.0.0.1:9/v1", apiKey: "test-only", model, leaseId: "one" }; },
  async onRevokeAiProviderRuntime() {},
}), import.meta.url);
`);
  await mkdir(path.join(root, "node_modules/@paperclipai"), { recursive: true });
  await symlink(fileURLToPath(new URL("../../../packages/plugins/sdk", import.meta.url)), path.join(root, "node_modules/@paperclipai/plugin-sdk"));
}

describe("a refused write of an AI provider's connection (fork)", () => {
  maintenanceTest("is logged by the error's class and code, never with the values of the write", async ({ databaseUrl, expect }) => {
    const plugin = await realpath(await mkdtemp(path.join(tmpdir(), "refused-ai-provider-write-")));
    const db = createDb(databaseUrl, { maxConnections: 1 });
    let server: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined;
    try {
      await writePlugin(plugin);
      server = await startMaintenanceServer(databaseUrl, { enabled: false });
      const running = server;
      const { id: companyId } = await running.api<{ id: string }>("POST", "/companies", { name: "Refused write" });
      const lines = (msg: string) => running.output.split("\n").flatMap((text) => {
        try {
          const line = JSON.parse(text) as Line;
          return line.msg === msg && line.companyId === companyId ? [text] : [];
        } catch { return []; }
      });
      await db.$client.unsafe(`create function refuse_write() returns trigger language plpgsql as $$ begin raise exception 'refused'; end $$;
        create trigger refuse_write before insert or update on tool_connections for each row execute function refuse_write();`);

      await running.api("POST", "/plugins/install", { packageName: plugin, isLocalPath: true });
      await running.api("GET", `/companies/${companyId}/ai-connections`);
      await expect.poll(() => [AUTO_ENABLE, LISTING].filter(msg => lines(msg).length > 0), { timeout: 30_000 }).toEqual([AUTO_ENABLE, LISTING]);
      for (const text of [...lines(AUTO_ENABLE), ...lines(LISTING)]) {
        expect(text).not.toContain(MODEL);
        expect(text).not.toMatch(/Failed query|params:|insert into/i);
        expect(JSON.parse(text)).toMatchObject({ pluginKey: "test.catalog", errorClass: "DrizzleQueryError", errorCode: "P0001" });
      }
    } finally {
      try { await server?.stop(); } finally {
        try {
          // A shared test database keeps its functions and triggers from one run to the next.
          await db.$client.unsafe("drop trigger if exists refuse_write on tool_connections; drop function if exists refuse_write();");
        } finally {
          await db.$client.end();
          await rm(plugin, { recursive: true, force: true });
        }
      }
    }
  }, 180_000);
});

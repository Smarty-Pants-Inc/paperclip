// Fork: a plugin worker gets the plugin's settings when it starts and after each restart, keys among them. What it answers
// when it refuses them must not carry a key into the server's log, the plugin's status or the caller's error. A real worker
// process; the log is a real one, written into memory.
import { copyFile, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { inspect } from "node:util";
import { afterEach, beforeEach, expect, it, vi } from "vitest";

const log = vi.hoisted(() => ({ text: "" }));
vi.mock("../middleware/logger.js", async () => {
  const { default: pino } = await import("pino");
  return { logger: pino({ level: "debug" }, { write: (line: string) => { log.text += line; } }) };
});

// The loader reads its rows here; everything it does with the worker is real.
const rows = vi.hoisted(() => ({ configs: [] as unknown[] }));
vi.mock("../services/plugin-registry.js", () => ({ pluginRegistryService: () => ({
  listByStatus: async (status: string) => status === "ready" ? rows.configs.map(row => (row as { plugin: unknown }).plugin).slice(0, 1) : [],
  listConfigs: async () => rows.configs, getConfig: async () => null, getById: async () => null, updateStatus: async () => null,
}) }));

import { PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { isPluginActivationTimeout, pluginLoader, type PluginRuntimeServices } from "../services/plugin-loader.js";
import { createPluginWorkerManager, type WorkerStartOptions } from "../services/plugin-worker-manager.js";

const KEY = "synthetic-key-that-must-not-show-up", PLUGIN = "fixture.refuses-its-settings";
let root: string, manager: ReturnType<typeof createPluginWorkerManager>;
beforeEach(async () => {
  log.text = "";
  root = await mkdtemp(path.join(tmpdir(), "worker-words-"));
  manager = createPluginWorkerManager();
});
afterEach(async () => { await manager.stopAll(); await rm(root, { recursive: true, force: true }); });

const entrypointPath = path.join(path.dirname(fileURLToPath(import.meta.url)), "fixtures/plugin-worker-refuses-its-settings.fork.cjs");
const manifest: WorkerStartOptions["manifest"] = { id: PLUGIN, apiVersion: 1, version: "1.0.0", displayName: "Refuses", description: "Refuses its settings",
  author: "Test", categories: ["connector"], capabilities: ["ai.providers.provide"], entrypoints: { worker: "worker.cjs" } };
const start = (config: Record<string, unknown>, more: Partial<WorkerStartOptions> = {}) => manager.startWorker(PLUGIN, { entrypointPath, manifest,
  config: { key: KEY, startedBefore: path.join(root, "started"), ...config }, instanceInfo: { instanceId: "test", hostVersion: "1.0.0" },
  apiVersion: 1, hostHandlers: {}, ...more });
/** The error as a log or a debugger would show it: words, data and every cause. */
const shown = (error: unknown) => inspect(error, { depth: 12, showHidden: true });

it.each([[PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, "WORKER_ERROR"], [PLUGIN_RPC_ERROR_CODES.CAPABILITY_DENIED, "CAPABILITY_DENIED"], [4711, "an error of its own"]])(
  "a worker that refuses its settings at the start (%i) is named by its kind, without its words", async (code, kind) => {
    const error = await start({ refuse: "start", code }).then(() => null, (reason: unknown) => reason);
    expect(shown(error)).toContain(`Worker initialize failed for "${PLUGIN}": the worker answered with ${kind}`);
    expect(log.text).toContain("worker initialize failed");
    expect(log.text).toContain(kind);
    expect(shown(error) + log.text).not.toContain(KEY);
  });

it("a refusal that calls itself a timeout is still tried again as one", async () => {
  const error = await start({ refuse: "start", code: PLUGIN_RPC_ERROR_CODES.TIMEOUT }).then(() => null, (reason: unknown) => reason);
  expect(isPluginActivationTimeout(error)).toBe(true);
  expect(shown(error) + log.text).not.toContain(KEY);
});

it("the host's own words stay: a worker that ends at the start", async () => {
  const error = await start({ refuse: "exit" }).then(() => null, (reason: unknown) => reason);
  expect(shown(error)).toMatch(/exited/);
  expect(shown(error)).not.toContain("the worker answered");
});

it.each([[PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, "WORKER_ERROR", "skipped for company"], [PLUGIN_RPC_ERROR_CODES.CROSS_TENANT_CONFIG, "CROSS_TENANT_CONFIG", "replay rejected"]])(
  "a restarted worker that refuses a company's settings (%i) runs on, and the log has no key", async (code, kind, line) => {
    const handle = await start({ refuse: "replay", code }, { autoRestart: true, crashRecovery: { minBackoffMs: 25 } });
    await manager.call(PLUGIN, "configChanged", { companyId: "company", config: { key: KEY } });
    const first = handle.processToken;
    process.kill(handle.diagnostics().pid!, "SIGKILL");
    await vi.waitFor(() => { expect(handle.status).toBe("running"); expect(handle.processToken).not.toBe(first); }, { timeout: 10_000 });
    expect(log.text).toContain(line);
    expect(log.text).toContain(kind);
    expect(log.text).not.toContain(KEY);
  });

it("stored settings that can't be read are logged by the kind of the error, not by its words", async () => {
  const handle = await start({}, { autoRestart: true, crashRecovery: { minBackoffMs: 25 }, loadStoredConfigs: async () => {
    throw Object.assign(new Error(`Failed query: select ...\nparams: ${KEY}`), { code: "57014" });
  } });
  const first = handle.processToken;
  process.kill(handle.diagnostics().pid!, "SIGKILL");
  await vi.waitFor(() => { expect(handle.status).toBe("running"); expect(handle.processToken).not.toBe(first); }, { timeout: 10_000 });
  expect(log.text).toContain("could not refresh stored configs");
  expect(log.text).toContain("could not reload stored configs");
  expect(log.text).toContain("Error 57014");
  expect(log.text).not.toContain(KEY);
});

it.each([[PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, "delivery skipped"], [PLUGIN_RPC_ERROR_CODES.CROSS_TENANT_CONFIG, "delivery rejected"]])(
  "settings that a worker refuses right after the server's own start (%i) are logged without its words", async (code, line) => {
    await mkdir(path.join(root, "plugin"));
    await writeFile(path.join(root, "plugin", "package.json"), JSON.stringify({ name: "fixture-refuses", version: "1.0.0",
      paperclipPlugin: { manifest: "manifest.mjs", worker: "worker.cjs" } }));
    await writeFile(path.join(root, "plugin", "manifest.mjs"), `export default ${JSON.stringify(manifest)};`);
    await copyFile(entrypointPath, path.join(root, "plugin", "worker.cjs"));
    const plugin = { id: PLUGIN, pluginKey: PLUGIN, packageName: "fixture-refuses", packagePath: path.join(root, "plugin"), version: "1.0.0", apiVersion: 1,
      categories: [], status: "ready", lastError: null, installOrder: 1, manifestJson: manifest };
    rows.configs = [{ plugin, companyId: "company", configJson: { key: KEY, code, refuse: true } }];
    const nothing = new Proxy({}, { get: (_target, name) => name === "then" ? undefined : async () => undefined });
    const loader = pluginLoader({} as never, { localPluginDir: root, enableLocalFilesystem: false, enableNpmDiscovery: false }, {
      workerManager: manager, lifecycleManager: nothing, eventBus: nothing, jobScheduler: nothing, jobStore: nothing, toolDispatcher: nothing,
      buildHostHandlers: () => ({}), instanceInfo: { instanceId: "test", hostVersion: "1.0.0" } } as unknown as PluginRuntimeServices);
    const result = await loader.loadAll();
    expect(log.text, JSON.stringify(result.results.map(entry => entry.error))).toContain(line);
    expect(log.text).toContain(`"code":${code}`);
    expect(log.text).not.toContain(KEY);
  });

import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import type { Db } from "@paperclipai/db";
import type { Environment } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { crossProcessWorkEnabled, registerCrossProcessWorkTopic } from "./cross-process-work.js";
import { parseEnvironmentDriverConfig } from "./environment-config.js";
import { resolvePluginSandboxProviderDriverByKey } from "./plugin-environment-driver.js";
import type { PluginLoader } from "./plugin-loader.js";
import { announcePluginManifestChange } from "./plugin-manifest-revision.js";
import { pluginRegistryService } from "./plugin-registry.js";
import type { PluginWorkerManager } from "./plugin-worker-manager.js";
import { PLUGIN_WORKER_SYNC_TOPIC } from "./plugin-worker-sync-notifications.js";
import { PluginWorkerUnavailableError } from "./plugin-worker-unavailable-error.js";
import { isBuiltinSandboxProvider } from "./sandbox-provider-runtime.js";

const PLUGIN_WORKER_PRE_LEASE_WAIT_MS = 2_000;
const runtimes = new WeakMap<PluginWorkerManager, Pick<PluginLoader, "isRuntimeCurrent" | "reconcileRuntime">>();

export function startPluginWorkerSync(db: Db, manager: PluginWorkerManager, loader: PluginLoader): () => void {
  if (!crossProcessWorkEnabled()) return () => {};
  const unregister = registerCrossProcessWorkTopic(db, PLUGIN_WORKER_SYNC_TOPIC, {
    roles: ["api", "controller"], payload: "batch",
  });
  runtimes.set(manager, loader);
  const known = new Set<string>();
  let stopped = false;
  const unsubscribe = subscribeDatabaseWork(db, PLUGIN_WORKER_SYNC_TOPIC, (event, hints) => {
    if (event !== "settled") return;
    void reconcile(hints).catch(err => logger.warn({ err }, "Could not reconcile local plugin workers"));
  });

  async function reconcile(hints: ReadonlySet<string> | undefined) {
    const changed = new Map<string, Set<string>>();
    if (hints) {
      for (const hint of hints) {
        const { pluginId, companyId } = JSON.parse(hint) as { pluginId?: unknown; companyId?: unknown };
        if (typeof pluginId !== "string") continue;
        const companies = changed.get(pluginId) ?? new Set<string>();
        if (typeof companyId === "string") companies.add(companyId);
        changed.set(pluginId, companies);
      }
    } else {
      const registry = await pluginRegistryService(db).list();
      for (const id of known) changed.set(id, new Set());
      for (const row of registry) changed.set(row.id, new Set());
    }
    if (stopped || changed.size === 0) return;
    announcePluginManifestChange();
    await Promise.all([...changed].map(async ([pluginId, companies]) => {
      known.add(pluginId);
      const active = await loader.reconcileRuntime(pluginId, hints ? (companies.size ? companies : undefined) : "all");
      if (!active) known.delete(pluginId);
    }));
  }

  return () => {
    stopped = true;
    unsubscribe();
    unregister();
    runtimes.delete(manager);
  };
}

export async function prepareEnvironmentPluginWorker(
  db: Db,
  environment: Environment | null,
  manager: PluginWorkerManager | undefined,
  signal: AbortSignal,
): Promise<{ pending: Promise<boolean> } | null> {
  const runtime = manager && runtimes.get(manager);
  if (!runtime || (environment?.driver !== "sandbox" && environment?.driver !== "plugin")) return null;
  const config = parseEnvironmentDriverConfig(environment);
  if (config.driver !== "sandbox" && config.driver !== "plugin") return null;
  const registry = pluginRegistryService(db);
  const readPlugin = config.driver === "plugin"
    ? async () => {
        const row = await registry.getByKey(config.config.pluginKey);
        return row?.manifestJson.environmentDrivers?.some(driver => driver.driverKey === config.config.driverKey) ? row : null;
      }
    : isBuiltinSandboxProvider(config.config.provider) ? null
      : async () => (await resolvePluginSandboxProviderDriverByKey({ db, driverKey: config.config.provider,
        workerManager: manager, preferReady: true }))?.plugin ?? null;
  if (!readPlugin) return null;
  const plugin = await readPlugin();
  if (plugin?.status === "ready" && runtime.isRuntimeCurrent(plugin)) return null;
  if (plugin?.status === "ready") {
    const pending = runtime.reconcileRuntime(plugin.id).catch(err => {
      logger.warn({ err, pluginId: plugin.id }, "Could not prepare local environment plugin worker");
      return false;
    });
    let timeout: ReturnType<typeof setTimeout> | undefined;
    let abort!: () => void;
    try {
      signal.throwIfAborted();
      if (await Promise.race([pending, new Promise<boolean>(resolve => {
        timeout = setTimeout(() => resolve(false), PLUGIN_WORKER_PRE_LEASE_WAIT_MS);
        abort = () => resolve(false);
        signal.addEventListener("abort", abort, { once: true });
      })])) return null;
    } finally {
      clearTimeout(timeout);
      if (abort) signal.removeEventListener("abort", abort);
    }
    signal.throwIfAborted();
    const latest = await readPlugin();
    if (latest?.status === "ready") return { pending };
    if (latest && latest.status !== "disabled" && latest.status !== "uninstalled") return null;
  } else if (plugin && plugin.status !== "disabled" && plugin.status !== "uninstalled") {
    return null;
  }
  throw new PluginWorkerUnavailableError({ pluginId: plugin?.id ?? "unknown", workerStatus: null,
    message: `The add-on for environment "${environment.name}" is not installed or enabled.` });
}

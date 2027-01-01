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
const MAX_PENDING_PLUGIN_HINTS = 128;
const runtimes = new WeakMap<PluginWorkerManager, Pick<PluginLoader, "isRuntimeCurrent" | "isRuntimeStartLate" | "reconcileRuntime">>();

export function startPluginWorkerSync(db: Db, manager: PluginWorkerManager, loader: PluginLoader): () => void {
  if (!crossProcessWorkEnabled()) return () => {};
  const unregister = registerCrossProcessWorkTopic(db, PLUGIN_WORKER_SYNC_TOPIC, {
    roles: ["api", "controller"], payload: "batch",
  });
  runtimes.set(manager, loader);
  let stopped = false;
  let pending: Set<string> | "all" | undefined;
  let running: Promise<void> | undefined;

  function startPendingPass() {
    if (stopped || running || !pending) return;
    running = Promise.resolve().then(async () => {
      while (!stopped && pending) {
        const hints = pending;
        pending = undefined;
        await reconcile(hints === "all" ? undefined : hints)
          .catch(err => logger.warn({ err }, "Could not reconcile local plugin workers"));
      }
    }).finally(() => {
      running = undefined;
      startPendingPass();
    });
  }

  const unsubscribe = subscribeDatabaseWork(db, PLUGIN_WORKER_SYNC_TOPIC, (event, hints) => {
    if (event !== "settled" || stopped) return;
    if (!hints) pending = "all";
    else if (pending !== "all") {
      pending ??= new Set();
      for (const hint of hints) {
        pending.add(hint);
        if (pending.size > MAX_PENDING_PLUGIN_HINTS) {
          pending = "all";
          break;
        }
      }
    }
    startPendingPass();
  });

  async function reconcile(hints: ReadonlySet<string> | undefined) {
    const changed = new Map<string, Set<string>>();
    if (hints) {
      for (const hint of hints) {
        let parsed: { pluginId?: unknown; companyId?: unknown } | null;
        try { parsed = JSON.parse(hint); } catch { continue; }
        if (typeof parsed?.pluginId !== "string") continue;
        const { pluginId, companyId } = parsed;
        const companies = changed.get(pluginId) ?? new Set<string>();
        if (typeof companyId === "string") companies.add(companyId);
        changed.set(pluginId, companies);
      }
    } else {
      const registry = await pluginRegistryService(db).list();
      for (const id of loader.runtimePluginIds()) changed.set(id, new Set());
      for (const row of registry) changed.set(row.id, new Set());
    }
    if (stopped || changed.size === 0) return;
    announcePluginManifestChange();
    await Promise.all([...changed].map(([pluginId, companies]) =>
      loader.reconcileRuntime(pluginId, hints ? (companies.size ? companies : undefined) : "all")
        .catch(err => logger.warn({ err, pluginId }, "Could not reconcile local plugin worker"))));
  }

  return () => {
    stopped = true;
    pending = undefined;
    unsubscribe();
    unregister();
    runtimes.delete(manager);
  };
}

/** Fork: a run that this server takes up from another one keeps its claim and can't go back to the queue, so it waits here
 * for at most two starts of the add-on. A worker that is up is never asked to start
 * anew: a turn may be at work through it. */
export async function awaitEnvironmentPluginWorker(...[db, environment, manager, signal]: Parameters<typeof prepareEnvironmentPluginWorker>) {
  for (let start = 0; start < 2; start++) {
    const wait = await prepareEnvironmentPluginWorker(db, environment, manager, signal, true);
    if (!wait) return;
    let abort!: () => void;
    const aborted = new Promise<void>(resolve => { abort = resolve; signal.addEventListener("abort", abort, { once: true }); });
    try { await Promise.race([wait.pending, aborted]); } finally { signal.removeEventListener("abort", abort); }
    signal.throwIfAborted();
  }
}

export async function prepareEnvironmentPluginWorker(
  db: Db,
  environment: Environment | null,
  manager: PluginWorkerManager | undefined,
  signal: AbortSignal,
  onlyWhenDown = false,
): Promise<{ pending: Promise<boolean>; stillTrying: () => boolean } | null> {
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
  if (plugin?.status === "ready" && (onlyWhenDown ? manager.isRunning(plugin.id) : runtime.isRuntimeCurrent(plugin))) return null;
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
    if (latest?.status === "ready") return { pending, stillTrying: () => runtime.isRuntimeStartLate(plugin.id) };
    if (latest && latest.status !== "disabled" && latest.status !== "uninstalled") return null;
  } else if (plugin && plugin.status !== "disabled" && plugin.status !== "uninstalled") {
    return null;
  }
  throw new PluginWorkerUnavailableError({ pluginId: plugin?.id ?? "unknown", workerStatus: null,
    message: `The add-on for environment "${environment.name}" is not installed or enabled.` });
}

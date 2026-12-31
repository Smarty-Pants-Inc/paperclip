import type { PluginWorkerManager } from "./plugin-worker-manager.js";
import { getSandboxProvider } from "./sandbox-provider-runtime.js";

/** Only live discovery can distinguish a provider without stop from one whose worker is restarting.
 * An ordinary teardown retry can resolve a reinstalled driver by key. Check the worker
 * actually selected for destroy; a stop still uses only its recorded installation. */
export function sandboxStopCapability(lease: { provider: string | null; metadata?: Record<string, unknown> | null },
  workers?: Pick<PluginWorkerManager, "getWorker"> & Partial<Pick<PluginWorkerManager, "isRunning">>,
  resolvedId?: string): "supported" | "unsupported" | "unknown" {
  const provider = lease.provider ?? lease.metadata?.provider;
  const builtin = typeof provider === "string" && !lease.metadata?.sandboxProviderPlugin && getSandboxProvider(provider);
  if (builtin) return builtin.stopLease ? "supported" : "unsupported";
  const pinned = lease.metadata?.pluginId;
  const pluginId = resolvedId ?? pinned;
  if (typeof pluginId !== "string" || !pluginId) return "unknown";
  const worker = workers?.getWorker?.(pluginId);
  if (!worker?.supportedMethods?.length || !(workers?.isRunning?.(pluginId) ?? worker.status === "running")) return "unknown";
  return worker.supportedMethods.includes("environmentStopLease") ? "supported" : "unsupported";
}

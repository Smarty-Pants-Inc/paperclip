import { crossProcessWorkEnabled, publishCrossProcessWorkBatch } from "./cross-process-work.js";

export const PLUGIN_WORKER_SYNC_TOPIC = "plugin-worker-sync";

export function notifyPluginWorkerSync(tx: object, pluginId: string, companyId?: string): Promise<void> {
  if (!crossProcessWorkEnabled()) return Promise.resolve();
  return publishCrossProcessWorkBatch(tx, PLUGIN_WORKER_SYNC_TOPIC, [JSON.stringify({ pluginId, companyId })]);
}

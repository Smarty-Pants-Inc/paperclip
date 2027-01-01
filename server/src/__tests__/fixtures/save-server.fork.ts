// Fork: a server of its own process that does what every server does from time to time: it tries again to end runs whose result could not be
// fetched, it ends the claims of servers that are gone, and it saves the files that runs left behind. The sandbox provider lives with the test, as any plug-in worker lives beside a server.
import { createDb, type Db } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { heartbeatService } from "../../services/heartbeat.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { recheckSettlingKinds } from "../../services/recovery/ownership-invariant-report.js";
import { reconcileRetainedWorkspaces } from "../../services/workspace-recovery.js";

type Reply = { reply: number; value?: unknown; error?: { code: number; message: string } };
const answers = new Map<number, (reply: Reply) => void>();
let sent = 0;
const call = (_plugin: string, method: string, params: unknown) => new Promise<unknown>((resolve, reject) => {
  const id = ++sent;
  answers.set(id, ({ value, error }) => error ? reject(new JsonRpcCallError(error)) : resolve(value));
  process.send!({ call: id, method, params });
});
const supportedMethods = JSON.parse(process.env.SAVE_SERVER_METHODS!) as string[];
const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }), call } as unknown as PluginWorkerManager;
const db = createDb(process.env.DATABASE_URL!) as unknown as Db;
const heartbeat = heartbeatService(db, { pluginWorkerManager }), runtime = environmentRuntimeService(db, { pluginWorkerManager });

process.on("message", (message: Reply | "pass") => {
  if (message !== "pass") {
    answers.get(message.reply)?.(message);
    answers.delete(message.reply);
    return;
  }
  void (async () => {
    await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await heartbeat.drainActiveRunExecutions();
    await recheckSettlingKinds(db);
    await Promise.all(await reconcileRetainedWorkspaces(db, runtime, async () => undefined, true) ?? []);
    await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
  })().then(() => process.send!({ passed: true }), error => process.send!({ passed: true, error: String(error?.stack ?? error) }));
});
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });

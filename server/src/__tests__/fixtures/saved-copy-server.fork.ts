// Fork: a server in a process of its own, as a deployment runs one: it answers the board over HTTP, does the work of the cleanup when it is told
// to, and writes its log as JSON to its standard output. The sandbox provider lives with the test, as any plug-in worker lives beside a server.
import express from "express";
import { createDb, type Db } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { errorHandler } from "../../middleware/index.js";
import { environmentRoutes } from "../../routes/environments.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { heartbeatService } from "../../services/heartbeat.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { registerDbPluginWorkerManager } from "../../services/plugin-worker-registry.js";
import { settleOwnableKind } from "../../services/recovery/ownership-invariant-report.js";

type Runtime = ReturnType<typeof environmentRuntimeService>;
export type SavedCopyServerWork = { settle?: true; sweep?: true; finish?: Parameters<Runtime["destroyReusableSandboxLeases"]>[0];
  start?: Parameters<Runtime["acquireRunLease"]>[0] };
type Reply = { reply: number; value?: unknown; error?: string };

const answers = new Map<number, (reply: Reply) => void>();
let sent = 0;
const call = (_plugin: string, method: string, params: unknown) => new Promise<unknown>((resolve, reject) => {
  const id = ++sent;
  answers.set(id, ({ value, error }) => error ? reject(new JsonRpcCallError({ code: -32000, message: error })) : resolve(value));
  process.send!({ call: id, method, params });
});
const supportedMethods = JSON.parse(process.env.SAVED_COPY_SERVER_METHODS!) as string[];
const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }), call } as unknown as PluginWorkerManager;
const db = createDb(process.env.DATABASE_URL!) as unknown as Db;
registerDbPluginWorkerManager(db, pluginWorkerManager);
const runtime = environmentRuntimeService(db, { pluginWorkerManager }), heartbeat = heartbeatService(db, { pluginWorkerManager, environmentRuntime: runtime });

const app = express();
app.use((req, _res, next) => { Object.assign(req, { actor: { type: "board", userId: "owner", source: "local_implicit" } }); next(); });
app.use("/api", environmentRoutes(db, { pluginWorkerManager, retryPendingEnvironmentCleanup: input => heartbeat.sweepPendingCleanupLeases({ environmentRetry: input }) }));
app.use(errorHandler);
const server = app.listen(0, "127.0.0.1", () => process.send!({ port: (server.address() as { port: number }).port }));

process.on("message", (message: Reply | { ask: number; work: SavedCopyServerWork }) => {
  if ("reply" in message) {
    answers.get(message.reply)?.(message);
    answers.delete(message.reply);
    return;
  }
  void (async () => {
    const { finish, start, settle, sweep } = message.work;
    if (finish) await runtime.destroyReusableSandboxLeases(finish);
    if (start) await runtime.acquireRunLease(start);
    if (settle) await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    if (sweep) await heartbeat.sweepPendingCleanupLeases();
  })().then(() => undefined, error => String(error?.stack ?? error))
    // In the log's own stream, so all that the work logged stands before it.
    .then(error => process.stdout.write(`${JSON.stringify({ asked: message.ask, error })}\n`));
});
process.on("disconnect", () => process.exit(0));

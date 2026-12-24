// Fork: a server of its own process, for a session that another server holds. It has its own memory, boot id, state
// directory and home, and shares the database, the object storage and the sandbox provider with the server of the test.
import { createServer } from "node:http";
import { createDb, type Db } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { createQueuedCommentQueue } from "../../modules/wake-queue/index.js";
import { setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { deploymentNotifications } from "../../services/deployment-notifications.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { crossProcessWorkEnabled } from "../../services/cross-process-work.js";
import { joinSplitServers } from "../helpers/split-server.fork.js";
import { reconcileRetainedWorkspaces } from "../../services/workspace-recovery.js";

type Reply = { reply: number; value?: unknown; error?: { code: number; message: string } };
const answers = new Map<number, (reply: Reply) => void>();
let sent = 0;
/** The provider's worker lives with the test: each call goes there, as to any plug-in worker. */
const call = (plugin: string, method: string, params: unknown) => new Promise<unknown>((resolve, reject) => {
  const id = ++sent;
  answers.set(id, ({ value, error }) => error ? reject(new JsonRpcCallError(error)) : resolve(value));
  process.send!({ call: id, plugin, method, params });
});
const supportedMethods = JSON.parse(process.env.SERVER_PROCESS_METHODS!) as string[];
const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }), call } as unknown as PluginWorkerManager;

const server = createServer();
registerLocalRuntimeApiServer(server);
await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
setupRunnerPrpWebSocketServer(server);
const db = createDb(process.env.DATABASE_URL!) as unknown as Db;
await deploymentNotifications(db, createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => console.error(error) }),
  { directDatabaseUrl: process.env.DATABASE_URL! }).ready();
registerAssignedMcpGateway(db, createToolGatewayService(db));
const heartbeat = heartbeatService(db, { pluginWorkerManager });
if (crossProcessWorkEnabled()) await joinSplitServers(db, process.env.DATABASE_URL!);

type Press = Parameters<ReturnType<typeof createQueuedCommentQueue>["steerQueuedComment"]>;
process.on("message", (message: Reply | { ask: number; wake: Parameters<typeof heartbeat.wakeup> } | { ask: number; press: Press } | { ask: number; takesOver: true } | { ask: number; recover: true }) => {
  if ("reply" in message) {
    answers.get(message.reply)?.(message);
    answers.delete(message.reply);
    return;
  }
  void (async () => {
    if ("press" in message) return void await createQueuedCommentQueue(db, {} as never).steerQueuedComment(...message.press);
    if ("recover" in message) {
      await Promise.all(await reconcileRetainedWorkspaces(db, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, true) ?? []);
      return;
    }
    if ("takesOver" in message) await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    else await heartbeat.wakeup(...message.wake);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
  })().then(() => process.send!({ asked: message.ask }), error => process.send!({ asked: message.ask, error: String(error?.stack ?? error) }));
});
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });

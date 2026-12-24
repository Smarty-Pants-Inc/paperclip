// Fork: a server of its own process that a test can stop as a deployment stops one (SIGTERM), or kill. Its own memory, boot id, state
// directory and home; the database, the object storage and the sandbox provider are shared with the servers beside it. With
// PAPERCLIP_CROSS_PROCESS_WORK=true it shares their work too.
import { createServer } from "node:http";
import { createDb, type Db } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { crossProcessWorkEnabled } from "../../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { deploymentNotifications } from "../../services/deployment-notifications.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { closeWarmNativeSessionsForEnvironment } from "../../services/native-runtime/native-session-executor.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { shareWork } from "../helpers/shared-work.fork.js";

type Reply = { reply: number; value?: unknown; error?: { code: number; message: string } };
const answers = new Map<number, (reply: Reply) => void>();
let sent = 0;
/** The provider's worker lives with the test: each call goes there, as to any plug-in worker. */
const call = (plugin: string, method: string, params: unknown) => new Promise<unknown>((resolve, reject) => {
  const id = ++sent;
  answers.set(id, ({ value, error }) => error ? reject(new JsonRpcCallError(error)) : resolve(value));
  process.send!({ call: id, plugin, method, params });
});
process.on("message", (message: Partial<Reply>) => {
  if (message.reply === undefined) return;
  answers.get(message.reply)?.(message as Reply);
  answers.delete(message.reply);
});
const supportedMethods = JSON.parse(process.env.SERVER_PROCESS_METHODS!) as string[];
const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }), call } as unknown as PluginWorkerManager;

const url = process.env.DATABASE_URL!, server = createServer();
registerLocalRuntimeApiServer(server);
await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
setupRunnerPrpWebSocketServer(server);
const db = createDb(url) as unknown as Db;
await deploymentNotifications(db, createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => console.error(error) }),
  { directDatabaseUrl: url }).ready();
registerAssignedMcpGateway(db, createToolGatewayService(db));
// A heartbeat that is made while servers share their work first waits for the table of plug-ins that index.ts keeps. This process has none.
const mode = process.env.PAPERCLIP_CROSS_PROCESS_WORK, shares = crossProcessWorkEnabled();
delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
const heartbeat = heartbeatService(db, { pluginWorkerManager });
if (mode !== undefined) process.env.PAPERCLIP_CROSS_PROCESS_WORK = mode;
let takesWork = true;
const leave = shares ? await shareWork(db, url, heartbeat, () => takesWork) : async () => undefined;

export type Asked = { wake: Parameters<typeof heartbeat.wakeup> } | { pass: number } | { takesOver: true } | { idle: string };
async function asked(what: Asked) {
  if ("idle" in what) return void await closeWarmNativeSessionsForEnvironment({ db, environmentId: what.idle, reason: "idle expiry" });
  if ("wake" in what) await heartbeat.wakeup(...what.wake);
  else await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
  if ("pass" in what) {
    const { environmentRuntimeService } = await import("../../services/environment-runtime.js");
    const { reconcileRetainedWorkspaces } = await import("../../services/workspace-recovery.js");
    const { deliverReconciledExecutions, settleUnrecoverableExecutions } = await import("../../services/execution-recovery-resolution.js");
    // Files whose saving had to wait after a failed run are taken up again (workspace-recovery-work.ts).
    await Promise.all(await reconcileRetainedWorkspaces(db, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, true) ?? []);
    const now = new Date(Date.now() + what.pass);
    await settleUnrecoverableExecutions(db, now);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.promoteDueScheduledRetries(now);
  }
  await heartbeat.resumeQueuedRuns();
}
process.on("message", (message: { ask: number } & Asked) => {
  if (message.ask === undefined) return;
  void asked(message).then(() => process.send!({ asked: message.ask }), error => process.send!({ asked: message.ask, error: String(error?.stack ?? error) }));
});
// As index.ts stops a server: the live runs are handed over first, then this server takes nothing more, and what is left is drained.
process.once("SIGTERM", () => void (async () => {
  const handedOver = heartbeat.handOffNativeRunsForShutdown("SIGTERM");
  takesWork = false;
  await handedOver;
  await heartbeat.closeIdleWarmSessionsForShutdown();
  await heartbeat.drainRunningRunsForShutdown("SIGTERM");
  await Promise.race([heartbeat.drainActiveRunExecutions(), new Promise(resolve => setTimeout(resolve, 30_000))]);
  await leave();
})().catch(error => console.error(error)).finally(() => process.exit(0)));
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });

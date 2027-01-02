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
import { keptPredecessorStop } from "../../services/environment-run-orchestrator.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { crossProcessWorkEnabled } from "../../services/cross-process-work.js";
import { startBackgroundWork } from "../helpers/server-background-work.fork.js";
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
// Before anything asks: the work that this server takes over at its start can already be a question to the provider.
process.on("message", (message: Partial<Reply>) => {
  if (message.reply === undefined) return;
  answers.get(message.reply)?.(message as Reply);
  answers.delete(message.reply);
});
const supportedMethods = JSON.parse(process.env.SERVER_PROCESS_METHODS!) as string[];
const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }), call } as unknown as PluginWorkerManager;

// A test that shortens this wait in its own process says it here too.
if (process.env.TEST_KEPT_STOP_WAIT_MS) keptPredecessorStop.waitMs = Number(process.env.TEST_KEPT_STOP_WAIT_MS);
const server = createServer();
registerLocalRuntimeApiServer(server);
await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
setupRunnerPrpWebSocketServer(server);
const db = createDb(process.env.DATABASE_URL!) as unknown as Db;
await deploymentNotifications(db, createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => console.error(error) }),
  { directDatabaseUrl: process.env.DATABASE_URL! }).ready();
registerAssignedMcpGateway(db, createToolGatewayService(db));
// A queue that is made in the mode in which servers share their work first waits for the table of plug-ins that index.ts keeps. This process has none.
const mode = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
if (process.env.SERVER_PROCESS_SHARES_WORK) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
const heartbeat = heartbeatService(db, { pluginWorkerManager });
if (process.env.SERVER_PROCESS_SHARES_WORK) {
  if (mode !== undefined) process.env.PAPERCLIP_CROSS_PROCESS_WORK = mode;
  let sharing: Promise<() => Promise<void>> | undefined;
  const share = () => sharing ??= import("../helpers/shared-server-work.fork.js").then(work => work.startSharedServerWork(db, heartbeat, pluginWorkerManager, process.env.DATABASE_URL!));
  if (process.env.SERVER_PROCESS_SHARES_WORK !== "later") await share();
  process.on("message", (message: { beginSharing?: boolean; endSharing?: boolean }) => {
    if (message.beginSharing) void share().then(() => process.send!({ sharing: "begun" }));
    if (message.endSharing) void Promise.resolve(sharing).then(end => end?.()).then(() => process.send!({ sharing: "ended" }));
  });
} else if (crossProcessWorkEnabled()) await joinSplitServers(db, process.env.DATABASE_URL!, heartbeat);

type Comment = { owner: string; companyId: string; issueId: string; body: string };
type Press = Parameters<ReturnType<typeof createQueuedCommentQueue>["steerQueuedComment"]>;
process.on("message", (message: { beginSharing: boolean } | { endSharing: boolean } | Reply | { ask: number; wake?: Parameters<typeof heartbeat.wakeup> } | { ask: number; press: Press } | { ask: number; takesOver: true } | { ask: number; comment: Comment } | { ask: number; drain: true } | { ask: number; recover: true } | { ask: number; works: true } | { ask: number; releasesWaiting: string }) => {
  if ("beginSharing" in message || "endSharing" in message || "reply" in message) return;
  void (async () => {
    if ("drain" in message) return heartbeat.drainActiveRunExecutions();
    if ("comment" in message) {
      const { sandboxBoard } = await import("../helpers/sandbox-board.fork.js");
      await sandboxBoard(db, pluginWorkerManager, message.comment).comment(message.comment.body);
      return;
    }
    if ("press" in message) return void await createQueuedCommentQueue(db, {} as never).steerQueuedComment(...message.press);
    if ("works" in message) return void await startBackgroundWork(db, heartbeat, pluginWorkerManager);
    if ("recover" in message) {
      await Promise.all(await reconcileRetainedWorkspaces(db, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, true) ?? []);
      return;
    }
    if ("takesOver" in message) await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    else if ("releasesWaiting" in message) await heartbeat.resumeDeferredExecutionReceipts({ companyId: message.releasesWaiting });
    else if (!message.wake) return void await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    else await heartbeat.wakeup(...message.wake);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
  })().then(() => process.send!({ asked: message.ask }), error => process.send!({ asked: message.ask, error: String(error?.stack ?? error) }));
});
if (process.env.SERVER_PROCESS_SANDBOX_CLOCK) (await import("../helpers/faster-sandbox-clock.fork.js")).fasterSandboxClock(Number(process.env.SERVER_PROCESS_SANDBOX_CLOCK));
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });

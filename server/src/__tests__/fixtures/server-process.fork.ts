// Fork: a server of its own process, for a session that another server holds. It has its own memory, boot id, state
// directory and home, and shares the database, the object storage and the sandbox provider with the server of the test.
import { createServer } from "node:http";
import { createDb, type Db } from "@paperclipai/db";
import express from "express";
import request from "supertest";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { errorHandler } from "../../middleware/index.js";
import { setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { agentRoutes } from "../../routes/agents.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { deploymentNotifications } from "../../services/deployment-notifications.js";
import { keptPredecessorStop } from "../../services/environment-run-orchestrator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { registerNativeCancellationDelivery } from "../../services/native-runtime/native-cancellation-delivery.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";
import { registerBoardQueuedCommentSteering } from "../../modules/wake-queue/index.js";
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
const heartbeat = heartbeatService(db, { pluginWorkerManager });
// Beside its work it carries out a Stop that another server wrote down for a run of its own.
if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") await shareWork(db, process.env.DATABASE_URL!, heartbeat, undefined, work => Promise.all([
  registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready, registerBoardQueuedCommentSteering(db, work).ready]));

/** The board's own Stop route on this server, as the signed-in person. */
async function stop({ companyId, userId, runId }: { companyId: string; userId: string; runId: string }) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false } as never;
    next();
  });
  app.use("/api", agentRoutes(db));
  app.use(errorHandler);
  const { status, body } = await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({});
  return { status, code: body?.code ?? null };
}

process.on("message", (message: Reply | { ask: number; wake: Parameters<typeof heartbeat.wakeup> }
  | { ask: number; stopCompany: string; owner: string } | { ask: number; stop: Parameters<typeof stop>[0] }) => {
  if ("reply" in message) {
    answers.get(message.reply)?.(message);
    answers.delete(message.reply);
    return;
  }
  if ("stop" in message) {
    void stop(message.stop).then(value => process.send!({ asked: message.ask, value }),
      error => process.send!({ asked: message.ask, error: String(error?.stack ?? error) }));
    return;
  }
  void (async () => {
    if ("stopCompany" in message) {
      const { emergencyButton } = await import("../helpers/emergency-stop-board.fork.js");
      return emergencyButton(db, message.stopCompany, message.owner)("emergency-stop");
    }
    await heartbeat.wakeup(...message.wake);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
  })().then(() => process.send!({ asked: message.ask }), error => process.send!({ asked: message.ask, error: String(error?.stack ?? error) }));
});
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });

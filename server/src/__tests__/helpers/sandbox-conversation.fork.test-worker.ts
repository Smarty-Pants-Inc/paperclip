// Fork: a disposable server process for sandbox-conversation.fork.ts. The parent owns the database and the sandbox provider.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { and, asc, eq } from "drizzle-orm";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { redactSensitiveText } from "../../redaction.js";
import type { WarmNativeSessionCloseResult } from "../../services/native-runtime/native-session-executor.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";

type Run = { id: string; status: string; errorCode: string | null };
export type Controller = {
  wake(): Promise<Run>;
  /** The task is done, and what the board's route then does with its sandboxes. */
  finish(): Promise<void>;
  /** The task's owner says it, or this other person. */
  say(words: string, by?: string): Promise<Run>;
  /** The last run's own next try, without its wait. */
  retry(): Promise<Run>;
  /** From now on this server shares its work with others through the database. */
  shareWork(): Promise<void>;
  /** One round of what every server does again and again. */
  round(): Promise<void>;
  /** The person's Stop of the run at work. */
  stop(): Promise<Run>;
  /** The idle close of the task's environment. */
  pause(): Promise<WarmNativeSessionCloseResult>;
  /** Serves the board's task and agent routes from this process, signed in as the owner. Returns the address. */
  serve(): Promise<string>;
  /** The person's own Reset of the saved conversation. */
  reset(): Promise<void>;
};
type Message = { id: string; name?: string; args: unknown[]; result?: unknown; error?: string };
type Port = { send?(message: Message): unknown; on(event: "message", listener: (message: any) => void): unknown };

/** Calls in both directions between the two processes. */
export function channel(port: Port, handle: (name: string, args: any[]) => Promise<unknown>) {
  const asked = new Map<string, { resolve(value: any): void; reject(error: Error): void }>();
  port.on("message", async (message: Message) => {
    if (message.name) {
      const answer = await handle(message.name, message.args).then(result => ({ result }),
        error => ({ error: redactSensitiveText(error instanceof Error ? error.message : String(error)) }));
      port.send!({ id: message.id, args: [], ...answer });
      return;
    }
    const { resolve, reject } = asked.get(message.id)!;
    asked.delete(message.id);
    if (message.error === undefined) resolve(message.result); else reject(new Error(message.error));
  });
  return (name: string, ...args: unknown[]) => new Promise<any>((resolve, reject) => {
    const id = randomUUID();
    asked.set(id, { resolve, reject });
    port.send!({ id, name, args });
  });
}

async function controller(ids: { companyId: string; agentId: string; issueId: string; owner: string; environmentId: string },
  provider: (method: string, params: unknown) => Promise<unknown>): Promise<Controller> {
  const { companyId, agentId, issueId, owner, environmentId } = ids;
  const [{ heartbeatService }, { registerAssignedMcpGateway }, { createToolGatewayService }, { closeWarmNativeSessionsForEnvironment },
    { registerLocalRuntimeApiServer }] = await Promise.all([
    import("../../services/heartbeat.js"), import("../../services/native-runtime/assigned-mcp-tools.js"), import("../../services/tool-gateway.js"),
    import("../../services/native-runtime/native-session-executor.js"), import("../../runtime-api.js")]);
  const api = createServer();
  registerLocalRuntimeApiServer(api);
  await new Promise<void>(resolve => api.listen(0, "127.0.0.1", resolve));
  const db = createDb(process.env.DATABASE_URL!) as unknown as Db;
  registerAssignedMcpGateway(db, createToolGatewayService(db));
  const supportedMethods = ["environmentAcquireLease", "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease",
    "environmentStopLease", "environmentInspectLease", "environmentRealizeWorkspace", "environmentExecute", "environmentSyncIn",
    "environmentSyncOut", "environmentRunnerIngressEndpoint"];
  const pluginWorkerManager = { isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }),
    call: (_plugin: string, method: string, params: unknown) => provider(method, params).catch((error: Error) => {
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: redactSensitiveText(error.message) });
    }) } as unknown as PluginWorkerManager;
  const heartbeat = heartbeatService(db, { pluginWorkerManager });
  const settled = async (): Promise<Run> => {
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const { id, status, errorCode } = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId))).orderBy(asc(heartbeatRuns.createdAt))).at(-1)!;
    return { id, status, errorCode };
  };
  return {
    async finish() {
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const { environmentRuntimeService } = await import("../../services/environment-runtime.js");
      await environmentRuntimeService(db, { pluginWorkerManager }).destroyReusableSandboxLeases({ companyId, issueId, failureReason: "issue_terminal_done" });
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    },
    async wake() {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return settled();
    },
    async say(words, by) {
      const author = by ?? owner;
      // The person's words reopen the finished task, as the board's own route does.
      await db.update(issues).set({ status: "in_progress", completedAt: null })
        .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: author, body: words }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: author, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return settled();
    },
    async retry() {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, (await settled()).id)));
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      return settled();
    },
    async stop() {
      const [{ id }] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "running"))) as [{ id: string }];
      const run = await heartbeat.cancelRun(id, "Cancelled by a user", { cancellationRequestId: randomUUID(), cancellationRequestedByUserId: owner,
        resultJson: { cancelledByActorType: "user", cancelledByUserId: owner } });
      return { id, status: run!.status, errorCode: run!.errorCode };
    },
    shareWork: async () => { await (await import("./cross-process-server.fork.js")).crossProcessServer(db, process.env.DATABASE_URL!, heartbeat); },
    async round() {
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 5 * 60_000 });
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await heartbeat.resumeQueuedRuns();
    },
    reset: async () => { await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId }); },
    pause: () => closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" }),
    async serve() {
      const [{ default: express }, { agentRoutes }, { issueRoutes }, { errorHandler }, { getStorageService }] = await Promise.all([
        import("express"), import("../../routes/agents.js"), import("../../routes/issues.js"), import("../../middleware/error-handler.js"),
        import("../../storage/index.js")]);
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", userId: owner, source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never;
        next();
      });
      app.use("/api", agentRoutes(db, { pluginWorkerManager }), issueRoutes(db, getStorageService(), { pluginWorkerManager }));
      app.use(errorHandler);
      const server = createServer(app);
      await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
      return `http://127.0.0.1:${(server.address() as { port: number }).port}`;
    },
  };
}

if (process.send && process.argv[1] === import.meta.filename) {
  let started: Controller | undefined;
  const ask = channel(process as Port, async (name, args) => {
    if (name === "start") { started = await controller(args[0], (method, params) => ask(method, params)); return; }
    return (started![name as keyof Controller] as (...args: unknown[]) => Promise<unknown>)(...args);
  });
}

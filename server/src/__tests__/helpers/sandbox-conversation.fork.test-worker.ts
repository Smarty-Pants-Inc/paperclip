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
  say(words: string): Promise<Run>;
  /** The last run's own next try, without its wait. */
  retry(): Promise<Run>;
  /** The idle close of the task's environment. */
  pause(): Promise<WarmNativeSessionCloseResult>;
  /** Everything that the server does by itself, once. */
  pass(): Promise<string[]>;
  /** Starts all of the server's own passes, as its start does. Returns their names. */
  work(): Promise<string[]>;
  /** Clears boxes that wait for it, as the server does. */
  sweep(): Promise<void>;
  /** Serves the board's task and agent routes from this process, signed in as the owner. Returns the address. */
  serve(): Promise<string>;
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
    async wake() {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      return settled();
    },
    async say(words) {
      // The person's words reopen the finished task, as the board's own route does.
      await db.update(issues).set({ status: "in_progress", completedAt: null })
        .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body: words }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return settled();
    },
    async retry() {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, (await settled()).id)));
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      return settled();
    },
    pause: () => closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" }),
    async work() {
      const { createDeliveryWorkCoordinator } = await import("../../services/delivery-work-coordinator.js");
      const { registerOwnershipReconciliationWork } = await import("../../services/native-runtime/native-finalization-reconciler.js");
      const { crossProcessWorkEnabled, registerCrossProcessWorkTopic, startCrossProcessWork } = await import("../../services/cross-process-work.js");
      const { DELIVERY_QUEUES } = await import("../../services/delivery-work-notifications.js");
      const { registerNativeCommandTopics } = await import("../../services/native-runtime/native-command-delivery.js");
      const { registerNativeCancellationDelivery } = await import("../../services/native-runtime/native-cancellation-delivery.js");
      const { registerNativeRuntimeResponseDelivery } = await import("../../services/native-runtime/native-runtime-response-delivery.js");
      const { registerBoardQueuedCommentSteering } = await import("../../modules/wake-queue/index.js");
      const can = () => true, done: string[] = [], split = crossProcessWorkEnabled();
      const work = createDeliveryWorkCoordinator({ owner: db as object, enabled: true, canRun: can, crossProcessQueues: split, onError: (error: unknown, queue: unknown) =>
        console.log("PROBE6 work", String(queue), String(error).slice(0, 160)) } as never);
      if (split) {
        registerNativeCommandTopics(db as never);
        for (const topic of [DELIVERY_QUEUES.queuedRunDispatch, DELIVERY_QUEUES.agentTimers, DELIVERY_QUEUES.nativeWorkspaceFinalization, DELIVERY_QUEUES.nativeResultCommit])
          registerCrossProcessWorkTopic(db as never, topic, { roles: ["controller"] });
        await startCrossProcessWork(db as never, process.env.DATABASE_URL!, can);
        await registerNativeCancellationDelivery(db as never, work as never, { personStopRunCancellation: heartbeat } as never)?.ready;
        await registerNativeRuntimeResponseDelivery(db as never, work as never)?.ready;
        await registerBoardQueuedCommentSteering(db as never, work as never)?.ready;
        // Only a server that holds the start lease may start runs, as index.ts sets it up.
        const { registerControllerInstanceDb, registerControllerInstanceLeaseWork } = await import("../../services/controller-instance-lease.js");
        const { createRunStartHandover, registerRunStartHandover } = await import("../../services/run-start-handover.js");
        registerControllerInstanceDb(db as never);
        registerControllerInstanceLeaseWork(db as never, work as never);
        const starts = createRunStartHandover({ db: db as never, coordinator: work as never, crossProcessWork: true, canDispatch: can });
        registerRunStartHandover(starts);
        await starts.ready;
        await starts.begin();
        if (!starts.isReady()) throw new Error("this server may not start runs");
        done.push("cross-process work and its three deliveries");
      }
      const all = heartbeat as unknown as Record<string, (...args: unknown[]) => { ready?: Promise<unknown> }>;
      const early = all.registerQueuedRunDispatchWork!(work, can);
      done.push("registerQueuedRunDispatchWork");
      for (const name of Object.keys(all).filter(name => /^register[A-Za-z]+Work$/.test(name) && !done.includes(name))) {
        try {
          const started = name === "registerRunDispatchWork" ? all[name]!(work, can, early) : name === "registerProviderLimitResumeWork" ? all[name]!(work, can, () => undefined) : all[name]!(work, can);
          void Promise.resolve(started?.ready).catch(error => console.log("PROBE6 pass", name, String(error).slice(0, 160)));
          done.push(name);
        } catch (error) { console.log("PROBE6 not started", name, String(error).slice(0, 160)); }
      }
      void Promise.resolve(registerOwnershipReconciliationWork(db as never, work as never, can, { enabled: async () => true } as never).ready).catch(() => undefined);
      return done;
    },
    async sweep() { await heartbeat.sweepPendingCleanupLeases(); },
    async pass() {
      const { deliverReconciledExecutions, settleUnrecoverableExecutions } = await import("../../services/execution-recovery-resolution.js");
      const failed: string[] = [];
      for (const [name, step] of Object.entries({
        reap: () => heartbeat.reapOrphanedRuns({ staleThresholdMs: 5 * 60_000 }), boxes: () => heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }),
        settle: () => settleUnrecoverableExecutions(db, new Date()), deliver: () => deliverReconciledExecutions(db, heartbeat.wakeup),
        retries: () => heartbeat.promoteDueScheduledRetries(), queue: () => heartbeat.resumeQueuedRuns() })) {
        await Promise.race([Promise.resolve().then(step as () => Promise<unknown>), new Promise((_, no) => setTimeout(() => no(new Error("30 s")), 30_000))]).catch((error: Error) => { failed.push(`${name}: ${error.message.slice(0, 120)}`); });
      }
      return failed;
    },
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

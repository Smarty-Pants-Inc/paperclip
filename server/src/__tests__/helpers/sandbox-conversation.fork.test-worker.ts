// Fork: a disposable server process for sandbox-conversation.fork.ts. The parent owns the database and the sandbox provider.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { and, asc, eq } from "drizzle-orm";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations, plugins, type Db } from "@paperclipai/db";
import { redactSensitiveText } from "../../redaction.js";
import type { WarmNativeSessionCloseResult } from "../../services/native-runtime/native-session-executor.js";
import type { PluginWorkerManager } from "../../services/plugin-worker-manager.js";

type Run = { id: string; status: string; errorCode: string | null };
export type Controller = {
  wake(taskId?: string): Promise<Run>;
  say(words: string): Promise<Run>;
  /** The last run's own next try, without its wait. */
  retry(): Promise<Run>;
  /** The person's Stop of the run at work. */
  stop(): Promise<Run>;
  dispatch(): Promise<Run>;
  /** The idle close of the task's environment. */
  pause(): Promise<WarmNativeSessionCloseResult>;
  /** Serves the board's task and agent routes from this process, signed in as the owner. Returns the address. */
  serve(): Promise<string>;
  /** From now on this process does by itself what a server does: its routes, and its background passes on a task's runs. */
  serveWithRecovery(): Promise<void>;
  /** Whether it leaves new work to the other servers, as one does that is about to go. */
  standBy(on: boolean): Promise<void>;
  /** The clock went on in the database: its passes look at their hours again. */
  look(): Promise<void>;
  caughtUp(): Promise<boolean>;
  /** A person's request to its routes. */
  request(method: string, path: string, body?: unknown, key?: string): Promise<{ status: number; body: any }>;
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
    { registerLocalRuntimeApiServer }, { environmentRuntimeService }, { createPluginWorkerManager }] = await Promise.all([
    import("../../services/heartbeat.js"), import("../../services/native-runtime/assigned-mcp-tools.js"), import("../../services/tool-gateway.js"),
    import("../../services/native-runtime/native-session-executor.js"), import("../../runtime-api.js"), import("../../services/environment-runtime.js"),
    import("../../services/plugin-worker-manager.js")]);
  const api = createServer();
  registerLocalRuntimeApiServer(api);
  await new Promise<void>(resolve => api.listen(0, "127.0.0.1", resolve));
  const db = createDb(process.env.DATABASE_URL!) as unknown as Db;
  registerAssignedMcpGateway(db, createToolGatewayService(db));
  const supportedMethods = ["environmentAcquireLease", "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease",
    "environmentStopLease", "environmentInspectLease", "environmentRealizeWorkspace", "environmentExecute", "environmentSyncIn",
    "environmentSyncOut", "environmentRunnerIngressEndpoint"];
  const pluginWorkerManager = { ...createPluginWorkerManager(), isRunning: () => true, getWorker: () => ({ status: "running", supportedMethods }),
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
  let url = "", working = true;
  let nextWakeAt: () => number | null = () => null;
  return {
    async serveWithRecovery() {
      const [{ createApp }, { createStorageService }, { createLocalDiskStorageProvider }, { createDeliveryWorkCoordinator }, { deploymentNotifications },
        { registerEnvironmentCleanupWork }, { registerWorkspaceRecoveryWork }, { registerOwnershipReconciliationWork }, { executionControlSchedule, registerExecutionControlWork },
        { deliverReconciledExecutions, settleUnrecoverableExecutions }, { DELIVERY_QUEUES }, { reconcileSafeNativeReplacements }, { verifyStoppedNativeSessionForAutomaticReplacement },
        { registerControllerInstanceDb, registerControllerInstanceLeaseWork }] = await Promise.all([
        import("../../app.js"), import("../../storage/service.js"), import("../../storage/local-disk-provider.js"),
        import("../../services/delivery-work-coordinator.js"), import("../../services/deployment-notifications.js"),
        import("../../services/environment-cleanup-work.js"), import("../../services/workspace-recovery-work.js"),
        import("../../services/native-runtime/native-finalization-reconciler.js"), import("../../services/execution-control-work.js"),
        import("../../services/execution-recovery-resolution.js"), import("../../services/delivery-work-notifications.js"),
        import("../../services/native-runtime/native-safe-replacement.js"), import("../../services/native-runtime/native-session-executor.js"),
        import("../../services/controller-instance-lease.js")]);
      const { createDecisionWakeOriginAgent } = await import("../../services/decision-wakeup.js");
      const files = `${process.env.PAPERCLIP_HOME}/app`;
      const app = await createApp(db, { uiMode: "none", serverPort: 0, storageService: createStorageService(createLocalDiskStorageProvider(files)),
        deploymentMode: "local_trusted", deploymentExposure: "private", allowedHostnames: ["127.0.0.1"], bindHost: "127.0.0.1", authReady: true,
        companyDeletionEnabled: false, instanceId: randomUUID(), localPluginDir: `${files}/plugins`, managedPluginAutoInstall: [],
        pluginWorkerManager, decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeat.wakeup) } });
      // The app looks for the plug-in's own files at its start. This one lives with the test.
      await app.locals.bundledPluginsStartup;
      await db.update(plugins).set({ status: "ready", lastError: null });
      const http = createServer(app);
      await new Promise<void>(resolve => http.listen(0, "127.0.0.1", resolve));
      url = `http://127.0.0.1:${(http.address() as { port: number }).port}`;
      const run = () => working, work = createDeliveryWorkCoordinator({ owner: db, canRun: run, onError: error => console.error(error) });
      await deploymentNotifications(db, work, { directDatabaseUrl: process.env.DATABASE_URL! }).ready();
      registerControllerInstanceDb(db as never);
      registerControllerInstanceLeaseWork(db, work);
      const passes = [registerEnvironmentCleanupWork(db, work, { canRun: run, minimumSpacingMs: 1_000,
        sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
        registerWorkspaceRecoveryWork(db, work, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
        registerOwnershipReconciliationWork(db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
        heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
        heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
        heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeRunProjectionWork(work, run), heartbeat.registerNativeResultCommitWork(work, run)];
      const schedule = executionControlSchedule(db), settle = async () => { await settleUnrecoverableExecutions(db); }, deliver = () => deliverReconciledExecutions(db, heartbeat.wakeup);
      registerExecutionControlWork(work, [{ queue: DELIVERY_QUEUES.executionDisposition, run: settle, next: schedule.disposition },
        { queue: DELIVERY_QUEUES.executionReplacement, next: schedule.replacement,
          run: () => reconcileSafeNativeReplacements(db, new Date(), { verifyStoppedSession: run => verifyStoppedNativeSessionForAutomaticReplacement(db, run) }) },
        { queue: DELIVERY_QUEUES.executionContinuation, run: deliver, next: schedule.continuation },
        { queue: DELIVERY_QUEUES.executionPersonInput, run: async () => { await settle(); await deliver(); }, next: async () => null, spacingMs: 1_000 }], run);
      nextWakeAt = work.nextWakeAt;
      await Promise.all(passes.map(pass => pass.ready));
    },
    async standBy(on) { working = !on; },
    async look() {
      const { DELIVERY_QUEUES, notifyDeliveryWork } = await import("../../services/delivery-work-notifications.js");
      await db.transaction(async tx => { for (const queue of Object.values(DELIVERY_QUEUES)) await notifyDeliveryWork(tx, queue); });
    },
    async caughtUp() {
      const { idleWorkSnapshot } = await import("../../services/task-admission.js");
      return !working || (idleWorkSnapshot().active === 0 && (nextWakeAt() ?? Infinity) > Date.now());
    },
    async request(method, path, body, key) {
      const response = await fetch(url + path, { method, headers: { "content-type": "application/json", ...(key ? { authorization: `Bearer ${key}` } : {}) }, ...(body == null ? {} : { body: JSON.stringify(body) }) });
      const text = await response.text();
      return { status: response.status, body: text ? JSON.parse(text) : null };
    },
    async wake(requested) {
      const taskId = requested ?? issueId;
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: taskId },
        contextSnapshot: { issueId: taskId, taskId } });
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
    async dispatch() {
      const [next] = await db.select({ due: heartbeatRuns.scheduledRetryAt }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "scheduled_retry")));
      await heartbeat.promoteDueScheduledRetries(next?.due ?? new Date());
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

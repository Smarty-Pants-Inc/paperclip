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
  /** The clock of the server's own look for due tries shows the time of the next one. */
  nextTry(): Promise<Run>;
  /** From now on this server shares its work with others through the database. */
  shareWork(): Promise<void>;
  /** One round of what every server does again and again. */
  round(): Promise<void>;
  /** The person's Stop of the run at work. */
  stop(): Promise<Run>;
  /** The idle close of the task's environment. */
  pause(): Promise<WarmNativeSessionCloseResult>;
  /** Everything that the server does by itself, once. */
  pass(): Promise<string[]>;
  /** Starts all of the server's own passes, as its start does. Returns their names. */
  work(): Promise<string[]>;
  /** Serves the board's task and agent routes from this process, signed in as the owner. Returns the address. */
  serve(): Promise<string>;
  /** The person's own Reset of the saved conversation. */
  reset(): Promise<void>;
};
type Message = { id: string; name?: string; args: unknown[]; result?: unknown; error?: string };
type Port = { send?(message: Message, sent?: (error: Error | null) => void): unknown; on(event: "message", listener: (message: any) => void): unknown };

/** Calls in both directions between the two processes. */
export function channel(port: Port, handle: (name: string, args: any[]) => Promise<unknown>) {
  const asked = new Map<string, { resolve(value: any): void; reject(error: Error): void }>();
  port.on("message", async (message: Message) => {
    if (message.name) {
      const answer = await handle(message.name, message.args).then(result => ({ result }),
        error => ({ error: redactSensitiveText(error instanceof Error ? error.message : String(error)) }));
      // A test can end a server in the middle of its work. Nobody hears the answer then.
      port.send!({ id: message.id, args: [], ...answer }, () => undefined);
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
  // The server cancels a turn that stayed open after Stop. The driver then
  // independently waits for its final event. Shorten both clocks only here.
  if (process.env.TEST_CONFIRMED_STOP_ENDS_WITHIN_MS) {
    const { confirmedStop } = await import("../../services/native-runtime/native-session-executor.js");
    confirmedStop.endsWithinMs = Number(process.env.TEST_CONFIRMED_STOP_ENDS_WITHIN_MS);
    const source = new URL("../../../../packages/paperclip-runner/src/index.ts", import.meta.url);
    const runner = await import(source.href) as typeof import("@paperclipai/paperclip-runner");
    runner.stoppedTurnTiming.limitMs = 3_000;
  }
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
    async nextTry() {
      const [next] = await db.select({ at: heartbeatRuns.scheduledRetryAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "scheduled_retry")));
      if (!next?.at) throw new Error("No try is waiting");
      await heartbeat.promoteDueScheduledRetries(new Date(next.at.getTime() + 1));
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
    async work() {
      const { createDeliveryWorkCoordinator } = await import("../../services/delivery-work-coordinator.js");
      const { registerOwnershipReconciliationWork } = await import("../../services/native-runtime/native-finalization-reconciler.js");
      const can = () => true, done: string[] = [];
      const { crossProcessWorkEnabled, startCrossProcessWork } = await import("../../services/cross-process-work.js");
      // As app.ts makes it: then a queue also hears what another server wrote.
      const work = createDeliveryWorkCoordinator({ owner: db as object, enabled: true, crossProcessQueues: crossProcessWorkEnabled(), canRun: can, onError: (error: unknown, queue: unknown) =>
        console.log("work", String(queue), String(error).slice(0, 160)) } as never);
      // As the server's own start does it: across processes only a server that is written down may take a run.
      const { registerControllerInstanceDb, registerControllerInstanceLeaseWork } = await import("../../services/controller-instance-lease.js");
      if (process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true") await (await import("@paperclipai/db")).provisionProcessWorkClaims(db);
      registerControllerInstanceDb(db);
      await registerControllerInstanceLeaseWork(db, work).ready;
      if (crossProcessWorkEnabled()) {
        const { createRunStartHandover, registerRunStartHandover } = await import("../../services/run-start-handover.js");
        const starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true, canDispatch: can });
        registerRunStartHandover(starts);
        await starts.ready; await starts.begin();
        // A server that starts beside one that has just ended is let in a moment later.
        for (let tries = 0; !starts.isReady() && tries < 100; tries++) await new Promise(resolve => setTimeout(resolve, 100));
        if (!starts.isReady()) throw new Error("This server may not take runs");
        // What another server writes down is heard here.
        const { registerNativeCommandTopics } = await import("../../services/native-runtime/native-command-delivery.js");
        registerNativeCommandTopics(db);
        await startCrossProcessWork(db, process.env.DATABASE_URL!);
      }
      // The worker that carries out a written-down Stop, as index.ts registers it. Without it nobody delivers one.
      const { registerNativeCancellationDelivery } = await import("../../services/native-runtime/native-cancellation-delivery.js");
      await registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready;
      // What a stopped run left of its files is taken in by any server, also when the one that ran it is gone.
      const { registerWorkspaceRecoveryWork } = await import("../../services/workspace-recovery-work.js");
      const { environmentRuntimeService } = await import("../../services/environment-runtime.js");
      await registerWorkspaceRecoveryWork(db, work, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments, can).ready;
      const all = heartbeat as unknown as Record<string, (...args: unknown[]) => { ready?: Promise<unknown> }>;
      const early = all.registerQueuedRunDispatchWork!(work, can);
      done.push("registerQueuedRunDispatchWork");
      for (const name of Object.keys(all).filter(name => /^register[A-Za-z]+Work$/.test(name) && !done.includes(name))) {
        try {
          const started = name === "registerRunDispatchWork" ? all[name]!(work, can, early) : name === "registerProviderLimitResumeWork" ? all[name]!(work, can, () => undefined) : all[name]!(work, can);
          void Promise.resolve(started?.ready).catch(error => console.log("pass", name, String(error).slice(0, 160)));
          done.push(name);
        } catch (error) { console.log("not started", name, String(error).slice(0, 160)); }
      }
      void Promise.resolve(registerOwnershipReconciliationWork(db as never, work as never, can, { enabled: async () => true } as never).ready).catch(() => undefined);
      return done;
    },
    async pass() {
      const { deliverReconciledExecutions, settleUnrecoverableExecutions } = await import("../../services/execution-recovery-resolution.js");
      const { reconcileRetainedWorkspaces } = await import("../../services/workspace-recovery.js"), { environmentRuntimeService } = await import("../../services/environment-runtime.js");
      const failed: string[] = [];
      for (const [name, step] of Object.entries({
        reap: () => heartbeat.reapOrphanedRuns({ staleThresholdMs: 5 * 60_000 }), boxes: () => heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }),
        files: async () => Promise.all(await reconcileRetainedWorkspaces(db, environmentRuntimeService(db, { pluginWorkerManager }), heartbeat.resumeRemoteStopComments) ?? []),
        settle: () => settleUnrecoverableExecutions(db, new Date()), deliver: () => deliverReconciledExecutions(db, heartbeat.wakeup),
        retries: () => heartbeat.promoteDueScheduledRetries(), queue: () => heartbeat.resumeQueuedRuns() })) {
        await Promise.race([Promise.resolve().then(step as () => Promise<unknown>), new Promise((_, no) => setTimeout(() => no(new Error("30 s")), 30_000))]).catch((error: Error) => { failed.push(`${name}: ${error.message.slice(0, 120)}`); });
      }
      return failed;
    },
    async serve() {
      const [{ default: express }, { agentRoutes }, { issueRoutes }, { errorHandler }, { getStorageService }, { healthRoutes }] = await Promise.all([
        import("express"), import("../../routes/agents.js"), import("../../routes/issues.js"), import("../../middleware/error-handler.js"),
        import("../../storage/index.js"), import("../../routes/health.js")]);
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        // Signed in as the owner, unless a test says who else asks.
        const byAgent = req.header("x-test-agent"), byPerson = req.header("x-test-user");
        req.actor = (byAgent ? { type: "agent", agentId: byAgent, companyId, runId: req.header("x-test-run"), source: "agent_key" }
          : { type: "board", userId: byPerson ?? owner, source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] }) as never;
        next();
      });
      app.use("/api/health", healthRoutes(db, { deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: true }));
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

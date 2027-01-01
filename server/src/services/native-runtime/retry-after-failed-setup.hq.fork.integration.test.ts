// Fork: a person's Retry, or the server's own next run, after runs that failed in setup, before any Runner existed. When
// the task's folder cannot come along, the saved conversation cannot either: that run must answer in a new one. Real queue, worker, PostgreSQL,
// executor and Runner; the provider is a stand-in at its plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agentWakeupRequests, executionWorkspaces, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS } from "../../modules/run-dispatch/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { PluginWorkerUnavailableError } from "../plugin-worker-unavailable-error.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { NATIVE_FRESH_SESSION_MARKER } from "./continued-session.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May, please.";
type Run = Awaited<ReturnType<Awaited<ReturnType<typeof refusingSandboxTask>>["runs"]>>[number];

describeEmbeddedPostgres("the next run after setup failed", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  /** The first box refuses the calls this names, or every other one does, until the returned function lets it work again. */
  function refuse(when: (method: string, params: Record<string, unknown>) => boolean,
    refusal: () => Error = () => new JsonRpcCallError({ code: -32000, message: "Boat refused: the transfer was refused" }), others = false) {
    const [box] = [...t.boxes.keys()], call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    let refusing = true;
    t.pluginWorkerManager.call = (async (plugin: string, method: string, params: Record<string, unknown>, ...rest: never[]) => {
      const lease = params.lease as { providerLeaseId?: string } | undefined;
      const asked = lease?.providerLeaseId ?? params.providerLeaseId;
      if (refusing && asked !== undefined && (asked === box) !== others && when(method, params))
        throw refusal();
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    return () => { refusing = false; };
  }

  /** The first command of setup that writes into the box. */
  const writesInSetup = (method: string, params: Record<string, unknown>) =>
    method === "environmentExecute" && (params.args as string[] | undefined)?.[1] === "exec sh -s";
  /** The provider's plug-in was not running for a moment. The server starts such a run again by itself. */
  const pluginRestarts = () => new PluginWorkerUnavailableError({ pluginId: "boat", workerStatus: "stopped", message: "Plugin worker unavailable" });

  /** Advance the warm close and release clocks on the lease and the file worker's next try in recovery evidence,
   * not just the dates on runs. All workers see the same minute. */
  async function oneMinuteLater() {
    await advanceStoredTimeBesideWork(t.db, 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
    await t.heartbeat.promoteDueScheduledRetries();
    return t.drain();
  }

  const waiting = async () => (await t.runs()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status));
  async function settled() {
    await expect.poll(async () => { await t.drain(); return waiting(); }, { timeout: 40_000 }).toBe(false);
    return t.runs();
  }

  /** What the person reads above the new conversation. */
  async function newSessionNotes(run: Run) {
    return (await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
      and ${issueComments.metadata}->>'sourceRunId' = ${run.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`)).map(note => note.body);
  }

  async function click(userId: string, failed: Run) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId] };
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
    expect(response.status, response.body.error).toBeLessThan(300);
    return response.body;
  }

  /** One press of the board's Retry button, and the run it starts. */
  async function press(userId: string) {
    const failed = (await t.runs()).at(-1)!;
    await click(userId, failed);
    await expect.poll(async () => (await t.drain()).at(-1)!.id, { timeout: 20_000 }).not.toBe(failed.id);
    return (await t.drain()).at(-1)!;
  }

  boxIt.each(["one press", "two presses at once", "a press beside a message"])("answers %s exactly one time after a command of setup failed", async how => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const working = refuse(writesInSetup);
    await t.say(WORDS);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "failed", errorCode: "setup_failed", runtimeMode: "legacy" });
    working();
    const [answered] = await Promise.all([press(t.owner), how === "two presses at once" ? press(t.owner) : null,
      how === "a press beside a message" ? t.say(MORE) : null]);
    if (how === "one press") expect(answered.status, answered.error ?? "first press").toBe("succeeded");
    const runs = await settled();
    expect(runs.at(-1)?.status, runs.at(-1)?.error ?? "answer").toBe("succeeded");
    expect(runs.filter(run => run.status === "failed")).toHaveLength(1);
    expect(await t.heard(WORDS)).toBe(1);
    // Every turn was saved: only the folder stayed behind.
    if (how === "one press") expect(await newSessionNotes(answered)).toEqual([NATIVE_FRESH_SESSION_MARKER]);
    if (how === "a press beside a message") expect(await t.heard(MORE)).toBe(1);
    else expect(await t.answerCount()).toBe(2);
  }, 120_000);

  boxIt.each(["settles", "is lost", "stays busy past the deadline"])("one press while setup is closing: the folder %s", async outcome => {
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status).toBe("succeeded");
    const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace).workspaceId;
    const workspaceId = folder(first!);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const working = refuse(writesInSetup);
    await t.say(WORDS);
    const failed = (await t.drain()).at(-1)!;
    working();
    expect(failed).toMatchObject({ status: "failed", runtimeMode: "legacy", errorCode: "setup_failed" });
    expect(folder(failed)).toBe(workspaceId);

    // Recreate the view from another server after the sandbox stopped but before the
    // failing controller dropped its lease. No process-local execution is keeping this gate shut.
    const source = eq(heartbeatRuns.id, failed.id);
    await t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() + WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS) }).where(source);
    const { accepted, requestId } = await click(t.owner, failed);
    expect(accepted).toBe(true);
    const receipt = async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0]!;
    const sweep = () => t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, requestId });
    await sweep();
    expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { taskRetry: { strategy: "evaluate", sourceRunId: failed.id }, executionWait: { reason: "setup_workspace_settling" } } });
    expect(await t.runs()).toHaveLength(2);
    expect(await t.heard(WORDS)).toBe(0);

    if (outcome === "stays busy past the deadline") {
      const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      expect(await taskInterruptionPresentation(t.db, issue!)).toMatchObject({ state: "working", canRetry: false, intentId: requestId });
      // An hour passes. Both runs move back together: this line also reads from their starts which of them came later.
      const back = async (ms: number) => { await t.db.update(heartbeatRuns).set({ createdAt: sql`${heartbeatRuns.createdAt} - make_interval(secs => ${ms / 1_000})`,
        startedAt: sql`${heartbeatRuns.startedAt} - make_interval(secs => ${ms / 1_000})`, finishedAt: sql`${heartbeatRuns.finishedAt} - make_interval(secs => ${ms / 1_000})`,
      }).where(eq(heartbeatRuns.agentId, t.agentId));
        await t.db.update(nativeRunFinalizations).set({ createdAt: sql`${nativeRunFinalizations.createdAt} - make_interval(secs => ${ms / 1_000})` })
          .where(eq(nativeRunFinalizations.issueId, t.issueId)); };
      const ended = async () => (await t.runs()).find(run => run.id === failed.id)!.finishedAt!.getTime();
      const cutoff = Date.now() - WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS;
      await back(await ended() - cutoff - 60_000);
      await sweep();
      expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await back(await ended() - cutoff + 1_000);
      await sweep();
      expect(await receipt()).toMatchObject({ status: "failed", runId: null });
      expect(await taskInterruptionPresentation(t.db, issue!)).toMatchObject({ state: "failed", canRetry: true });
      await t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: null }).where(source);
      await sweep();
      expect(await t.runs()).toHaveLength(2);
      expect(await t.heard(WORDS)).toBe(0);
      return;
    }
    // Without the record of the files as setup found them this dirty folder cannot be handed on.
    const lost = outcome === "is lost";
    if (lost) await t.db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} - 'remoteWorkspaceUnchangedBaseline'` })
      .where(eq(executionWorkspaces.id, workspaceId));
    await t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: null }).where(source);
    // The end-of-cleanup callback and the deferred receipt worker can both see the same click.
    await Promise.all([t.heartbeat.resumeRemoteStopComments(failed), sweep()]);
    const runs = await settled();
    expect(runs).toHaveLength(3);
    const answered = runs[2]!;
    expect(answered.status, answered.error ?? "first press").toBe("succeeded");
    expect(await receipt()).toMatchObject({ status: "coalesced", runId: answered.id });
    expect(folder(answered) === workspaceId).toBe(!lost);
    expect(answered.nativeSessionId === first!.nativeSessionId).toBe(!lost);
    if (lost) expect(answered.contextSnapshot?.forceFreshSession).toBe(true);
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual([0, lost ? 0 : 1]);
    expect(turns[1]!.thread === turns[0]!.thread).toBe(!lost);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.answerCount()).toBe(2);
  }, 120_000);

  boxIt("the server's own next run keeps the conversation when the same box and folder come back", async () => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const working = refuse(writesInSetup, pluginRestarts);
    await t.say(WORDS);
    await t.drain();
    const failed = (await t.runs())[1]!;
    expect(failed).toMatchObject({ status: "failed", errorCode: "plugin_worker_unavailable", runtimeMode: "legacy" });
    working();
    for (let n = 0; n < 5 && await waiting(); n++) await oneMinuteLater();
    const next = (await t.runs()).find(run => run.retryOfRunId === failed.id);
    expect(next?.status, next?.error ?? "the server's own next run").toBe("succeeded");
    expect(next!.contextSnapshot?.preTurnRetrySession).toMatchObject({ receivingRunId: next!.id });
    expect(next!.nativeSessionId).toBe(first!.nativeSessionId);
    expect([...t.boxes.keys()]).toHaveLength(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 120_000);

  // Three cases of a folder that was never saved are left out: on this line the message waits for that folder's rescue, no start
  // fails meanwhile, and it is answered in a new conversation. retry-after-failed-setup.fork.integration.test.ts has that scene.
});

// Fork: a person's Retry, or the server's own next run, after runs that failed in setup, before any Runner existed. When
// the task's folder cannot come along, the saved conversation cannot either: that run must answer in a new one. Real queue, worker, PostgreSQL,
// executor and Runner; the provider is a stand-in at its plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, executionWorkspaces, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS } from "../../modules/run-dispatch/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { retiredOpeningReset } from "../fresh-workspace-continuation.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { PluginWorkerUnavailableError } from "../plugin-worker-unavailable-error.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { NATIVE_FRESH_SESSION_MARKER } from "./continued-session.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { preTurnRetrySession } from "./pre-turn-session.js";

const WORDS = "Check April too.", MORE = "And May, please.";
type Run = Awaited<ReturnType<Awaited<ReturnType<typeof refusingSandboxTask>>["runs"]>>[number];

describeEmbeddedPostgres("the next run after setup failed", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  /** The first box refuses the calls this names, until the returned function lets it work again. */
  function refuse(when: (method: string, params: Record<string, unknown>) => boolean,
    refusal: () => Error = () => new JsonRpcCallError({ code: -32000, message: "Boat refused: the transfer was refused" })) {
    const [box] = [...t.boxes.keys()], call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    let refusing = true;
    t.pluginWorkerManager.call = (async (plugin: string, method: string, params: Record<string, unknown>, ...rest: never[]) => {
      const lease = params.lease as { providerLeaseId?: string } | undefined;
      if (refusing && (lease?.providerLeaseId ?? params.providerLeaseId) === box && when(method, params))
        throw refusal();
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    return () => { refusing = false; };
  }

  const transfers = (method: string) => method === "environmentSyncOut" || method === "environmentSyncIn";
  /** The first command of setup that writes into the box. */
  const writesInSetup = (method: string, params: Record<string, unknown>) =>
    method === "environmentExecute" && (params.args as string[] | undefined)?.[1] === "exec sh -s";
  /** The provider's plug-in was not running for a moment. The server starts such a run again by itself. */
  const pluginRestarts = () => new PluginWorkerUnavailableError({ pluginId: "boat", workerStatus: "stopped", message: "Plugin worker unavailable" });

  /** The server's own periodic work once five more minutes have passed. */
  async function fiveMinutesLater() {
    for (const table of ["agent_wakeup_requests", "heartbeat_runs", "issue_recovery_actions"]) {
      const columns = await t.db.execute(sql`select column_name from information_schema.columns where table_name = ${table}
        and table_schema = 'public' and data_type = 'timestamp with time zone'`) as unknown as Array<{ column_name: string }>;
      await t.db.execute(sql`update ${sql.identifier(table)} set ${sql.join(columns.map(({ column_name: name }) =>
        sql`${sql.identifier(name)} = ${sql.identifier(name)} - interval '5 minutes'`), sql`, `)}`);
    }
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await t.heartbeat.drainActiveRunExecutions();
    const later = new Date(Date.now() + 60 * 60_000);
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
    await t.heartbeat.promoteDueScheduledRetries(later);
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
  const LOST = expect.stringContaining("Your last turn couldn't be saved");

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
      const cutoff = Date.now() - WORKSPACE_BUSY_HOLDER_STALE_AFTER_MS;
      await t.db.update(heartbeatRuns).set({ finishedAt: new Date(cutoff + 60_000) }).where(source);
      await sweep();
      expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await t.db.update(heartbeatRuns).set({ finishedAt: new Date(cutoff - 1_000) }).where(source);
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
    for (let n = 0; n < 5 && await waiting(); n++) await fiveMinutesLater();
    const next = (await t.runs()).find(run => run.retryOfRunId === failed.id);
    expect(next?.status, next?.error ?? "the server's own next run").toBe("succeeded");
    expect(next!.contextSnapshot?.preTurnRetrySession).toMatchObject({ receivingRunId: next!.id });
    expect(next!.nativeSessionId).toBe(first!.nativeSessionId);
    expect([...t.boxes.keys()]).toHaveLength(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 120_000);

  /** The pinned conversation is let go only for a folder that is proven to be another one, by its own receiver. */
  async function onlyAnotherFolderLetsGo(first: Run, failed: Run) {
    const binding = { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, runId: failed.id };
    const run = { id: randomUUID(), companyId: t.companyId, agentId: t.agentId, responsibleUserId: t.owner };
    const pin = { ...await preTurnRetrySession(t.db, { ...binding, retry: "task" }), receivingRunId: run.id };
    expect(pin).toMatchObject({ sessionId: first.nativeSessionId });
    const input = parseNativeExecutionInput(first.runnerProfileJson!.nativeExecutionInput);
    const root = (first.runnerProfileJson!.sessionCheckpoint as { workingDirectory: string }).workingDirectory;
    const lease = { companyId: t.companyId, heartbeatRunId: run.id, issueId: t.issueId, providerLeaseId: randomUUID() as string,
      executionWorkspaceId: input.binding.executionWorkspaceId };
    const other = { ...lease, executionWorkspaceId: randomUUID() };
    const reset = (box: typeof lease | (Omit<typeof lease, "executionWorkspaceId"> & { executionWorkspaceId: null }), cwd: string | null = root,
      held: Record<string, unknown> = pin) => retiredOpeningReset(t.db, run, box, held, failed.id, cwd);
    expect(await reset(other), "another folder").toBe("missing");
    expect(await reset(lease, "/box/elsewhere"), "another root").toBe("missing");
    // The second turn has no copy of its own, so its loss is told. With a copy only the folder moved.
    const copies = eq(nativeHarnessBackups.issueId, t.issueId);
    const [copy] = await t.db.select().from(nativeHarnessBackups).where(and(copies, eq(nativeHarnessBackups.status, "current")));
    expect(copy!.runId).toBe(first.id);
    await t.db.update(nativeHarnessBackups).set({ runId: pin.lastRunId! }).where(eq(nativeHarnessBackups.id, copy!.id));
    expect(await reset(other), "another folder, the last turn saved").toBe("moved");
    expect(await reset(lease), "the same folder, the last turn saved").toBe(false);
    await t.db.update(nativeHarnessBackups).set({ runId: first.id }).where(eq(nativeHarnessBackups.id, copy!.id));
    expect(await reset(lease), "the same folder in a new box").toBe(false);
    expect(await reset({ ...lease, executionWorkspaceId: null }, null), "an unknown folder").toBe(false);
    expect(await reset(other, root, { ...pin, lastRunId: randomUUID() }), "a changed writer").toBe(false);
    expect(await reset(other, root, { ...pin, receivingRunId: randomUUID() }), "another receiver").toBe(false);
    expect(await reset(other, root, { ...pin, refused: true }), "a conversation already refused").toBe(false);
    const { id, resultJson, runnerProfileJson } = failed;
    for (const [name, change] of [
      ["its own session", { nativeSessionId: randomUUID() }],
      ["its own checkpoint", { runnerProfileJson: { ...runnerProfileJson, sessionCheckpoint: { identity: { runId: id } } } }],
      ["its own receipt that work started", { resultJson: { ...resultJson, executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } }],
    ] as const) {
      await t.db.update(heartbeatRuns).set(change).where(eq(heartbeatRuns.id, id));
      expect(await reset(other), name).toBe(false);
      await t.db.update(heartbeatRuns).set({ nativeSessionId: null, runnerProfileJson, resultJson }).where(eq(heartbeatRuns.id, id));
    }
    const [old] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, failed.id));
    // No Runner ever ran in that box, so it may be the same one again: only its folder counts.
    const same = { ...other, providerLeaseId: old!.providerLeaseId! };
    expect(await reset(same), "another folder in the same box").toBe("missing");
    expect(await reset({ ...same, executionWorkspaceId: lease.executionWorkspaceId }), "the same folder in the same box").toBe(false);
    const row = (values: Partial<typeof environmentLeases.$inferInsert>, id = old!.id) =>
      t.db.update(environmentLeases).set(values).where(eq(environmentLeases.id, id));
    await row({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination'` as never });
    expect(await reset(other), "a box without its stop receipt").toBe(false);
    expect(await reset(same), "the same box without its stop receipt").toBe(false);
    await row({ metadata: old!.metadata });
    const [earlier] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.id));
    await row({ heartbeatRunId: failed.id, metadata: { ...earlier!.metadata, remoteExecutionTermination: remoteTerminationReceipt(
      { ...earlier!, heartbeatRunId: failed.id }, { providerLeaseId: earlier!.providerLeaseId, state: "stopped" }) } }, earlier!.id);
    expect(await reset(other), "two boxes").toBe(false);
    await row({ heartbeatRunId: first.id, metadata: earlier!.metadata }, earlier!.id);
    await row({ heartbeatRunId: first.id });
    expect(await reset(other), "no box left to prove stopped").toBe(false);
    await row({ heartbeatRunId: failed.id });
    // Any other start that failed before its turn still needs another box than its own.
    await t.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeSessionId: first.nativeSessionId, nativeIssueId: t.issueId,
      runnerInstanceId: first.runnerInstanceId, errorCode: "native_session_interrupted" }).where(eq(heartbeatRuns.id, id));
    await t.db.insert(nativeRunFinalizations).values({ companyId: t.companyId, runId: id, issueId: t.issueId, phase: "terminal_failure",
      failureDetail: { beforeFirstTurn: true, providerEventsExist: false } } as typeof nativeRunFinalizations.$inferInsert);
    expect(await reset(other), "another failure, another box").toBe("missing");
    expect(await reset(same), "another failure, the same box").toBe(false);
    await t.db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id));
    await t.db.update(heartbeatRuns).set({ runtimeMode: failed.runtimeMode, nativeSessionId: null, nativeIssueId: failed.nativeIssueId,
      runnerInstanceId: null, errorCode: failed.errorCode }).where(eq(heartbeatRuns.id, id));
    const [saved] = await t.db.delete(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId)).returning();
    expect(await reset(other), "after Reset Sessions").toBe(false);
    await t.db.insert(agentTaskSessions).values(saved!);
  }

  /** A second turn whose folder never leaves its box, and the message after it. */
  async function unsavedFolder() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const working = refuse(transfers);
    await t.say("The second turn, never saved.");
    await t.drain();
    await t.say(WORDS);
    await t.drain();
    return { first, working };
  }

  boxIt("the server's own next run answers in a new conversation when the unsaved folder stays behind", async () => {
    const { first, working } = await unsavedFolder();
    const failedStart = async () => (await t.runs()).find(run => run.status === "failed" && run.runtimeMode === "legacy");
    for (let n = 0; n < 12 && !(await failedStart()); n++) await fiveMinutesLater();
    const failed = await failedStart();
    expect(failed?.errorCode).toBe("remote_workspace_restore_failed");
    expect(await t.heard(WORDS)).toBe(0);
    working();
    for (let n = 0; n < 5 && await waiting(); n++) await fiveMinutesLater();
    const next = (await t.runs()).find(run => run.retryOfRunId === failed!.id);
    // Its previousRunId names an older run than the start it follows.
    expect(next?.contextSnapshot?.previousRunId).not.toBe(failed!.id);
    expect(next?.status, next?.error ?? "the server's own next run").toBe("succeeded");
    expect(next!.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(await newSessionNotes(next!)).toEqual([LOST]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 240_000);

  boxIt.each(["the person", "another person"])("answers the first press of %s in a new conversation when the unsaved folder stays behind", async who => {
    const { first, working } = await unsavedFolder();
    let last = (await t.runs()).at(-1)!;
    for (let n = 0; n < 12 && (last.errorCode !== "remote_workspace_restore_failed" || await waiting()); n++) last = (await fiveMinutesLater()).at(-1)!;
    expect(last).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed", runtimeMode: "legacy" });
    expect(await t.heard(WORDS)).toBe(0);
    if (who === "the person") await onlyAnotherFolderLetsGo(first!, last);
    working();

    let presser = t.owner;
    if (who === "another person") {
      presser = randomUUID();
      await t.db.insert(authUsers).values({ id: presser, name: "Colleague", email: `${presser}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: presser, principalType: "user", status: "active", membershipRole: "owner" });
    }
    const answered = await press(presser);
    expect(answered.status, answered.error ?? "first press").toBe("succeeded");
    expect(answered.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(answered.contextSnapshot?.forceFreshSession).toBe(true);
    if (who === "the person") expect(await newSessionNotes(answered)).toEqual([LOST]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 240_000);
});

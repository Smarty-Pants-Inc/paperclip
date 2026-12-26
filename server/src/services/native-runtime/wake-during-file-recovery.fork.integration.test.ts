// Fork: a run's files could not be saved, and the server saves them later. The hold on the task stays until that run's own
// result is committed, so that result counts and what woke the task gets one run after it. Real queue, dependency sweep,
// report delivery, recovery workers, PostgreSQL, executor and Runner. The provider is a stand-in at its plug-in's RPC edge;
// it refuses the save and shows the moment the box is being stopped.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, agentWakeupRequests, chatCompletionDeliveries, chatTaskHandoffs, environmentLeases, heartbeatRuns, issueComments,
  issueRecoveryActions, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations, statusDecisions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { chatCompletionDeliveryService } from "../chat-completion-delivery.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { instanceSettingsService } from "../instance-settings.js";
import { issueService } from "../issues.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";

type Kind = "chat" | "task";

describeEmbeddedPostgres("an automatic wake while a failed run's files are still being saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let stopServer = async () => {};

  async function onTask(kind: Kind, body: () => Promise<void>, olderStorage = false) {
    t = await refusingSandboxTask(fixture);
    if (olderStorage) await instanceSettingsService(t.db).updateExperimental({ remoteWorkspaceStorageEnabled: false });
    t.provider.reopenRecordedFolder = true;
    if (kind === "chat") await t.db.update(issues).set({ scope: "chat", conversationAgentId: t.agentId, conversationUserId: t.owner,
      conversationState: "active" }).where(eq(issues.id, t.issueId));
    try { await body(); }
    finally {
      await stopServer();
      // The background work looks at every task: what one case leaves open must not run in the next one.
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, t.companyId));
      resetProcessRunAdmissionForTests();
      await t.close();
    }
  }

  /** The server's own background work, as index.ts registers it. Without its file worker, nobody takes up a new save hold. */
  async function startServer({ fileWorker = true } = {}) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      ...(fileWorker ? [registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
        heartbeat.resumeRemoteStopComments, run)] : []),
      heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
      heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  const issue = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const coordinator = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
  const recovery = async () => (await t.holds()).filter(h => h.cause === "native_workspace_sync_out_retry_exhausted")
    .map(h => (h.evidence.systemRecovery as { state: string } | undefined)?.state).at(-1);
  type Run = Awaited<ReturnType<typeof t.runs>>[number];
  /** The files are out of the box, under either storage. */
  const filesState = (run: Run) => (run.runnerProfileJson?.remoteWorkspace as { state?: string } | undefined)?.state
    ?? (run.runnerProfileJson?.nativeWorkspaceSync as { state?: string } | undefined)?.state;
  const saved = (run: Run) => ["saved", "finalized"].includes(filesState(run)!);

  async function report() {
    const wakes = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)).orderBy(agentWakeupRequests.requestedAt);
    return JSON.stringify({ issue: (await issue()).status,
      runs: (await t.runs()).map(r => [r.id.slice(0, 4), r.status, r.errorCode, r.nativePhase, r.contextSnapshot?.wakeReason, filesState(r), r.nativeSessionId?.slice(0, 4), r.error?.slice(0, 200)]),
      wakes: wakes.map(w => [w.reason, w.status, w.runId?.slice(0, 4), (w.payload?.executionWait as { reason?: string } | undefined)?.reason]),
      holds: (await t.holds()).map(h => [h.status, h.cause, h.ownerType, (h.evidence.systemRecovery as { state?: string } | undefined)?.state, h.resolutionNote]),
      opens: await t.opens(), turns: (await t.turns()).map(turn => turn.before) });
  }

  /** One good turn, then one whose files the box does not hand over at any of the three tries. This server's restart pass makes
   * the tries and also takes up the new hold, unless a started server makes them (`tries`). */
  async function failedSave(result?: Record<string, unknown>, tries: () => Promise<unknown> = () => t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 })) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    t.provider.result = result;
    t.provider.refuse = ({ direction, to }) => direction === "out" && !to.includes("/failover-backups/");
    await t.say("Check April too.");
    await t.drain();
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await tries();
      return (await t.drain())[1]!.errorCode;
    }, { timeout: 60_000 }).toBe("native_workspace_sync_out_retry_exhausted");
    t.provider.refuse = () => false;
    return { first: first!, second: (await t.runs())[1]! };
  }

  /** The recovery's next try is due now. */
  const dueNow = () => t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', to_jsonb(0))` })
    .where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'awaiting_evidence')`));

  /** This server recovers the files of ended runs once, without the waits. */
  async function recoverNow() {
    await dueNow();
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
  }

  /** Runs `body` while the recovery stops the box: the files are saved, and the recovery has not ended. */
  function inTheGap(body: () => Promise<void>) {
    let done!: () => void, failed!: (error: unknown) => void;
    const over = new Promise<void>((resolve, reject) => { done = resolve; failed = reject; });
    over.catch(() => undefined);
    let entered = false;
    t.provider.beforeStop = async () => {
      const second = (await t.runs())[1];
      if (entered || !second || !saved(second) || await recovery() !== "running") return;
      entered = true;
      await body().then(done, failed);
    };
    return over;
  }

  async function reportOwed(attempts = 0) {
    const [done] = await t.db.insert(issues).values({ companyId: t.companyId, title: "March figures", status: "done", completedAt: new Date(),
      identifier: `FIG-${randomUUID().slice(0, 4)}`, assigneeAgentId: t.agentId, responsibleUserId: t.owner }).returning();
    await t.db.insert(chatTaskHandoffs).values({ taskId: done!.id, companyId: t.companyId, conversationId: t.issueId, agentId: t.agentId,
      sessionGeneration: (await issue()).conversationSessionGeneration });
    await t.db.insert(chatCompletionDeliveries).values({ companyId: t.companyId, taskId: done!.id, statusVersion: done!.statusVersion, attempts });
    return done!.id;
  }
  async function dependency() {
    const [blocker] = await t.db.insert(issues).values({ companyId: t.companyId, title: "March figures", status: "todo" }).returning();
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker!.id, relatedIssueId: t.issueId, type: "blocks" });
    return blocker!.id;
  }
  /** The server's periodic pass over what is owed, with the waits of the delivery already over. */
  async function sweep(kind: Kind) {
    if (kind === "task") { await t.heartbeat.reconcileResolvedDependencyWakes(); return; }
    await t.db.update(chatCompletionDeliveries).set({ nextAttemptAt: new Date(Date.now() - 1_000) });
    await chatCompletionDeliveryService(t.db, t.heartbeat as never).sweepPending();
  }

  /** The task's person, at the board. */
  async function press(path: string, body: Record<string, unknown> = {}) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
      next();
    });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }), issueTreeControlRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api${path}`).send(body);
    expect(response.status, response.body.error).toBeLessThan(300);
    return response.body;
  }

  const YIELDED = { reportedWorkDisposition: "yielded", continuation: { kind: "response_wake", summary: "Waits for the March figures.", idempotencyKey: "march" } };
  /** What wakes this task by itself is owed from now on. */
  async function owe(kind: Kind) {
    if (kind === "chat") await reportOwed(); else await issueService(t.db).update(await dependency(), { status: "done" });
  }
  const passes = async (kind: Kind, n: number) => { for (let i = 0; i < n; i++) { await sweep(kind); await t.drain(); } };

  /** The failed run's own result counts, and what woke the task got one run, in the same conversation and the same box. */
  async function expectOneRunAfter({ first, second }: Awaited<ReturnType<typeof failedSave>>, kind: Kind) {
    await expect.poll(async () => (await coordinator(second.id)).phase, { timeout: 60_000 }).toBe("committed").catch(() => undefined);
    t.provider.result = undefined;
    await expect.poll(async () => { await passes(kind, 1); return (await t.runs()).length; }, { timeout: 60_000 }).toBeGreaterThan(2).catch(() => undefined);
    await passes(kind, 3);
    const seen = await report(), runs = await t.runs();
    expect.soft((await coordinator(second.id)).phase, seen).toBe("committed");
    expect.soft(runs, seen).toHaveLength(3);
    expect.soft(runs[2], seen).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect.soft(t.boxes.size, "boxes").toBe(1);
    expect.soft(new Set((await t.opens()).map(open => open.thread)).size, "one conversation").toBe(1);
    expect.soft((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1, 2]);
    expect((await issue()).status, seen).not.toBe("blocked");
  }

  boxIt.each(["chat", "task"] as const)("%s", kind => onTask(kind, async () => {
    const gap = inTheGap(async () => {
      await owe(kind);
      // The report is refused more often than it may fail.
      for (let i = 0; i < 12; i++) await sweep(kind);
      expect.soft(await t.runs(), await report()).toHaveLength(2);
    });
    const held = await failedSave(kind === "task" ? YIELDED : undefined);
    await startServer();
    await gap;
    await expectOneRunAfter(held, kind);
  }), 240_000);

  boxIt.each([0, 4])("one refusal during recovery with %i tries spent, then no sweep until the result commits", attempts => onTask("chat", async () => {
    let taskId!: string;
    const delivery = async () => (await t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.taskId, taskId)))[0]!;
    const gap = inTheGap(async () => {
      taskId = await reportOwed(attempts);
      await sweep("chat");
      const key = `chat-completion:${(await delivery()).id}:${attempts}`;
      const receipts = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
        eq(agentWakeupRequests.idempotencyKey, key)));
      expect(receipts).toMatchObject([{ status: "skipped", reason: "execution_reconciliation_required", runId: null }]);
      expect(await t.runs()).toHaveLength(2);
    });
    const held = await failedSave();
    await startServer();
    await gap;
    await expect.poll(async () => (await coordinator(held.second.id)).phase, { timeout: 60_000 }).toBe("committed");
    await sweep("chat");
    expect(await delivery()).toMatchObject({ status: "pending", attempts });
    await expectOneRunAfter(held, "chat");
    expect(await delivery()).toMatchObject({ status: "delivered", attempts, targetRunId: (await t.runs())[2]!.id });
  }), 240_000);

  boxIt.each([0, 4])("one refusal before the file worker takes up the new hold, with %i tries spent", attempts => onTask("chat", async () => {
    await startServer({ fileWorker: false });
    const held = await failedSave(undefined, async () => undefined);
    expect(await recovery(), "nobody has taken up the hold").toBeUndefined();
    const taskId = await reportOwed(attempts);
    await sweep("chat");
    const refused = (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).filter(wake => wake.status === "skipped");
    expect(refused).toMatchObject([{ reason: "execution_reconciliation_required", runId: null }]);
    await stopServer();
    await startServer();
    await expect.poll(async () => (await coordinator(held.second.id)).phase, { timeout: 60_000 }).toBe("committed");
    await sweep("chat");
    const delivery = async () => (await t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.taskId, taskId)))[0]!;
    expect(await delivery()).toMatchObject({ status: "pending", attempts });
    await expectOneRunAfter(held, "chat");
    expect(await delivery()).toMatchObject({ status: "delivered", attempts, targetRunId: (await t.runs())[2]!.id });
  }), 240_000);

  // As in the first real case: one wake comes while the save is still being tried again, and another one in the gap.
  boxIt.each(["chat", "task"] as const)("%s: a wake while the save is still being tried again, and one in the gap", kind => onTask(kind, async () => {
    let early: string | undefined;
    const gap = inTheGap(async () => {
      if (kind === "chat") await reportOwed(); else await sweep(kind);
      for (let i = 0; i < 3; i++) await sweep(kind);
    });
    await startServer({ fileWorker: false });
    const held = await failedSave(kind === "task" ? YIELDED : undefined, async () => {
      if (early || (await coordinator((await t.runs())[1]!.id)).phase !== "retryable_failure") return;
      early = kind === "chat" ? await reportOwed(4) : (await owe(kind), "task");
      await sweep(kind);
    });
    expect(early, "the save was tried again").toBeDefined();
    await t.heartbeat.resumeQueuedRuns();
    const refused = (await t.runs()).slice(2);
    expect(refused.map(run => [run.status, run.errorCode, run.startedAt]), await report()).toEqual(refused.map(() => ["cancelled", "execution_reconciliation_required", null]));
    if (kind === "chat") expect(refused, "the report was queued behind the turn").toHaveLength(1);
    await stopServer();
    await startServer();
    await gap;
    await expect.poll(async () => (await coordinator(held.second.id)).phase, { timeout: 60_000 }).toBe("committed").catch(() => undefined);
    await expect.poll(async () => { await passes(kind, 1); return (await t.runs()).length; }, { timeout: 60_000 }).toBeGreaterThan(2 + refused.length).catch(() => undefined);
    await passes(kind, 4);
    const seen = await report(), after = (await t.runs()).slice(2 + refused.length);
    expect.soft((await coordinator(held.second.id)).phase, seen).toBe("committed");
    expect.soft(after.map(run => [run.status, run.nativeSessionId]), seen).toEqual(after.map(() => ["succeeded", held.first.nativeSessionId]));
    expect.soft(after.length, seen).toBeGreaterThan(0);
    expect.soft(t.boxes.size, "boxes").toBe(1);
    expect.soft(new Set((await t.opens()).map(open => open.thread)).size, "one conversation").toBe(1);
    if (kind === "chat") expect((await t.db.select().from(chatCompletionDeliveries)
      .where(eq(chatCompletionDeliveries.taskId, early!)))[0], seen).toMatchObject({ status: "delivered", attempts: 4 });
  }), 240_000);

  const deliveryFor = async (taskId: string) => (await t.db.select().from(chatCompletionDeliveries)
    .where(and(eq(chatCompletionDeliveries.companyId, t.companyId), eq(chatCompletionDeliveries.taskId, taskId))))[0]!;

  // Leave the run in line across the last save attempt and the recovery. Drive recovery without the result worker
  // so dispatch can deterministically see either side of the commit.
  async function wakeDuringSave(wake: () => Promise<string>) {
    await startServer({ fileWorker: false });
    let id: string | undefined;
    const held = await failedSave(undefined, async () => {
      if (id || (await coordinator((await t.runs())[1]!.id)).phase !== "retryable_failure") return;
      closeProcessRunAdmission();
      id = await wake();
    });
    await stopServer();
    expect(id, "the wake came between attempts").toBeDefined();
    return { ...held, id: id! };
  }

  async function finishRecovery() {
    await expect.poll(async () => { await recoverNow(); return recovery(); }, { timeout: 60_000 }).toBe("complete");
  }

  async function commitResult(runId: string) {
    await startServer();
    await expect.poll(async () => (await coordinator(runId)).phase, { timeout: 60_000 }).toBe("committed");
  }

  boxIt.each(["recovery", "commit"])("a report still in line when dispatch opens after %s", stage => onTask("chat", async () => {
    const { first, second, id } = await wakeDuringSave(async () => {
      const taskId = await reportOwed(4);
      await sweep("chat");
      return taskId;
    });
    const queued = (await t.runs())[2]!;
    expect(queued, await report()).toMatchObject({ status: "queued", startedAt: null });
    await finishRecovery();
    expect((await t.runs())[2]).toMatchObject({ id: queued.id, status: "queued", startedAt: null });
    expect(await deliveryFor(id)).toMatchObject({ attempts: 4, targetRunId: queued.id });
    if (stage === "commit") await commitResult(second.id);
    resetProcessRunAdmissionForTests();
    await t.drain();
    if (stage === "recovery") {
      expect((await t.runs())[2], await report()).toMatchObject({
        status: "cancelled", startedAt: null, errorCode: "execution_reconciliation_required",
      });
      await commitResult(second.id);
    }
    await passes("chat", 3);
    const turns = (await t.runs()).slice(2).filter(run => run.status !== "cancelled");
    expect(turns, await report()).toMatchObject([{ status: "succeeded", nativeSessionId: first.nativeSessionId }]);
    if (stage === "commit") expect(turns[0]!.id).toBe(queued.id);
    expect(await deliveryFor(id)).toMatchObject({ status: "delivered", attempts: 4, targetRunId: turns[0]!.id });
    expect((await coordinator(second.id)).recoveryHistory.filter(entry => entry.kind === "preserved_result_finalization")).toHaveLength(1);
    expect(t.boxes.size).toBe(1);
    expect(new Set((await t.opens()).map(open => open.thread)).size).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect((await issue()).status).not.toBe("blocked");
  }), 240_000);

  boxIt("a person's message in line before the save hold", () => onTask("chat", async () => {
    const words = "What happened in June?";
    const { second, id } = await wakeDuringSave(async () => (await t.say(words)).id);
    // The chat saves the person's message as a deferred wake, not a newer attempt.
    const wakes = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId));
    expect(wakes.find(wake => wake.payload?.commentId === id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await finishRecovery();
    resetProcessRunAdmissionForTests();
    await t.drain();
    expect(await t.heard(words)).toBe(0);
    await commitResult(second.id);
    await expect.poll(() => t.heard(words), { timeout: 60_000 }).toBe(1);
    await t.drain();
    expect(await t.heard(words), await report()).toBe(1);
  }), 240_000);

  boxIt("a person's run admitted past the save hold still overtakes the result", () => onTask("chat", async () => {
    const gap = inTheGap(async () => {
      // As with a server without the extended hold: admit a real message after the files have been saved.
      closeProcessRunAdmission();
      const hold = eq(issueRecoveryActions.id, (await t.holds()).find(h => h.status === "active")!.id);
      await t.db.update(issueRecoveryActions).set({ status: "cancelled" }).where(hold);
      try { await t.say("What happened in June?"); }
      finally { await t.db.update(issueRecoveryActions).set({ status: "active" }).where(hold); }
    });
    const { second } = await failedSave();
    await startServer();
    await gap;
    await expect.poll(recovery, { timeout: 60_000 }).toBe("complete");
    expect((await t.runs())[2], await report()).toMatchObject({ status: "queued", startedAt: null });
    expect(await issue()).toMatchObject({ executionRunId: null, checkoutRunId: null });
    expect((await coordinator(second.id)).phase).toBe("terminal_failure");
    expect((await coordinator(second.id)).recoveryHistory.some(entry => entry.kind === "preserved_result_finalization")).toBe(false);
  }), 240_000);

  async function refusedReport() {
    await startServer({ fileWorker: false });
    const { second } = await failedSave(undefined, async () => undefined);
    const taskId = await reportOwed(4);
    await sweep("chat");
    const key = `chat-completion:${(await deliveryFor(taskId)).id}:4`;
    const receipt = async () => (await t.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.idempotencyKey, key))))[0];
    expect(await receipt()).toMatchObject({ status: "skipped", runId: null, payload: { executionWait: { savedWorkUnderWay: true } } });
    await stopServer();
    await commitResult(second.id);
    return { taskId, receipt };
  }

  boxIt("a refused report keeps its key and last try if the delivery write fails", () => onTask("chat", async () => {
    const { taskId, receipt } = await refusedReport();
    const refused = await receipt();
    await t.db.execute(sql`create function refuse_count() returns trigger language plpgsql as $$
      begin raise exception 'deadlock detected' using errcode = '40P01'; end $$`);
    await t.db.execute(sql`create trigger refuse_count before update of error on chat_completion_deliveries
      for each row when (new.error = 'execution_reconciliation_required') execute function refuse_count()`);
    try { await sweep("chat"); }
    finally { await t.db.execute(sql`drop trigger refuse_count on chat_completion_deliveries`); }
    expect.soft((await receipt())?.id).toBe(refused!.id);
    expect.soft(await deliveryFor(taskId)).toMatchObject({ status: "pending", attempts: 4 });
    await passes("chat", 3);
    expect(await deliveryFor(taskId)).toMatchObject({ status: "delivered", attempts: 4 });
  }), 240_000);

  boxIt("an expired worker cannot detach a refused report from the replacement turn", () => onTask("chat", async () => {
    const { taskId } = await refusedReport();
    // A stops before taking the delivery row lock. Only A wins the first advisory lock: B can account for the
    // same receipt and submit both reports while A is still waiting.
    await t.db.execute(sql`create function hold_first_count() returns trigger language plpgsql as $$ begin
      if pg_try_advisory_xact_lock(4101) then perform pg_advisory_xact_lock(4102); end if; return null; end $$`);
    await t.db.execute(sql`create trigger hold_first_count before update of attempts on chat_completion_deliveries
      for each statement execute function hold_first_count()`);
    const nextPass = async () => {
      await t.db.update(chatCompletionDeliveries).set({ nextAttemptAt: new Date() }).where(eq(chatCompletionDeliveries.taskId, taskId));
      await chatCompletionDeliveryService(t.db, t.heartbeat as never).sweepPending({ companyId: t.companyId, taskId });
    };
    let old: Promise<void> | undefined;
    let sibling!: string;
    await t.hold("answer");
    try {
      const before = await t.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(4102)`);
        old = nextPass();
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks where locktype = 'advisory'
          and not granted and objid = 4102`)).length, { timeout: 60_000 }).toBe(1);
        sibling = await reportOwed();
        // If A has already returned the key, B can submit the turn on its first pass. Otherwise B must
        // account for the receipt first. Do not touch the lease again once the turn owns the report.
        await nextPass();
        if (!(await deliveryFor(taskId)).targetRunId) await nextPass();
        await t.heartbeat.resumeQueuedRuns();
        await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(3);
        const bound = await deliveryFor(taskId);
        expect(bound).toMatchObject({ status: "queued", attempts: 4, targetRunId: (await t.runs())[2]!.id });
        expect((await deliveryFor(sibling)).targetRunId).toBe(bound.targetRunId);
        return bound;
      });
      await old;
      expect.soft(await deliveryFor(taskId)).toEqual(before);
    } finally {
      await t.release("answer");
      await old;
      await t.db.execute(sql`drop trigger hold_first_count on chat_completion_deliveries`);
    }
    await t.drain();
    await passes("chat", 3);
    const delivered = await deliveryFor(taskId);
    expect(delivered).toMatchObject({ status: "delivered", attempts: 4 });
    expect(await deliveryFor(sibling)).toMatchObject({ status: "delivered", targetRunId: delivered.targetRunId,
      responseCommentId: delivered.responseCommentId });
    expect(await t.turns()).toHaveLength(3);
  }), 240_000);

  // Under the older storage the run after a recovery can fail while it opens the box, also when no wake came in the gap. So that
  // run stays queued here: these cases show that the first result counts and that the wake leads to exactly one run.
  boxIt.each(["chat", "task"] as const)("%s, older storage", kind => onTask(kind, async () => {
    const gap = inTheGap(async () => {
      await owe(kind);
      for (let i = 0; i < 12; i++) await sweep(kind);
      expect.soft(await t.runs(), await report()).toHaveLength(2);
      closeProcessRunAdmission();
    });
    const { second } = await failedSave(kind === "task" ? YIELDED : undefined);
    await startServer();
    await gap;
    await expect.poll(async () => (await coordinator(second.id)).phase, { timeout: 60_000 }).toBe("committed").catch(() => undefined);
    await expect.poll(async () => { await sweep(kind); return (await t.runs()).length; }, { timeout: 60_000 }).toBeGreaterThan(2).catch(() => undefined);
    for (let i = 0; i < 3; i++) await sweep(kind);
    const seen = await report();
    expect.soft((await coordinator(second.id)).phase, seen).toBe("committed");
    expect((await t.runs()).map(run => run.status), seen).toEqual(["succeeded", "succeeded", "queued"]);
  }, true), 240_000);

  boxIt("a person's message in the gap is answered once, after the result, and the report waits behind it", () => onTask("chat", async () => {
    const WORDS = "And what about May?";
    const gap = inTheGap(async () => {
      await reportOwed();
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: WORDS }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      await sweep("chat");
      expect.soft(await t.runs(), await report()).toHaveLength(2);
    });
    const { first, second } = await failedSave();
    await startServer();
    await gap;
    await expect.poll(() => t.heard(WORDS), { timeout: 60_000, interval: 100 }).toBeGreaterThan(0).catch(() => undefined);
    for (let i = 0; i < 4; i++) { await t.drain(); await sweep("chat"); }
    await t.drain();
    const seen = await report(), runs = await t.runs();
    expect.soft((await coordinator(second.id)).phase, seen).toBe("committed");
    expect.soft(runs.slice(2).map(run => [run.status, run.nativeSessionId]), seen).toEqual(runs.slice(2).map(() => ["succeeded", first.nativeSessionId]));
    expect.soft(t.boxes.size).toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
  }), 240_000);

  boxIt.each(["task", "chat"] as const)("%s paused by a person in the gap: nothing starts, and one run when the pause is lifted", kind => onTask(kind, async () => {
    let pause = "";
    const gap = inTheGap(async () => {
      await owe(kind);
      // A long save: the report is refused more often than it may fail. Then the pause refuses it, for another reason.
      if (kind === "chat") for (let i = 0; i < 12; i++) await sweep(kind);
      pause = (await press(`/issues/${t.issueId}/tree-holds`, { mode: "pause" })).hold.id;
      await sweep(kind);
      expect.soft(await t.runs(), await report()).toHaveLength(2);
    });
    const held = await failedSave(kind === "task" ? YIELDED : undefined);
    await startServer();
    await gap;
    await expect.poll(async () => (await coordinator(held.second.id)).phase, { timeout: 60_000 }).toBe("committed").catch(() => undefined);
    await passes(kind, 2);
    expect.soft((await coordinator(held.second.id)).phase, await report()).toBe("committed");
    expect.soft(await t.runs(), await report()).toHaveLength(2);
    await press(`/issues/${t.issueId}/tree-holds/${pause}/release`);
    await expectOneRunAfter(held, kind);
  }), 240_000);

  boxIt("a person's Stop on the failed run in the gap changes nothing: its result counts, and one run follows", () => onTask("task", async () => {
    const gap = inTheGap(async () => {
      await owe("task");
      const failed = (await t.runs())[1]!;
      await press(`/heartbeat-runs/${failed.id}/cancel`);
      expect.soft((await t.runs())[1]).toEqual(failed);
      await sweep("task");
      expect.soft(await t.runs(), await report()).toHaveLength(2);
    });
    const held = await failedSave(YIELDED);
    await startServer();
    await gap;
    await expectOneRunAfter(held, "task");
  }), 240_000);

  boxIt("a report on a chat that waits for a person is given up after its five tries", () => onTask("chat", async () => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const reported = await reportOwed();
    await t.holdNextTurn();
    await sweep("chat");
    await t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(2);
    // The agent asks its person, and the box dies in the middle of the turn. The files are saved, but nobody knows what the turn did.
    await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", status: "pending",
      continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, addresseeUserId: t.owner, requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only", payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single",
        options: [{ id: "april", label: "April" }] }] } });
    for (const box of t.boxes.values()) box.halt();
    const hold = async () => (await t.holds()).find(h => h.cause === "native_continuation_requires_reconciliation");
    await expect.poll(async () => {
      await t.drain();
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await recoverNow();
      return (await hold())?.evidence.systemRecovery;
    }, { timeout: 60_000 }).toMatchObject({ state: "complete" });
    expect(await hold(), await report()).toMatchObject({ status: "resolved", outcome: "blocked" });
    for (let i = 0; i < 24; i++) await sweep("chat");
    const refused = (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId))).filter(wake => wake.status === "skipped");
    // The first try was the run that died.
    expect.soft(refused, await report()).toHaveLength(4);
    expect.soft((await t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.taskId, reported)))[0], await report()).toMatchObject({ status: "exhausted" });
    expect(await t.runs(), await report()).toHaveLength(2);
  }), 240_000);

  boxIt("a box that can't be stopped keeps the task only until the recovery gives up", () => onTask("task", async () => {
    t.provider.beforeStop = async () => {
      if (!(await t.runs())[1] || !saved((await t.runs())[1]!)) return;
      throw new Error("the box can't be stopped");
    };
    await failedSave(YIELDED);
    await owe("task");
    for (let i = 0; i < 40 && await recovery() !== "exhausted"; i++) {
      await sweep("task");
      expect.soft(await t.runs(), await report()).toHaveLength(2);
      await recoverNow();
    }
    expect(await recovery(), await report()).toBe("exhausted");
    await sweep("task");
    expect(await t.runs(), await report()).toHaveLength(3);
    t.provider.beforeStop = undefined;
  }), 240_000);

  boxIt("another assignee doesn't wait for it", () => onTask("task", async () => {
    const other = randomUUID();
    const gap = inTheGap(async () => {
      await owe("task");
      await sweep("task");
      expect.soft(await t.runs(), await report()).toHaveLength(2);
      const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
      await t.db.insert(agents).values({ ...agent!, id: other, name: "Other" });
      await issueService(t.db).update(t.issueId, { assigneeAgentId: other, status: "todo" });
      await t.heartbeat.wakeup(other, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", requestedByActorType: "user",
        requestedByActorId: t.owner, payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_assigned" } });
      expect.soft(await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, other)), "the other's run").toHaveLength(1);
    });
    await failedSave(YIELDED);
    await startServer();
    await gap;
    await t.drain();
    expect((await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, other)))[0]).toMatchObject({ status: "succeeded" });
  }), 240_000);

  boxIt("a server that stops in the gap leaves the rest to the next one", () => onTask("task", async () => {
    const other = await t.otherServer();
    const killed = new Promise<void>(resolve => other.child.once("exit", () => resolve()));
    // This server's own first try fails before it has the files. The other server makes the next one.
    t.provider.beforeStop = async () => { t.provider.beforeStop = undefined; throw new Error("the box can't be stopped yet"); };
    const held = await failedSave(YIELDED);
    await owe("task");
    await expect.poll(recovery, { timeout: 60_000 }).toMatch(/scheduled|awaiting_evidence/);
    t.provider.beforeStop = async () => {
      if (!saved((await t.runs())[1]!) || other.child.killed) return;
      other.child.kill("SIGKILL");
      await killed;
      throw new Error("nobody waits for this answer");
    };
    await dueNow();
    void other.recover().catch(() => undefined);
    await killed;
    expect((await t.runs())[1]!.runnerProfileJson).toMatchObject({ nativeWorkspaceFinalizationOwner: { pid: other.child.pid } });
    expect(await recovery()).toBe("running");
    await sweep("task");
    expect.soft(await t.runs(), await report()).toHaveLength(2);
    // The dead server's claim on the box runs out, which takes up to 15 minutes.
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupLeaseExpiresAtMs":1}'::jsonb` })
      .where(and(eq(environmentLeases.issueId, t.issueId), sql`${environmentLeases.metadata}->>'pendingCleanupInFlight' = 'true'`));
    await startServer();
    // All passes of a new server start at once. When two want the same task's rows, the recovery can lose and is due again later.
    await expect.poll(async () => { await recoverNow(); return (await coordinator(held.second.id)).phase; }, { timeout: 60_000 }).toBe("committed").catch(() => undefined);
    await expectOneRunAfter(held, "task");
  }), 240_000);

  boxIt("two servers recovering the same hold apply the saved result only once", () => onTask("task", async () => {
    const other = await t.otherServer();
    const gap = inTheGap(async () => {
      // The first worker still owns the save while the second sweeps the same running hold.
      await other.recover();
      expect(await recovery()).toBe("running");
      await owe("task");
    });
    const held = await failedSave(YIELDED);
    await startServer();
    await gap;
    await expectOneRunAfter(held, "task");
    const result = await coordinator(held.second.id);
    expect(result.recoveryHistory.filter(entry => entry.kind === "preserved_result_finalization"))
      .toMatchObject([{ resultId: result.resultId }]);
    expect(await t.db.select().from(statusDecisions).where(eq(statusDecisions.runId, held.second.id))).toHaveLength(1);
  }), 240_000);

  boxIt("nothing starts between the end of the recovery and the result it applies", () => onTask("task", async () => {
    let release!: () => void, holder: Promise<unknown> | undefined;
    const released = new Promise<void>(resolve => { release = resolve; });
    /** Statements that wait for a lock. */
    const waiting = async () => Number((await t.db.execute<{ n: number }>(sql`select count(*) n from pg_locks where not granted`))[0]!.n);
    const gap = inTheGap(async () => {
      await owe("task");
      // Somebody else reads the finalizer's row for a moment: the result can't be applied before that ends.
      const second = (await t.runs())[1]!;
      await new Promise<void>(taken => { holder = t.db.transaction(async tx => {
        await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)).for("update");
        taken();
        await released;
      }); });
    });
    const held = await failedSave(YIELDED);
    await startServer();
    await gap;
    await expect.poll(waiting, { timeout: 60_000 }).toBeGreaterThan(0);
    const wake = sweep("task");
    await expect.poll(async () => (await t.runs()).length > 2 || await waiting() > 1, { timeout: 60_000 }).toBe(true);
    expect.soft(await t.runs(), await report()).toHaveLength(2);
    release();
    await Promise.all([holder, wake]);
    await expectOneRunAfter(held, "task");
  }), 240_000);

  boxIt.each(["task", "chat"] as const)("%s: nothing starts while the saved result waits for its second try", kind => onTask(kind, async () => {
    // The database refuses the first commit of the result, as after a deadlock. The finalizer records that as a failure of its own.
    await t.db.execute(sql`create or replace function refuse_decision() returns trigger language plpgsql as $$ begin raise exception 'deadlock detected' using errcode = '40P01'; end $$`);
    const accept = () => t.db.execute(sql`drop trigger if exists refuse_decision on status_decisions`);
    try {
      const gap = inTheGap(async () => {
        await owe(kind);
        await t.db.execute(sql`create trigger refuse_decision before insert on status_decisions for each row execute function refuse_decision()`);
      });
      const held = await failedSave(kind === "task" ? YIELDED : undefined);
      await startServer();
      await gap;
      await expect.poll(async () => (await coordinator(held.second.id)).phase, { timeout: 60_000 }).toBe("retryable_failure");
      for (let i = 0; i < 12; i++) await sweep(kind);
      expect.soft(await t.runs(), await report()).toHaveLength(2);
      await accept();
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(eq(nativeRunFinalizations.runId, held.second.id));
      await expectOneRunAfter(held, kind);
    } finally { await accept(); }
  }), 240_000);

  boxIt("a run that a server without this rule left queued is not started", () => onTask("task", async () => {
    const gap = inTheGap(async () => {
      await owe("task");
      const hold = eq(issueRecoveryActions.id, (await t.holds()).find(h => h.status === "active")!.id);
      closeProcessRunAdmission();
      await t.db.update(issueRecoveryActions).set({ status: "cancelled" }).where(hold);
      await sweep("task");
      await t.db.update(issueRecoveryActions).set({ status: "active" }).where(hold);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "queued"]);
      resetProcessRunAdmissionForTests();
      await t.heartbeat.resumeQueuedRuns();
      expect.soft((await t.runs())[2], await report()).toMatchObject({ status: "cancelled", startedAt: null, errorCode: "execution_reconciliation_required" });
    });
    await failedSave(YIELDED);
    await startServer();
    await gap;
  }), 240_000);
});

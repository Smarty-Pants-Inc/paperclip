// Fork: a run's files could not be saved, and the server saves them later. The hold on the task stays until that run's own
// result is committed, so that result counts and what woke the task gets one run after it. Real queue, dependency sweep,
// report delivery, recovery workers, PostgreSQL, executor and Runner. The provider is a stand-in at its plug-in's RPC edge;
// it refuses the save and shows the moment the box is being stopped.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { activityLog, agents, agentWakeupRequests, approvals, authUsers, companyMemberships, issueApprovals, chatCompletionDeliveries, chatTaskHandoffs, environmentLeases, heartbeatRuns, issueComments,
  issueRecoveryActions, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations, statusDecisions, toolActionDeliveries,
  toolActionRequests, toolInvocations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil, startBackgroundWork } from "../../__tests__/helpers/server-background-work.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { approvalRoutes } from "../../routes/approvals.js";
import { toolActionDeliveryService } from "../tool-action-delivery.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { chatCompletionDeliveryService } from "../chat-completion-delivery.js";
import { LEASE_RELEASE_DEFERRAL_KEY } from "../environment-lease-release-deferral.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { instanceSettingsService } from "../instance-settings.js";
import { issueService } from "../issues.js";
import { notifyNativeWorkspaceFinalization } from "../native-workspace-finalization-notifications.js";
import { notifySecretProposalResolution } from "../secret-proposal-notifications.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

type Kind = "chat" | "task";
/** What the cases put into the database to hold or refuse one write. */
const TEST_FUNCTIONS = ["refuse_count", "hold_first_count", "refuse_decision", "hold_commit", "refuse_report", "stall_failure", "slow_refusal"];
/** The recovery takes a few seconds until it stops the box. Without an end of its own, a wait for it would outlast its case. */
const GAP_MS = 150_000;

describeEmbeddedPostgres("an automatic wake while a failed run's files are still being saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  // In two parts: the file with ".part-2" in its name plays the other cases. All of them together take about two hours, as long as a CI lane has.
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let stopServer = async () => {};
  /** A case that runs out of time never reaches its own clean-up. What it left in the shared database must not meet the next one. */
  async function clearLeftovers() {
    for (const name of TEST_FUNCTIONS) await t.db.execute(sql`drop function if exists ${sql.identifier(name)}() cascade`);
    await t.db.execute(sql`drop sequence if exists failure_order`);
    await instanceSettingsService(t.db).updateExperimental({ enableQueuedMessageSteerCountdown: false });
  }

  async function onTask(kind: Kind, body: () => Promise<void>, olderStorage = false) {
    t = await refusingSandboxTask(fixture);
    await clearLeftovers();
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

  /** The server's own background work. Without its file worker, nobody takes up a new save hold. */
  async function startServer(options: { fileWorker?: boolean } = {}) {
    const stop = await startBackgroundWork(t.db, t.heartbeat, t.pluginWorkerManager, options);
    stopServer = async () => { stopServer = async () => {}; await stop(); };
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
      // Told as the product tells it. Otherwise a started server's worker sleeps out the 30 seconds that it had armed for this try.
      await t.db.transaction(async tx => {
        const due = await tx.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"))
          .returning({ companyId: nativeRunFinalizations.companyId, runId: nativeRunFinalizations.runId });
        for (const scope of due) await notifyNativeWorkspaceFinalization(tx, scope);
      });
      await tries();
      return (await t.drain())[1]!.errorCode;
    }, { timeout: 60_000 }).toBe("native_workspace_sync_out_retry_exhausted");
    t.provider.refuse = () => false;
    await closeConversation();
    return { first: first!, second: (await t.runs())[1]! };
  }

  /** The recovery's next try is due now. */
  const dueNow = () => t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', to_jsonb(0))` })
    .where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'awaiting_evidence')`));

  /** The recovery first lets the box close its conversation. A close that failed while the box gave nothing out is tried again up to a minute later:
   * that try is due now. */
  async function closeConversation() {
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, ${`{${LEASE_RELEASE_DEFERRAL_KEY},retryAt}`}, to_jsonb(${new Date(0).toISOString()}::text))` })
      .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.status, "active"), sql`${environmentLeases.metadata} ? ${LEASE_RELEASE_DEFERRAL_KEY}::text`));
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
  }

  /** This server recovers the files of ended runs once, without the waits. */
  async function recoverNow() {
    await closeConversation();
    await dueNow();
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
  }

  /** The files are saved, and the recovery has not ended: it has booked the box's stop with the saved copy and waits for the receipt. Under the older
   * storage it still runs. */
  const stopsBox = async () => ["running", "awaiting_evidence"].includes((await recovery())!);
  /** Runs `body` while the recovery stops the box. */
  function inTheGap(body: () => Promise<void>) {
    let done!: () => void, failed!: (error: unknown) => void;
    const over = new Promise<void>((resolve, reject) => { done = resolve; failed = reject; });
    over.catch(() => undefined);
    setTimeout(() => failed(new Error("the recovery has not come to the box's stop")), GAP_MS).unref();
    let entered = false;
    t.provider.beforeStop = async () => {
      const second = (await t.runs())[1];
      if (entered || !second || !saved(second) || !await stopsBox()) return;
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

  /** A person at the board: the task's own, unless another is named. */
  async function board(method: "post" | "patch", path: string, body: Record<string, unknown> = {}, userId: string = t.owner) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: userId === t.owner ? "owner" : "admin", status: "active" }] };
      next();
    });
    const plugins = { pluginWorkerManager: t.pluginWorkerManager };
    app.use("/api", approvalRoutes(t.db, plugins), agentRoutes(t.db, plugins), issueTreeControlRoutes(t.db, plugins),
      issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(tmpdir())), plugins as never));
    app.use(errorHandler);
    const response = await request(app)[method](`/api${path}`).send(body);
    expect(response.status, response.body.error).toBeLessThan(300);
    return response.body;
  }
  const press = (path: string, body?: Record<string, unknown>) => board("post", path, body);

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
    await t.db.execute(sql`create or replace function refuse_count() returns trigger language plpgsql as $$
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
    await t.db.execute(sql`create or replace function hold_first_count() returns trigger language plpgsql as $$ begin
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
      // The recovery waits five minutes for the stop that it has booked. They are over.
      await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,deadlineAt}', to_jsonb(0))` })
        .where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), sql`${issueRecoveryActions.evidence}#>'{systemRecovery,savedStop}' is not null`));
    }
    expect(await recovery(), await report()).toBe("exhausted");
    await sweep("task");
    expect(await t.runs(), await report()).toHaveLength(3);
    t.provider.beforeStop = undefined;
  }), 240_000);

  boxIt("another assignee's start waits only until the files are rescued, and then it comes by itself", () => onTask("task", async () => {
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
      // It would count as a writer, and the rescue would give the task back with a card.
      expect.soft(await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, other)), "the other's run").toEqual([]);
    });
    await failedSave(YIELDED);
    await startServer();
    await gap;
    const theirs = async () => (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, other))).map(run => run.status);
    await expect.poll(async () => { await t.drain(); return theirs(); }, { timeout: 90_000, interval: 1_000 }).toEqual(["succeeded"]).catch(() => undefined);
    expect(await theirs(), await report()).toEqual(["succeeded"]);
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
    // Each pass is one look; the first ones can still find the conversation open.
    for (const end = Date.now() + GAP_MS; !other.child.killed && Date.now() < end;) {
      await closeConversation();
      await dueNow();
      await Promise.race([killed, other.recover().catch(() => undefined)]);
    }
    await killed;
    expect((await t.runs())[1]!.runnerProfileJson).toMatchObject({ nativeWorkspaceFinalizationOwner: { pid: other.child.pid } });
    expect(await stopsBox()).toBe(true);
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
      expect(await stopsBox()).toBe(true);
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

  const MAY = "And what about May?", JUNE = "And June?";
  const BY_ITSELF_MS = 240_000, RESTART_CASE_MS = 480_000;
  /** Another server recovers the files, a person writes meanwhile, and that server ends by SIGKILL when it has committed the result
   * and done nothing after it. */
  async function endedAfterCommit(inGap: () => Promise<void>, result?: Record<string, unknown>) {
    const other = await t.otherServer(), killed = new Promise<void>(resolve => other.child.once("exit", () => resolve()));
    // This server's own first try fails before it has the files. The other server makes the next one.
    t.provider.beforeStop = async () => { t.provider.beforeStop = undefined; throw new Error("the box can't be stopped yet"); };
    const held = await failedSave(result);
    t.provider.result = undefined;
    await expect.poll(recovery, { timeout: 60_000 }).toMatch(/scheduled|awaiting_evidence/);
    const gap = inTheGap(inGap);
    // This run's commit waits for its last moment; the servers can commit a run of an earlier case as well. This transaction then stands first in line for the task's row, which the server needs next.
    await t.db.execute(sql`create or replace function hold_commit() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock(4103); return new; end $$`);
    await t.db.execute(sql`create trigger hold_commit before update on native_run_finalizations for each row
      when (new.phase = 'committed' and old.phase <> 'committed' and new.run_id = ${sql.raw(`'${held.second.id}'`)}) execute function hold_commit()`);
    let commit!: () => void, held4103: Promise<unknown> | undefined;
    const allowed = new Promise<void>(resolve => { commit = resolve; });
    await new Promise<void>(taken => { held4103 = t.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(4103)`);
      taken();
      await allowed;
    }); });
    try {
      await dueNow();
      await other.works();
      await gap;
      // Both servers' other passes wait for locks too, so only the commit's own lock and this transaction's own wait count.
      await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where not granted and locktype = 'advisory' and classid = 0 and objid = 4103`)).length,
        { timeout: 60_000 }).toBe(1);
      await t.db.transaction(async tx => {
        const [mine] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        const row = tx.select().from(issues).where(eq(issues.id, t.issueId)).for("update").then(rows => rows[0]!);
        await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where not granted and pid = ${mine!.pid}`)).length, { timeout: 20_000 }).toBeGreaterThan(0);
        commit();
        await row;
        other.child.kill("SIGKILL");
        await killed;
      });
    } finally {
      commit();
      await held4103;
      await t.db.execute(sql`drop trigger hold_commit on native_run_finalizations`);
    }
    expect((await coordinator(held.second.id)).phase, await report()).toBe("committed");
    expect(await t.runs(), "nothing has started").toHaveLength(2);
    return held;
  }
  const waitingWakes = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution")))).length;
  /** The next server answers it by itself: one turn in the same conversation, and nothing is left waiting. Whoever held the box's session has ended, so
   * the turn can get a new box with the saved files: the server does so after such an end also when nobody did anything in the gap. */
  async function expectHeardByItself({ first }: Awaited<ReturnType<typeof failedSave>>, words: string[]) {
    await startServer();
    // The queue looks at a waiting message every 30 seconds, and the new server's passes can want the same rows and try again later: the
    // answer has taken up to 118 seconds. A drain would look at the message too, so none runs before.
    await expect.poll(() => t.heard(words[0]!), { timeout: BY_ITSELF_MS, interval: 250 }).toBe(1).catch(() => undefined);
    expect.soft(await t.heard(words[0]!), `heard without help ${await report()}`).toBe(1);
    await expect.poll(async () => { await t.drain(); return waitingWakes(); }, { timeout: 60_000, interval: 1_000 }).toBe(0).catch(() => undefined);
    const seen = await report(), runs = await t.runs();
    for (const said of words) expect.soft(await t.heard(said), `${said} ${seen}`).toBe(1);
    expect.soft(await waitingWakes(), seen).toBe(0);
    expect.soft(runs.slice(2).map(run => [run.status, run.nativeSessionId]), seen).toEqual([["succeeded", first.nativeSessionId]]);
    expect.soft(t.boxes.size, "boxes").toBeLessThanOrEqual(2);
    expect((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual([0, 1, 2]);
  }

  // The board names the wake of a comment that reopened its task differently.
  boxIt.each([["task", "issue_commented", [MAY]], ["task", "issue_reopened_via_comment", [MAY, JUNE]], ["chat", "issue_commented", [MAY]]] as const)(
    "a server that ends right after it has committed the result: the next one answers the person by itself (%s, %s, %j)", (kind, wakeReason, words) => onTask(kind, async () => {
      const held = await endedAfterCommit(async () => { for (const said of words) await t.say(said, { wakeReason }); });
      expect((await issue()).status).toBe(kind === "task" ? "done" : "in_progress");
      await expectHeardByItself(held, [...words]);
    }), RESTART_CASE_MS);

  async function endedAfterSecondCommit(result?: Record<string, unknown>) {
    await t.db.execute(sql`create or replace function refuse_decision() returns trigger language plpgsql as $$ begin raise exception 'deadlock detected' using errcode = '40P01'; end $$`);
    let second: Promise<void> | undefined;
    const held = await endedAfterCommit(async () => {
      await t.say(MAY);
      await t.db.execute(sql`create trigger refuse_decision before insert on status_decisions for each row execute function refuse_decision()`);
      second = (async () => {
        const run = (await t.runs())[1]!;
        await expect.poll(async () => (await coordinator(run.id)).phase, { timeout: 60_000 }).toBe("retryable_failure");
        await t.db.execute(sql`drop trigger refuse_decision on status_decisions`);
        await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(eq(nativeRunFinalizations.runId, run.id));
      })();
    }, result);
    await second;
    return held;
  }

  boxIt("the same when the first commit of the result had failed", () => onTask("task", async () => {
    const held = await endedAfterSecondCommit();
    await expectHeardByItself(held, [MAY]);
  }), RESTART_CASE_MS);

  boxIt("a message that waits behind the ended hold doesn't reopen a task that a person closed after that commit", () => onTask("task", async () => {
    await endedAfterCommit(async () => { await t.say(MAY); });
    for (const status of ["todo", "done"]) await issueService(t.db).update(t.issueId, { status });
    // As the next server's file recovery leaves it. With the reason from before the commit, the queue has always reopened the task.
    await t.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait,reason}', '"execution_recovery"')` })
      .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await startServer();
    await expect.poll(async () => (await t.holds()).some(hold => hold.status === "active"), { timeout: 60_000 }).toBe(false);
    // A drain takes both looks at a waiting message at once, without their 30 seconds.
    for (let i = 0; i < 3; i++) await t.drain();
    expect(await t.runs(), await report()).toHaveLength(2);
    expect(await issue()).toMatchObject({ status: "done" });
    expect(await waitingWakes()).toBe(1);
  }), 300_000);

  const REVIEW = { reportedWorkDisposition: "needs_review",
    attentionRequests: [{ kind: "review", ownerClass: "human", summary: "Check the monthly totals." }] };

  // Use the real delivery outbox. The tool's decision is not an ordinary confirmation or a comment.
  async function toolDecision(status: "accepted" | "rejected", chat: boolean, decider?: string) {
    const { companyId, issueId, agentId, db } = t;
    const other = randomUUID(), now = new Date(), interactionId = randomUUID(), actionRequestId = randomUUID();
    // Only the responsible user's own words may join a task's first turn. The chat user's message always has its own turn.
    const person = decider ?? (chat ? other : t.owner), writer = chat ? t.owner : other;
    const runId = (await t.runs())[1]!.id, invocationId = randomUUID(), toolName = "read_totals";
    await db.insert(authUsers).values({ id: other, name: "Reviewer", email: `${other}@example.test`, emailVerified: true, createdAt: now, updatedAt: now });
    await db.insert(companyMemberships).values({ companyId, principalId: other, principalType: "user", membershipRole: "member", status: "active" });
    await db.insert(toolInvocations).values({ id: invocationId, companyId, issueId, agentId, runId, toolName,
      approvalState: status === "accepted" ? "approved" : "rejected", status: status === "accepted" ? "succeeded" : "denied" });
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, sourceRunId: runId,
      kind: "request_confirmation", status, resolvedByUserId: person, resolvedAt: now, createdByAgentId: agentId,
      result: { version: 1, outcome: status, ...(status === "accepted"
        ? { toolAction: { version: 1 as const, status: "executed" as const, resultSummary: "42", updatedAt: now.toISOString() } } : {}) },
      payload: { version: 1, prompt: "Read monthly totals?", toolAction: { version: 1, actionRequestId, invocationId, toolName,
        toolDisplayName: "Read totals", connectionId: null, applicationId: null, appDisplayName: null, risk: "read",
        previewMarkdown: "April", argumentsSummaryJson: "{}", argumentsHash: "april", expiresAt: null } } });
    await db.insert(toolActionRequests).values({ id: actionRequestId, invocationId, companyId, issueId, interactionId,
      status: status === "accepted" ? "executed" : "rejected", canonicalArgumentsHash: "april", canonicalArgumentsSummary: { summary: "April" },
      requestedByAgentId: agentId, decidedByUserId: person, decidedAt: now, resolvedByUserId: person, resolvedAt: now });
    await db.insert(toolActionDeliveries).values({ companyId, issueId, actionRequestId, interactionId });
    await toolActionDeliveryService(db, t.heartbeat).deliver(actionRequestId);
    return { person, writer, interactionId };
  }

  /** Refuse the first decision like a deadlock victim. Its failure supersedes the named save hold. */
  async function afterSecondCommit(kind: Kind | "done" | "blocked", inGap: () => Promise<void>, beforeRetry?: () => Promise<void>,
    result: Record<string, unknown> | undefined = kind === "task" ? REVIEW : undefined) {
    await t.db.execute(sql`create or replace function refuse_decision() returns trigger language plpgsql as $$ begin raise exception 'deadlock detected' using errcode = '40P01'; end $$`);
    const gap = inTheGap(async () => {
      await inGap();
      await t.db.execute(sql`create trigger refuse_decision before insert on status_decisions for each row execute function refuse_decision()`);
    });
    const { second } = await failedSave(result);
    t.provider.result = undefined;
    await startServer();
    try {
      await gap;
      await expect.poll(async () => (await coordinator(second.id)).phase, { timeout: 60_000 }).toBe("retryable_failure");
      await beforeRetry?.();
      expect(await t.runs(), await report()).toHaveLength(2);
    } finally { await t.db.execute(sql`drop trigger if exists refuse_decision on status_decisions`); }
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(eq(nativeRunFinalizations.runId, second.id));
    await expect.poll(async () => (await coordinator(second.id)).phase, { timeout: 60_000 }).toBe("committed");
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 60_000 }).toBe("succeeded");
    expect((await t.holds()).find(h => h.cause === "native_workspace_sync_out_retry_exhausted")).toMatchObject({ status: "cancelled" });
    if (kind !== "chat") expect(await t.db.select({ status: statusDecisions.toStatus }).from(statusDecisions)
      .where(eq(statusDecisions.runId, second.id))).toEqual([{ status: kind === "task" ? "in_review" : kind }]);
    await t.drain();
    await t.drain();
  }

  boxIt.each([["task", "accepted"], ["chat", "rejected"], ["done", "accepted"]] as const)(
    "%s: tool decision %s before another person's message survives a second commit", (kind, status) => onTask(kind === "done" ? "task" : kind, async () => {
      let decision!: Awaited<ReturnType<typeof toolDecision>>, commentId!: string;
      // Keep the next message queued instead of automatically steering it into the decision's live turn.
      const settings = instanceSettingsService(t.db);
      await settings.updateExperimental({ enableQueuedMessageSteerCountdown: true });
      try {
        await afterSecondCommit(kind, async () => {
          decision = await toolDecision(status, kind === "chat");
          const [wake] = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
            eq(agentWakeupRequests.status, "deferred_issue_execution")));
          expect(wake, await report()).toMatchObject({ requestedByActorId: decision.person, payload: { interactionId: decision.interactionId,
            executionWait: { reason: "execution_recovery", recoveryActionId: expect.any(String) } } });
          if (kind === "chat") commentId = (await t.say(MAY)).id;
          else {
            commentId = randomUUID();
            await t.db.insert(issueComments).values({ id: commentId, companyId: t.companyId, issueId: t.issueId,
              authorType: "user", authorUserId: decision.writer, body: MAY });
            await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
              requestedByActorType: "user", requestedByActorId: decision.writer, payload: { issueId: t.issueId, commentId, mutation: "comment" },
              contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented" } });
          }
          expect(await waitingWakes(), await report()).toBe(2);
        });
      } finally {
        await settings.updateExperimental({ enableQueuedMessageSteerCountdown: false });
      }
      const after = (await t.runs()).slice(2);
      expect(after, await report()).toMatchObject([
        { status: "succeeded", contextSnapshot: { interactionId: decision.interactionId, interactionStatus: status } },
        { status: "succeeded", responsibleUserId: decision.writer, contextSnapshot: { wakeCommentId: commentId } },
      ]);
      // A task prompt can quote thread history. Check the two requests and the turn that actually carries the message.
      expect(after[0]!.contextSnapshot?.wakeCommentId).toBeFalsy();
      expect(after[1]!.contextSnapshot?.interactionId).toBeFalsy();
      expect((await t.turns())[3]?.text).toContain(MAY);
      expect(await waitingWakes()).toBe(0);
    }), 240_000);

  boxIt("a message with an execution_recovery wait survives a second commit", () => onTask("task", async () => {
    const { second } = await endedAfterSecondCommit(REVIEW);
    expect((await issue()).status).toBe("in_review");
    // As the recovery pass leaves the wait on restart. No worker can rewrite it before the drain.
    const updated = await t.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait,reason}', '"execution_recovery"')` })
      .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"))).returning();
    expect(updated).toMatchObject([{ payload: { executionWait: { recoveryActionId: expect.any(String) } } }]);
    await drainAfterRestart(second.id);
    expect(await t.heard(MAY), await report()).toBe(1);
    expect(await waitingWakes()).toBe(0);
  }), 300_000);

  async function drainAfterRestart(runId: string) {
    await startServer();
    await expect.poll(async () => (await t.runs()).find(run => run.id === runId)?.status, { timeout: 60_000 }).toBe("succeeded");
    await expect.poll(async () => (await t.holds()).some(hold => hold.status === "active"), { timeout: 60_000 }).toBe(false);
    await t.drain();
    await t.drain();
  }

  boxIt.each(["in_review", "done"])("the approvals page saves its decision until the result commits (%s)", status => onTask("task", async () => {
    const { companyId, agentId, issueId } = t, approvalId = randomUUID();
    const { second } = await endedAfterCommit(async () => {
      await t.db.insert(approvals).values({ companyId, id: approvalId, type: "request_board_approval",
        requestedByAgentId: agentId, status: "pending", payload: {} });
      await t.db.insert(issueApprovals).values({ companyId, approvalId, issueId });
      expect(await press(`/approvals/${approvalId}/approve`)).toMatchObject({ status: "approved" });
      expect(await t.runs()).toHaveLength(2);
      expect.soft(await waitingWakes(), await report()).toBe(1);
    }, status === "done" ? undefined : REVIEW);
    await drainAfterRestart(second.id);
    expect((await t.runs()).slice(2), await report()).toMatchObject([{ status: "succeeded",
      contextSnapshot: { approvalId, approvalStatus: "approved", wakeReason: "approval_approved" } }]);
    expect(await waitingWakes()).toBe(0);
  }), 240_000);

  boxIt.each(["chat", "task"] as const)("%s: the approval waits for another result attempt", kind => onTask(kind, async () => {
    const { companyId, agentId, issueId } = t, approvalId = randomUUID();
    await t.db.insert(approvals).values({ companyId, id: approvalId, type: "request_board_approval",
      requestedByAgentId: agentId, status: "pending", payload: {} });
    await t.db.insert(issueApprovals).values({ companyId, approvalId, issueId });
    await afterSecondCommit(kind, async () => {}, async () => {
      expect(await press(`/approvals/${approvalId}/approve`)).toMatchObject({ status: "approved" });
      expect.soft(await waitingWakes(), await report()).toBe(1);
    });
    expect((await t.runs()).slice(2), await report()).toMatchObject([{ status: "succeeded",
      contextSnapshot: { approvalId, approvalStatus: "approved", wakeReason: "approval_approved" } }]);
    expect(await waitingWakes()).toBe(0);
  }), 240_000);

  boxIt.each([["task", "save"], ["chat", "save"], ["task", "retry"], ["chat", "retry"]] as const)(
    "%s: withdrawing an approval during the %s reaches the requester once", (kind, stage) => onTask(kind, async () => {
      const { companyId, agentId, issueId } = t, approvalId = randomUUID();
      await t.db.insert(approvals).values({ companyId, id: approvalId, type: "request_board_approval",
        requestedByAgentId: agentId, status: "pending", payload: {} });
      await t.db.insert(issueApprovals).values({ companyId, approvalId, issueId });
      const withdraw = async () => {
        expect(await press(`/approvals/${approvalId}/cancel`, { reason: "Out of date." })).toMatchObject({
          status: "cancelled", decidedByUserId: t.owner,
        });
        expect(await t.runs()).toHaveLength(2);
        expect.soft(await waitingWakes(), await report()).toBe(1);
      };
      if (stage === "save") {
        const { second } = await endedAfterCommit(withdraw, kind === "task" ? REVIEW : undefined);
        await drainAfterRestart(second.id);
      } else {
        await afterSecondCommit(kind, async () => {}, withdraw);
      }
      expect((await t.runs()).slice(2), await report()).toMatchObject([{ status: "succeeded", agentId,
        contextSnapshot: { issueId, approvalId, approvalStatus: "cancelled", wakeReason: "approval_cancelled" } }]);
      expect(await waitingWakes()).toBe(0);
    }), 300_000);

  /** A message over the board's own route. The helper `say` puts the task in progress first, which hides where the save left it. */
  const write = async (body: string, userId?: string): Promise<string> => (await board("post", `/issues/${t.issueId}/comments`,
    { body, ...((await issue()).scope === "chat" ? { clientRequestId: randomUUID() } : {}) }, userId)).id;
  /** The turn ends blocked: on the owner's answer to this request, or on somebody outside. */
  const blockedOn = (approvalId?: string) => ({ reportedWorkDisposition: "blocked", summary: "This waits.", evidence: approvalId ? [{ ref: `approval:${approvalId}` }] : [],
    blocker: { scope: "task_wide", unblockAction: "The request is answered.", ...(approvalId ? { reasonCode: "permission_denied", owner: { kind: "user", name: "Owner" } }
      : { reasonCode: "external_dependency", owner: { kind: "external", name: "The bank" } }) } });
  async function askApproval(agentId = t.agentId) {
    const { companyId, issueId } = t, approvalId = randomUUID();
    await t.db.insert(approvals).values({ companyId, id: approvalId, type: "request_board_approval", requestedByAgentId: agentId, status: "pending", payload: {} });
    await t.db.insert(issueApprovals).values({ companyId, approvalId, issueId });
    return approvalId;
  }
  async function colleague() {
    const id = randomUUID(), now = new Date();
    await t.db.insert(authUsers).values({ id, name: "Colleague", email: `${id}@example.test`, emailVerified: true, createdAt: now, updatedAt: now });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", membershipRole: "admin", status: "active" });
    return id;
  }
  /** Runs `act` at this moment of the second turn's save. Without the countdown a message that waits would join the turn before it. */
  async function during(stage: "tries" | "save" | "gap" | "retry", result: Record<string, unknown> | undefined, act: () => Promise<void>) {
    await instanceSettingsService(t.db).updateExperimental({ enableQueuedMessageSteerCountdown: true });
    if (stage === "retry") return afterSecondCommit(result ? "blocked" : "chat", async () => {}, act, result);
    const gap = stage === "gap" ? inTheGap(act) : undefined;
    let done = stage !== "tries";
    await failedSave(result, async () => {
      if (!done) { done = true; await act(); }
      return t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    });
    t.provider.result = undefined;
    if (stage === "save") await act();
    await startServer();
    await gap;
  }
  /** These turns follow the first result by themselves: once each, in this order, in these persons' names. Nothing is left waiting. */
  async function expectTurns(...turns: Array<{ person: string; approvalId?: string; interactionId?: string; wakeCommentId?: string }>) {
    // A run that the hold refused before its start is no turn.
    const after = async () => (await t.runs()).slice(2).filter(run => run.errorCode !== "execution_reconciliation_required");
    await expect.poll(async () => (await after()).filter(run => run.status === "succeeded").length, { timeout: 90_000, interval: 250 }).toBe(turns.length).catch(() => undefined);
    const alone = (await after()).length;
    for (let i = 0; i < 3; i++) await t.drain();
    const seen = await report();
    expect.soft(alone, `turns without help ${seen}`).toBe(turns.length);
    expect.soft((await after()).map(run => ({ status: run.status, person: run.responsibleUserId, approvalId: run.contextSnapshot?.approvalId,
      interactionId: run.contextSnapshot?.interactionId, wakeCommentId: run.contextSnapshot?.wakeCommentId })), seen)
      .toEqual(turns.map(turn => ({ status: "succeeded", approvalId: undefined, interactionId: undefined, wakeCommentId: undefined, ...turn })));
    expect.soft(new Set((await t.opens()).map(open => open.thread)).size, "one conversation").toBe(1);
    expect(await waitingWakes(), seen).toBe(0);
  }

  boxIt.each([["approve", "save", "blocked"], ["approve", "gap", "blocked"], ["cancel", "gap", "blocked"], ["approve", "retry", "blocked"], ["approve", "gap", "yielded"]] as const)(
    "%s during the %s on a task whose turn ended %s: the agent gets the decision by itself", (decision, stage, ended) => onTask("task", async () => {
      const approvalId = await askApproval();
      await during(stage, ended === "blocked" ? blockedOn(approvalId) : YIELDED, async () => {
        await press(`/approvals/${approvalId}/${decision}`);
        expect(await t.runs()).toHaveLength(2);
      });
      await expectTurns({ person: t.owner, approvalId });
    }), 360_000);

  boxIt.each(["gap", "retry"] as const)("the owner's yes during the %s goes first and in the owner's name, then a colleague's message in theirs", stage => onTask("task", async () => {
    const approvalId = await askApproval(), mate = await colleague();
    let commentId = "";
    await during(stage, blockedOn(approvalId), async () => {
      await press(`/approvals/${approvalId}/approve`);
      commentId = await write(MAY, mate);
      expect(await t.runs()).toHaveLength(2);
    });
    await expectTurns({ person: t.owner, approvalId }, { person: mate, wakeCommentId: commentId });
  }), 360_000);

  boxIt.each(["blocked", "yielded"] as const)("a colleague's message during the save, then the owner's yes, on a task whose turn ended %s: each in its own name", ended => onTask("task", async () => {
    const approvalId = await askApproval(), mate = await colleague();
    let commentId = "";
    await during("gap", ended === "blocked" ? blockedOn(approvalId) : YIELDED, async () => {
      commentId = await write(MAY, mate);
      await press(`/approvals/${approvalId}/approve`);
    });
    await expectTurns({ person: mate, wakeCommentId: commentId }, { person: t.owner, approvalId });
  }), 360_000);

  // No hold stands yet, so the act has a run in line. The hold of the last try takes that run away.
  boxIt.each(["the owner's yes", "a withdrawal in a chat", "a tool's card", "a run started by hand", "a colleague's message", "the owner's yes before a colleague's message"] as const)(
    "%s between two tries of the save reaches the agent once", act => onTask(act.endsWith("chat") ? "chat" : "task", async () => {
      const approvalId = await askApproval(), mate = await colleague();
      const turns: Parameters<typeof expectTurns> = [];
      await during("tries", act.endsWith("chat") ? undefined : blockedOn(approvalId), async () => {
        if (act === "a tool's card") turns.push({ person: t.owner, interactionId: (await toolDecision("accepted", false, t.owner)).interactionId });
        else if (act === "a run started by hand") {
          await board("post", `/agents/${t.agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId } }, mate);
          turns.push({ person: mate });
        } else if (act !== "a colleague's message") {
          await press(`/approvals/${approvalId}/${act.startsWith("a withdrawal") ? "cancel" : "approve"}`);
          turns.push({ person: t.owner, approvalId });
        }
        if (act.endsWith("message")) turns.push({ person: mate, wakeCommentId: await write(MAY, mate) });
        await expect.poll(async () => (await t.runs()).length, { timeout: 10_000 }).toBe(3).catch(() => undefined);
      });
      // While a run is under way a card stays open, and the server looks for open cards again. That clock belongs to the app, not to these workers.
      if (act === "a tool's card") await toolActionDeliveryService(t.db, t.heartbeat).sweepPending();
      await expectTurns(...turns);
    }), 360_000);

  boxIt.each([["chat", "gap", "accepted"], ["chat", "save", "rejected"], ["chat", "retry", "accepted"], ["task", "gap", "accepted"]] as const)(
    "%s: a tool's card decided during the %s (%s) goes before the next message", (kind, stage, status) => onTask(kind, async () => {
      // On a task the owner's own next words may join the turn of the owner's decision. A colleague's have a turn of their own.
      const writer = kind === "task" ? await colleague() : t.owner;
      let interactionId = "", commentId = "";
      await during(stage, kind === "task" ? blockedOn() : undefined, async () => {
        ({ interactionId } = await toolDecision(status, false, t.owner));
        commentId = await write(MAY, writer);
        expect(await t.runs()).toHaveLength(2);
      });
      await expectTurns({ person: t.owner, interactionId }, { person: writer, wakeCommentId: commentId });
      // In between the chat did not go over to its person: that takes the message's run away if it stands in line by then.
      const decided = (await t.runs()).find(run => run.contextSnapshot?.interactionId === interactionId)!;
      expect(await t.db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.runId, decided.id), eq(activityLog.actorId, "conversation")))).toEqual([]);
    }), 360_000);

  boxIt.each([["task", "gap"], ["task", "retry"], ["chat", "gap"]] as const)("%s: a tool's card decided during the %s arrives also when nobody writes after it", (kind, stage) => onTask(kind, async () => {
    let interactionId = "";
    await during(stage, kind === "task" ? blockedOn() : undefined, async () => { ({ interactionId } = await toolDecision("accepted", false, t.owner)); });
    await expectTurns({ person: t.owner, interactionId });
  }), 360_000);

  boxIt.each(["blocked", "yielded"] as const)("a server that ends right after it has committed a result that leaves the task %s: the next one answers the person's message", ended => onTask("task", async () => {
    const held = await endedAfterCommit(async () => { await write(MAY); }, ended === "blocked" ? blockedOn() : YIELDED);
    expect((await issue()).status).toBe("blocked");
    await expectHeardByItself(held, [MAY]);
  }), RESTART_CASE_MS);

  boxIt("a server that ends right after such a commit: the next one brings the owner's yes first, then a colleague's message", () => onTask("task", async () => {
    const approvalId = await askApproval(), mate = await colleague();
    await instanceSettingsService(t.db).updateExperimental({ enableQueuedMessageSteerCountdown: true });
    let commentId = "";
    await endedAfterCommit(async () => {
      await press(`/approvals/${approvalId}/approve`);
      commentId = await write(MAY, mate);
    }, blockedOn(approvalId));
    expect((await issue()).status).toBe("blocked");
    await startServer();
    await expect.poll(async () => (await t.runs()).length, { timeout: BY_ITSELF_MS, interval: 250 }).toBeGreaterThan(2).catch(() => undefined);
    await expectTurns({ person: t.owner, approvalId }, { person: mate, wakeCommentId: commentId });
  }), RESTART_CASE_MS);

  boxIt.each(["a run started by hand, twice", "a decision on a secret", "the last child task closed"] as const)("%s during the save gives the agent one turn after it", act => onTask("task", async () => {
    const mate = await colleague();
    await during("gap", blockedOn(), async () => {
      if (act === "a decision on a secret") {
        await notifySecretProposalResolution({ issues: issueService(t.db), heartbeat: t.heartbeat as never, userId: t.owner, status: "approved",
          proposal: { originIssueId: t.issueId, kind: "binding", proposedName: null, configPath: "env.FIGURES" } });
      } else if (act === "the last child task closed") {
        const [child] = await t.db.insert(issues).values({ companyId: t.companyId, title: "March figures", status: "todo", parentId: t.issueId }).returning();
        await board("patch", `/issues/${child!.id}`, { status: "done" });
      } else for (let i = 0; i < 2; i++) {
        await board("post", `/agents/${t.agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId } }, mate);
      }
      // The board answers before the wake is saved.
      await expect.poll(waitingWakes, { timeout: 10_000 }).toBe(1).catch(() => undefined);
      expect(await t.runs()).toHaveLength(2);
    });
    await expectTurns({ person: act.startsWith("a run") ? mate : t.owner });
  }), 360_000);

  boxIt("a decision on a task that a person then pauses waits for the end of the pause", () => onTask("task", async () => {
    const approvalId = await askApproval();
    let pause = "";
    const gap = inTheGap(async () => {
      await press(`/approvals/${approvalId}/approve`);
      pause = (await press(`/issues/${t.issueId}/tree-holds`, { mode: "pause" })).hold.id;
    });
    const { second } = await failedSave(blockedOn(approvalId));
    t.provider.result = undefined;
    await startServer();
    await gap;
    await expect.poll(async () => (await coordinator(second.id)).phase, { timeout: 60_000 }).toBe("committed");
    for (let i = 0; i < 3; i++) await t.drain();
    expect.soft(await t.runs(), await report()).toHaveLength(2);
    expect.soft(await waitingWakes(), await report()).toBe(1);
    await press(`/issues/${t.issueId}/tree-holds/${pause}/release`);
    await expectTurns({ person: t.owner, approvalId });
  }), 360_000);

  boxIt("two decisions on secrets during the save each reach the agent", () => onTask("task", async () => {
    await during("gap", blockedOn(), async () => {
      for (const configPath of ["env.FIGURES", "env.TOTALS"]) await notifySecretProposalResolution({ issues: issueService(t.db), heartbeat: t.heartbeat as never,
        userId: t.owner, status: "approved", proposal: { originIssueId: t.issueId, kind: "binding", proposedName: null, configPath } });
      await expect.poll(waitingWakes, { timeout: 10_000 }).toBe(2).catch(() => undefined);
      expect(await t.runs()).toHaveLength(2);
    });
    await expectTurns({ person: t.owner }, { person: t.owner });
  }), 360_000);

  boxIt("an answer that waits behind another hold than a save's ends when a person cancels the task with its child tasks", () => onTask("task", async () => {
    t.provider.result = YIELDED;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const card = randomUUID();
    await t.db.insert(issueThreadInteractions).values({ id: card, companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", status: "pending",
      continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, sourceRunId: first!.id, addresseeUserId: t.owner, requestedResolverPolicy: "human_only",
      effectiveResolverPolicy: "human_only", payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single",
        options: [{ id: "april", label: "April" }] }] } });
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", ownerType: "board",
      cause: "legacy_execution_requires_reconciliation", fingerprint: first!.id, evidence: { runId: first!.id }, nextAction: "Verify execution outcome" });
    await press(`/issues/${t.issueId}/interactions/${card}/respond`, { answers: [{ questionId: "month", optionIds: ["april"] }] });
    const answer = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
      sql`${agentWakeupRequests.payload}->>'interactionId' = ${card}`))).map(wake => wake.status);
    await expect.poll(answer, { timeout: 10_000 }).toEqual(["deferred_issue_execution"]).catch(() => undefined);
    expect(await answer(), await report()).toEqual(["deferred_issue_execution"]);
    await press(`/issues/${t.issueId}/tree-holds`, { mode: "cancel" });
    expect(await answer(), await report()).toEqual(["cancelled"]);
  }), 240_000);

  const notices = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
    .map(comment => comment.body).filter(body => body.includes("is saved, but the agent has not started on it"));
  boxIt.each(["done", "cancelled", "backlog", "cancelled, with its child tasks"])("a decision on a task that a person then sets to %s: the task says why it waits, and it goes when the task is open again", status => onTask("task", async () => {
    const approvalId = await askApproval();
    const gap = inTheGap(async () => {
      await press(`/approvals/${approvalId}/approve`);
      if (status.startsWith("cancelled,")) await press(`/issues/${t.issueId}/tree-holds`, { mode: "cancel" });
      else await board("patch", `/issues/${t.issueId}`, { status });
    });
    await failedSave(YIELDED);
    t.provider.result = undefined;
    await startServer();
    await gap;
    await expect.poll(notices, { timeout: 90_000, interval: 250 }).toHaveLength(1).catch(() => undefined);
    for (let i = 0; i < 3; i++) await t.drain();
    expect.soft(await notices(), await report()).toEqual([expect.stringContaining("An approval is saved")]);
    expect.soft(await t.runs(), await report()).toHaveLength(2);
    await board("patch", `/issues/${t.issueId}`, { status: "todo" });
    const brought = async () => (await t.runs()).filter(run => run.contextSnapshot?.approvalId === approvalId).map(run => [run.status, run.responsibleUserId]);
    // Closing the task broke the recovery off, so its next run can fail to open the old box. The server then goes on from the last save by itself.
    await stopServer();
    await serverWorksUntil(t, async () => (await brought())[0]?.[0] === "succeeded", 180_000);
    for (let i = 0; i < 3; i++) await t.drain();
    expect.soft(await brought(), await report()).toEqual([["succeeded", t.owner]]);
    expect(await waitingWakes(), await report()).toBe(0);
  }), 360_000);

  boxIt.each(["an approval", "a tool's card"] as const)("%s whose run is still in line when a person blocks the task waits, and goes when the task is open again", act => onTask("task", async () => {
    const approvalId = act === "an approval" ? await askApproval() : undefined;
    const gap = inTheGap(async () => {
      if (approvalId) await press(`/approvals/${approvalId}/approve`); else await toolDecision("accepted", false);
      closeProcessRunAdmission();
    });
    await failedSave(REVIEW);
    t.provider.result = undefined;
    await startServer();
    await gap;
    const mine = async () => (await t.runs()).slice(2).map(run => run.status);
    await expect.poll(mine, { timeout: 90_000 }).toEqual(["queued"]);
    await board("patch", `/issues/${t.issueId}`, { status: "blocked", unblockDescriptor: { owner: "board", action: "The bank answers." } });
    resetProcessRunAdmissionForTests();
    await t.heartbeat.resumeQueuedRuns();
    await expect.poll(mine, { timeout: 60_000 }).toEqual(["cancelled"]);
    await expect.poll(notices, { timeout: 60_000, interval: 250 }).toHaveLength(1).catch(() => undefined);
    expect.soft(await waitingWakes(), await report()).toBe(1);
    expect.soft(await notices(), await report()).toHaveLength(1);
    await board("patch", `/issues/${t.issueId}`, { status: "todo" });
    await expect.poll(async () => { await t.drain(); return (await mine()).filter(status => status === "succeeded").length; }, { timeout: 90_000, interval: 1_000 }).toBeGreaterThan(0).catch(() => undefined);
    expect((await t.runs()).slice(2).filter(run => run.status === "succeeded" && (approvalId ? run.contextSnapshot?.approvalId === approvalId : Boolean(run.contextSnapshot?.interactionId))), await report()).toHaveLength(1);
  }), 360_000);

  // While the save is tried, the run still shows its Stop. Later the page offers none.
  boxIt.each(["task", "chat"] as const)("%s: a Stop during the save holds back what a person did before it, and the next message brings the decision along", kind => onTask(kind, async () => {
    const approvalId = kind === "task" ? await askApproval() : undefined, mate = await colleague();
    let interactionId: string | undefined;
    await during("tries", approvalId ? blockedOn(approvalId) : undefined, async () => {
      if (approvalId) await press(`/approvals/${approvalId}/approve`); else ({ interactionId } = await toolDecision("accepted", false, t.owner));
      if (kind === "task") {
        await board("post", `/agents/${t.agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: t.issueId } }, mate);
        // Such a message goes out by itself, as without a failed save. Its turn closes the task, and that doesn't free the decision either.
        await write(MAY);
      }
      expect((await press(`/heartbeat-runs/${(await t.runs())[1]!.id}/cancel`)).resultJson).toMatchObject({ personStop: { userId: t.owner } });
    });
    // While a run is under way a card stays open, and the server looks for open cards again. That clock belongs to the app, not to these workers.
    if (interactionId) await toolActionDeliveryService(t.db, t.heartbeat).sweepPending();
    await expect.poll(async () => (await coordinator((await t.runs())[1]!.id)).phase, { timeout: 90_000 }).toBe("committed");
    await expect.poll(notices, { timeout: 90_000, interval: 250 }).toHaveLength(1).catch(() => undefined);
    for (let i = 0; i < 3; i++) await t.drain();
    expect.soft(await notices(), await report()).toEqual([expect.stringMatching(/a person pressed Stop after it\. It goes to the agent with the next message\.$/)]);
    if (kind === "task") await expect.poll(async () => { await t.drain(); return (await issue()).status; }, { timeout: 90_000, interval: 1_000 }).toBe("done");
    const brought = async () => (await t.runs()).filter(run => run.startedAt && (approvalId ? run.contextSnapshot?.approvalId === approvalId : run.contextSnapshot?.interactionId === interactionId)).map(run => run.status);
    expect.soft(await brought(), await report()).toEqual([]);
    const wakes = await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.reason, "manual")));
    expect.soft(wakes.filter(wake => /^Not started: (a person pressed Stop after it|the task is done)$/.test(wake.error ?? "")).map(wake => wake.status), await report()).toEqual(["cancelled"].slice(kind === "task" ? 0 : 1));
    await write(JUNE);
    await expect.poll(() => t.heard(JUNE), { timeout: 90_000 }).toBeGreaterThan(0).catch(() => undefined);
    await expect.poll(async () => { await t.drain(); return waitingWakes(); }, { timeout: 60_000, interval: 1_000 }).toBe(0).catch(() => undefined);
    expect.soft(await brought(), await report()).toEqual(["succeeded"]);
    expect.soft(await notices()).toHaveLength(1);
    expect(await waitingWakes(), await report()).toBe(0);
  }), 400_000);

  boxIt("a yes to an agent that doesn't have the task starts nothing, and the task says so", () => onTask("task", async () => {
    const [mine] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)), helper = randomUUID();
    await t.db.insert(agents).values({ ...mine!, id: helper, name: "Helper" });
    const approvalId = await askApproval(helper);
    await during("gap", REVIEW, async () => { await press(`/approvals/${approvalId}/approve`); });
    await expect.poll(notices, { timeout: 90_000, interval: 250 }).toEqual([expect.stringContaining("another agent has the task")]);
    for (let i = 0; i < 3; i++) await t.drain();
    expect(await notices()).toHaveLength(1);
    expect(await t.runs(), await report()).toHaveLength(2);
  }), 360_000);

  boxIt("two servers that look at a kept decision at the same moment say it once", () => onTask("task", async () => {
    const approvalId = await askApproval();
    const gap = inTheGap(async () => {
      await press(`/approvals/${approvalId}/approve`);
      await board("patch", `/issues/${t.issueId}`, { status: "done" });
    });
    await failedSave(YIELDED);
    await startServer();
    await gap;
    await expect.poll(notices, { timeout: 90_000, interval: 250 }).toHaveLength(1);
    await stopServer();
    const { settleKeptActs } = await import("../acts-during-save.fork.js");
    const waiting = async () => (await t.db.execute(sql`select 1 from pg_locks where not granted and locktype in ('transactionid', 'tuple')`)).length;
    let looks: Promise<unknown>[] = [];
    // The task stands elsewhere now, so there is something new to say. Both have read that before either of them can write it.
    await t.db.transaction(async tx => {
      await tx.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
      await t.db.update(agentWakeupRequests).set({ payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait,toldAt}', '"todo"')` })
        .where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      looks = [1, 2].map(() => settleKeptActs(t.db, { companyId: t.companyId }, null));
      await expect.poll(waiting, { timeout: 10_000 }).toBe(2);
    });
    await Promise.all(looks);
    expect(await notices(), await report()).toHaveLength(2);
  }), 360_000);

  // Hold a failed wake just before its error write, without holding the issue lock. A replacement can now
  // fail (or succeed) before we let the previous worker finish. Only the report's lease clock is advanced.
  async function stalledFailures(body: (stall: () => Promise<() => Promise<void>>, succeed: () => Promise<void>, taskId: string) => Promise<void>) {
    await t.wake();
    const taskId = await reportOwed();
    await t.db.execute(sql`create or replace function refuse_report() returns trigger language plpgsql as $$ begin raise exception 'report refused'; end $$`);
    await t.db.execute(sql`create trigger refuse_report before insert on agent_wakeup_requests for each row
      when (new.reason = 'chat_task_completed') execute function refuse_report()`);
    const succeed = () => t.db.execute(sql`drop trigger if exists refuse_report on agent_wakeup_requests`).then(() => {});
    await t.db.execute(sql`create sequence failure_order start 4111`);
    await t.db.execute(sql`create or replace function stall_failure() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock(nextval('failure_order')); return null; end $$`);
    await t.db.execute(sql`create trigger stall_failure before update of error on chat_completion_deliveries
      for each statement execute function stall_failure()`);
    let key = 4110;
    const workers = [0, 1].map(() => chatCompletionDeliveryService(t.db, t.heartbeat as never));
    const pending = new Set<() => Promise<void>>();
    async function stall() {
      const lock = ++key;
      let release!: () => void, failure!: Promise<void>;
      const gate = new Promise<void>(resolve => { release = resolve; });
      const held = t.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(${lock})`);
        await t.db.update(chatCompletionDeliveries).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(chatCompletionDeliveries.taskId, taskId));
        failure = workers[lock % 2]!.sweepPending({ companyId: t.companyId, taskId });
        await gate;
      });
      const finish = async () => { release(); await held; await failure; pending.delete(finish); };
      pending.add(finish);
      await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory'
        and not granted and objid = ${lock}`)).length, { timeout: 60_000 }).toBe(1);
      return finish;
    }
    try { await body(stall, succeed, taskId); }
    finally {
      for (const finish of pending) await finish();
      await succeed();
      await t.db.execute(sql`drop trigger stall_failure on chat_completion_deliveries`);
      await t.db.execute(sql`drop sequence failure_order`);
    }
  }

  boxIt("alternating workers exhaust five numbered tries even if every lease changes hands", () => onTask("chat", async () => {
    await stalledFailures(async (stall, _succeed, taskId) => {
      let late = await stall();
      // The replacement claims the same number. Each worker loses the lease before writing its failure.
      for (let i = 1; i <= 9; i++) {
        const next = await stall();
        await late();
        expect.soft(await deliveryFor(taskId)).toMatchObject({ attempts: Math.ceil(i / 2), status: "pending",
          error: expect.stringContaining("agent_wakeup_requests") });
        late = next;
      }
      await late();
      expect(await deliveryFor(taskId)).toMatchObject({ attempts: 5, status: "exhausted", error: expect.stringContaining("agent_wakeup_requests") });
    });
  }), 240_000);

  boxIt("a late failure leaves the replacement worker's successful report alone", () => onTask("chat", async () => {
    await stalledFailures(async (stall, succeed, taskId) => {
      const late = await stall();
      await succeed();
      await passes("chat", 2);
      const delivered = await deliveryFor(taskId);
      expect(delivered).toMatchObject({ status: "delivered", attempts: 0 });
      await late();
      expect(await deliveryFor(taskId)).toEqual(delivered);
    });
  }), 240_000);

  /** The wake itself hangs for 61 seconds, longer than the delivery's lease of 60, and then the database refuses it. */
  async function slowRefusal(body: () => Promise<void>) {
    await t.db.execute(sql`create or replace function slow_refusal() returns trigger language plpgsql as $$ begin
      perform pg_sleep(61); raise exception 'the database refused the wake'; end $$`);
    await t.db.execute(sql`create trigger slow_refusal before insert on agent_wakeup_requests for each row
      when (new.reason = 'chat_task_completed') execute function slow_refusal()`);
    try { await body(); } finally { await t.db.execute(sql`drop trigger slow_refusal on agent_wakeup_requests`); }
  }

  boxIt("a report whose wake hangs for longer than the lease and then fails is given up after its fifth try", () => onTask("chat", async () => {
    await t.wake();
    const taskId = await reportOwed(3);
    await slowRefusal(async () => {
      await sweep("chat");
      expect.soft(await deliveryFor(taskId)).toMatchObject({ status: "pending", attempts: 4, error: expect.stringContaining("agent_wakeup_requests") });
      await sweep("chat");
    });
    expect(await deliveryFor(taskId)).toMatchObject({ status: "exhausted", attempts: 5 });
  }), 300_000);

  boxIt("two workers whose wakes hang and fail count their shared try once, even when the late worker fails first", () => onTask("chat", async () => {
    await t.wake();
    const taskId = await reportOwed(1);
    await slowRefusal(async () => {
      const late = sweep("chat");
      // The next worker comes a few seconds later, so the late one fails well before it.
      await expect.poll(async () => (await t.db.execute(sql`select 1 from pg_stat_activity where wait_event = 'PgSleep'
        and query_start < clock_timestamp() - interval '3 seconds'`)).length, { timeout: 30_000 }).toBe(1);
      const next = sweep("chat");
      await late;
      expect.soft(await deliveryFor(taskId), "the late worker counts the failure").toMatchObject({ status: "pending", attempts: 2,
        error: expect.stringContaining("agent_wakeup_requests") });
      await next;
    });
    expect(await deliveryFor(taskId)).toMatchObject({ status: "pending", attempts: 2 });
  }), 300_000);

  boxIt.each(["the wake", "the run before its start"] as const)("a report whose fifth try meets the agent's daily limit at %s goes out the next day, also when a person's turn holds it first", at => onTask("chat", async () => {
    await t.wake();
    const taskId = await reportOwed(4);
    const dailyRuns = async (maxDailyRuns: number | null) => {
      const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
      await t.db.update(agents).set({ runtimeConfig: { ...agent!.runtimeConfig, heartbeat: { ...agent!.runtimeConfig?.heartbeat as object, maxDailyRuns } } }).where(eq(agents.id, t.agentId));
    };
    if (at === "the wake") {
      await dailyRuns(1);
      await sweep("chat"); // It is refused here, and the next pass reads that.
    } else {
      closeProcessRunAdmission();
      await sweep("chat");
      await dailyRuns(1);
      resetProcessRunAdmissionForTests();
      await t.drain();
      expect((await t.runs())[1], await report()).toMatchObject({ status: "cancelled", startedAt: null, errorCode: "heartbeat.daily_run_limit" });
    }
    await sweep("chat");
    expect.soft(await deliveryFor(taskId)).toMatchObject({ status: "pending", attempts: 4, targetRunId: null });
    expect.soft((await deliveryFor(taskId)).nextAttemptAt, "it waits for the next day").toEqual(new Date(new Date().setUTCHours(24, 0, 0, 0)));
    // The next day a person's message comes first, and its turn is still in line at two of the report's passes.
    await dailyRuns(null);
    closeProcessRunAdmission();
    await t.say("What happened in June?");
    await sweep("chat");
    await sweep("chat");
    expect.soft(await deliveryFor(taskId)).toMatchObject({ status: "pending" });
    resetProcessRunAdmissionForTests();
    await passes("chat", 3);
    expect(await deliveryFor(taskId), await report()).toMatchObject({ status: "delivered", attempts: 4 });
  }), 240_000);
});

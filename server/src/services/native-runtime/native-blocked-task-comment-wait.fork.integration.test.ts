// Fork: a person's or an agent's comment starts a run on a blocked task too, and past an open dependency. When another server
// holds the conversation warm, that run waits for it, and it has to stay let in while it waits: it was refused at every
// re-check, although the other server had handed the conversation over. If the wait ends before a turn, the next run must
// get the message once, in the same conversation. Real queue, workers, PostgreSQL, executor and Runner; the other server
// is a process of its own. The provider and sandbox service are stand-ins.
import { randomUUID } from "node:crypto";
import { chmod, cp, stat } from "node:fs/promises";
import { dirname, join, relative } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issues, issueTreeHolds, nativeRunFinalizations, workspaceOperations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { describeReattachPreparationFailure } from "../heartbeat/reattach-preparation-failure.js";
import { issueService } from "../issues.js";
import { deferNativeControllerRecovery, deferNativeRunForBusyAgentDirectory } from "./native-controller-recovery.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a comment on a blocked task whose conversation another server holds", () => {
  // Hooks run in list order: close the warm sessions before nativeRestartFixture closes the database.
  afterEach(async () => {
    for (const worker of workers.splice(0)) await worker.stop();
    await stopSignals?.();
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator>;
  const workers: { stop(): unknown }[] = [];
  async function setup(agentFiles: boolean) {
    t = await refusingSandboxTask(fixture, { agentFiles });
    // Servers that overlap hear each other as in a deployment.
    coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  }
  async function startWorkers() {
    const canRun = () => true, { heartbeat } = t;
    const cleanup = registerEnvironmentCleanupWork(t.db, coordinator, { canRun, minimumSpacingMs: 500,
      sweepPending: backoffMs => heartbeat.sweepPendingCleanupLeases({ backoffMs }) });
    const recovery = registerWorkspaceRecoveryWork(t.db, coordinator, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      heartbeat.resumeRemoteStopComments, canRun);
    const started = [recovery, heartbeat.registerNativeEnvironmentSettlementWork(coordinator, canRun),
      heartbeat.registerResidualRecoveryWork(coordinator, canRun), heartbeat.registerDeferredReceiptWork(coordinator, canRun),
      heartbeat.registerRunDispatchWork(coordinator, canRun), heartbeat.registerCancelledWorkspacePreservationWork(coordinator, canRun), cleanup];
    workers.push(...started);
    for (const worker of started) await worker.ready;
  }
  const rollback = new Error("end of a branch");
  const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
    .catch(error => { if (error !== rollback) throw error; });

  /** An assignment never waits here: it starts a conversation of its own. A start by hand carries the old one on. */
  type Wake = "comment" | "by hand";
  /** One turn on the other server, which keeps the session warm. Then a wake starts a run here, and it waits. */
  async function runWaits(status: "in_progress" | "blocked" | "todo", dependency: boolean, wake: Wake = "comment", agentFiles = false) {
    await setup(agentFiles);
    if (agentFiles) {
      // Each server has a separate home. Give both the test agent's managed instructions.
      const files = relative(fixture.current.paperclipHome, t.agentFiles);
      expect(files.startsWith("instances/")).toBe(true);
      await cp(t.agentFiles, join(dirname(t.controller), "server0/home", files), { recursive: true });
    }
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (dependency) await openDependency();
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: WORDS }).returning();
    await t.heartbeat.wakeup(t.agentId, wake === "comment" ? { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } }
      : { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
    await t.drain();
    const second = (await t.runs())[1]!;
    // The queue itself marks a comment's run that it lets past an open dependency.
    expect(second.contextSnapshot?.dependencyBlockedInteraction).toBe(dependency ? true : undefined);
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    expect((await claim()).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: first!.id } });
    // The other server hears the request, closes its session and says so on its run.
    await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id)))[0]!.failureDetail,
      { timeout: 30_000, interval: 250 }).toMatchObject({ warmSessionClosed: {} });
    return { comment: comment!, second, claim };
  }
  async function openDependency(db: Db = t.db) {
    const blocker = randomUUID();
    await db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    return blocker;
  }
  /** Someone sets the task to blocked while the run waits, as the board and the agent's tool do. */
  const block = (who: "person" | "agent") => issueService(t.db).update(t.issueId, { status: "blocked",
    ...(who === "person" ? { actorUserId: t.owner } : { actorAgentId: t.agentId }) });
  const take = (db: Db, runId: string, minutes = 1) => claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: "here",
    now: new Date(Date.now() + minutes * 60_000), deferIneligible: false, onError: error => { throw error; } });
  /** The run is taken after its wait, and that claim comes back before any turn. */
  async function comesBack({ second, claim }: Awaited<ReturnType<typeof runWaits>>, how: "failed preparation" | "busy files") {
    expect(await take(t.db, second.id)).toMatchObject([{ runId: second.id }]);
    const held = await claim(), owned = { companyId: t.companyId, runId: second.id, leaseOwner: held.leaseOwner! };
    if (how === "busy files") expect(await deferNativeRunForBusyAgentDirectory(t.db, { ...owned, retryAt: new Date(), maxDeferrals: 3 })).toBe("deferred");
    else expect(await handBackFailedResumePreparation({ db: t.db, ...owned, attempt: held.attempt, nextAttemptAt: new Date(),
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never })).toMatchObject({ outcome: "handed_back" });
    expect((await claim()).failureCode).toBe(how === "busy files" ? "agent_directory_operation_busy" : "resume_preparation_failed");
  }

  type Case = [string, { status?: "blocked" | "todo"; dependency?: true; wake?: Wake; back?: Parameters<typeof comesBack>[1]; then?: () => Promise<unknown> }];
  boxIt.each<Case>([
    ["the task is in progress", {}],
    ["the task is blocked by another task", { status: "blocked", dependency: true }],
    ["the task is in progress and waits for another one", { dependency: true }],
    ["a todo task gains a dependency while waiting", { status: "todo", then: openDependency }],
    ["a todo task already waits on a dependency", { status: "todo", dependency: true }],
    ["a person blocks the task meanwhile", { then: () => block("person") }],
    ["the task's own agent blocks it meanwhile", { then: () => block("agent") }],
    ["the task's own agent blocks it meanwhile, and it waits for another one", { then: async () => { await openDependency(); await block("agent"); } }],
    ["a start by hand, and the task is blocked meanwhile", { wake: "by hand", then: () => block("agent") }],
    ["its preparation fails, then a person blocks the task", { back: "failed preparation", then: () => block("person") }],
    ["the agent's files are busy, then a person blocks the task", { back: "busy files", then: () => block("person") }],
  ])("is answered in the same conversation once the other server has closed it: %s", async (_how, { status = "in_progress" as const, dependency = false, wake = "comment", back, then }) => {
    const waiting = await runWaits(status, dependency, wake), { second } = waiting;
    if (back) await comesBack(waiting, back);
    await then?.();
    // The server's own re-check, as often as the wait is due. The bound of the wait is ten minutes away.
    for (const end = Date.now() + 45_000; Date.now() < end && (await t.runs())[1]!.status === "running";) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${second.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    const opens = await t.opens();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    if (wake === "comment") expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    // An answer on a blocked task checks nothing out: the task still waits for the other one.
    if (status === "todo" || dependency) expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  // Setup reached the configuration comparison (heartbeat/workspaces.ts), not a project command.
  const compared = (runId: string) => t.db.insert(workspaceOperations).values({ companyId: t.companyId, heartbeatRunId: runId,
    phase: "workspace_config_freshness", status: "succeeded", finishedAt: new Date() });
  const pause = (mode: "pause" | "resume") => issueTreeControlService(t.db).createHold(t.companyId, t.issueId,
    { mode, actor: { actorType: "user", actorId: t.owner } });

  boxIt.each([
    ["owner", "bound"], ["busy files", "bound"], ["failed preparation", "bound"],
    ["busy files", "exhausted"], ["failed preparation", "exhausted"],
  ] as const)("gives up a claim inside the attempt: %s (%s), then answers once without Retry", async (how, end) => {
    const waiting = await runWaits("in_progress", false), { second, claim } = waiting;
    // Make the existing wait overdue, then let the product take it. The attempt reads the database clock.
    if (end === "bound") await t.db.update(nativeRunFinalizations).set({
      failureDetail: sql`jsonb_set(${nativeRunFinalizations.failureDetail}, '{waitingForOwner,since}', to_jsonb(clock_timestamp() - interval '601 seconds'))`,
    }).where(eq(nativeRunFinalizations.runId, second.id));
    const owner = (await claim()).failureDetail!.waitingForOwner as { runId: string; controllerBootId: string };
    const [taken] = await take(t.db, second.id);
    expect(taken).toMatchObject({ runId: second.id });
    await pause("pause");
    await startWorkers();
    await compared(second.id);
    const input = { companyId: t.companyId, ...taken!, retryAt: new Date() };
    if (how === "failed preparation") {
      await handBackFailedResumePreparation({ db: t.db, ...input, nextAttemptAt: input.retryAt, maxHandBacks: end === "bound" ? 3 : 0,
        failure: describeReattachPreparationFailure(new Error("instructions"), "instructions") });
    } else if (end === "exhausted") {
      await deferNativeRunForBusyAgentDirectory(t.db, { ...input, maxDeferrals: 0 });
    } else {
      const result = how === "owner"
        ? deferNativeControllerRecovery(t.db, { ...input, agentId: t.agentId, issueId: t.issueId, waitingForOwner: owner })
        : deferNativeRunForBusyAgentDirectory(t.db, { ...input, maxDeferrals: 3 });
      await expect(result).rejects.toMatchObject({ code: "native_warm_owner_handover_timeout" });
    }
    await expectAnswer(waiting, end === "bound" ? "native_warm_owner_handover_timeout" : "adapter_failed");
  }, 260_000);

  boxIt.each([
    ["failed preparation", "open"], ["busy files", "open"],
    ["failed preparation", "open dependency"], ["busy files", "open dependency"],
    ["failed preparation", "person blocked"], ["busy files", "person blocked"],
  ] as const)("ends at the original ten minutes under a pause after %s (%s), then answers once without Retry", async (how, why) => {
    const waiting = await runWaits("in_progress", why === "open dependency"), { second, claim } = waiting;
    const original = (await claim()).failureDetail!.waitingForOwner as { since: string };
    const bound = Date.parse(original.since) + 600_000;
    if (why === "person blocked") await block("person");
    await compared(second.id);
    await comesBack(waiting, how);
    await pause("pause");
    const look = (db: Db, at: number) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(at), deferIneligible: false, onError: error => { throw error; } });
    await branch(async db => {
      await db.update(heartbeatRuns).set({ resultJson: { executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } })
        .where(eq(heartbeatRuns.id, second.id));
      expect(await look(db, bound)).toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id)))[0]!.status, "Stop owns this end").toBe("running");
    });
    await branch(async db => {
      expect(await look(db, bound + 60_000)).toEqual([]);
      expect.soft((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id)))[0]!.status, "late re-check").toBe("failed");
    });
    expect(await look(t.db, bound - 1)).toEqual([]);
    expect((await t.runs())[1]!.status).toBe("running");
    expect.soft((await claim()).nextAttemptAt?.getTime(), "never past the first wait's bound").toBe(bound);
    await startWorkers();
    expect(await look(t.db, bound)).toEqual([]);
    expect(await look(t.db, bound + 60_000)).toEqual([]);
    await expectAnswer(waiting, "native_warm_owner_handover_timeout");
  }, 260_000);

  boxIt("parks the message instead of offering it again if the replacement also waits and fails", async () => {
    const { second, comment } = await runWaits("in_progress", false);
    // The claim has the receipt that got a replacement through the queue.
    await t.db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({
      handedBackInput: { sourceRunId: (await t.runs())[0]!.id, status: "in_progress", statusVersion: 0, lastStatusDecisionId: null },
    })}::jsonb` }).where(eq(agentWakeupRequests.id, second.wakeupRequestId!));
    await pause("pause");
    await take(t.db, second.id, 11);
    await expectParked(second.id, comment.id);
  }, 200_000);

  async function expectParked(runId: string, commentId: string) {
    const [saved] = await t.db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${runId}`));
    expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: {
      preDispatchInputOnly: true, _paperclipWakeContext: { wakeCommentIds: [commentId] },
    } });
    expect(await t.heard(WORDS)).toBe(0);
    const comments = await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    expect(comments.filter(c => c.body.includes("Retry") && c.body.includes("saved"))).toHaveLength(1);
  }

  boxIt.each(["opens again", "stays shut"])("uses all attempts with an open dependency; the test agent's directory %s", async how => {
    const waiting = await runWaits("in_progress", true, "comment", true), { second } = waiting;
    const directory = dirname(t.agentFiles);
    const mode = (await stat(directory)).mode & 0o777;
    await chmod(directory, 0);
    try {
      await startWorkers();
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, second.id));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 150_000, interval: 100 }).not.toBe("running");
      const run = (await t.runs())[1]!;
      expect([run.status, run.errorCode, run.contextSnapshot?.resumePreparationHandBacks]).toEqual(["failed", "adapter_failed", 3]);
      const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      expect(task!.status).toBe("in_progress");
      expect(task!.executionRunId).not.toBe(second.id);
      if (how === "stays shut") {
        const recovery = t.heartbeat.registerIssueStateRecoveryWork(coordinator, () => true);
        workers.push(recovery);
        await recovery.ready;
        await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 110_000, interval: 250 }).toBe("failed");
        await t.heartbeat.drainActiveRunExecutions();
        const runs = await t.runs();
        expect(runs).toHaveLength(3);
        await expectParked(runs[2]!.id, waiting.comment.id);
        return;
      }
    } finally {
      await chmod(directory, mode);
    }
    await answered(waiting);
  }, 300_000);

  boxIt.each(["open dependency", "person blocked"])("answers after all preparation tries fail without a pause (%s)", async why => {
    const waiting = await runWaits("in_progress", why === "open dependency"), { second } = waiting;
    if (why === "person blocked") await block("person");
    for (let i = 0; i < 4; i++) {
      const [taken] = await take(t.db, second.id);
      expect(taken).toMatchObject({ runId: second.id });
      await compared(second.id);
      if (i === 3) await startWorkers();
      await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, ...taken!, nextAttemptAt: new Date(),
        failure: describeReattachPreparationFailure(new Error("instructions"), "instructions") });
    }
    expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode: "adapter_failed", contextSnapshot: { resumePreparationHandBacks: 3 } });
    await answered(waiting);
  }, 260_000);

  async function expectAnswer(waiting: Awaited<ReturnType<typeof runWaits>>, errorCode: string) {
    const { second, claim } = waiting;
    const folder = second.runnerProfileJson!.remoteWorkspace as { state: string; workspaceId: string; remoteCwd: string };
    expect(folder.state).toBe("prepared");
    expect.soft((await claim()).failureDetail).toMatchObject({ refusedWaiterEndedAtBound: true });
    expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode });
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ executionRunId: null, checkoutRunId: null });
    const saved = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${second.id}`));
    expect(saved.map(w => w.status)).toEqual(["deferred_issue_execution"]);
    expect(saved[0]!.payload).toMatchObject({ _paperclipWakeContext: { wakeCommentIds: [waiting.comment.id] } });
    const workspace = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, folder.workspaceId)))[0]!;
    // Only the server workers settle the prepared folder and return its box.
    await expect.poll(async () => (await workspace()).metadata?.remoteWorkspace, { timeout: 90_000, interval: 250 })
      .toMatchObject({ dirty: false, writerRunId: null });
    await expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id)))[0]?.status,
      { timeout: 90_000, interval: 250 }).toBe("released");
    await pause("resume");
    await answered(waiting);
  }

  async function answered({ second }: Awaited<ReturnType<typeof runWaits>>) {
    const folder = second.runnerProfileJson!.remoteWorkspace as { workspaceId: string; remoteCwd: string };
    await expect.poll(async () => (await t.runs()).slice(2).map(r => [r.status, r.errorCode]), { timeout: 100_000 }).toEqual([["succeeded", null]]);
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs())[2]!.runnerProfileJson!.remoteWorkspace).toMatchObject({ workspaceId: folder.workspaceId, remoteCwd: folder.remoteCwd });
    const [workspace] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, folder.workspaceId));
    expect(workspace!.metadata?.remoteWorkspaceAbandonedEpochs).toBeUndefined();
    const opens = await t.opens();
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect(t.boxes.size).toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
  }

  boxIt("keeps its run let in when a preparation fails, is refused as before when the comment is gone, and ends its wait when paused", async () => {
    const { comment, second, claim } = await runWaits("blocked", true);
    const due = (db: Db) => take(db, second.id);
    await branch(async db => {
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment is gone").toEqual([]);
    });
    await branch(async db => {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, t.issueId));
      expect(await due(db), "the task is done, and a comment starts a run there too").toMatchObject([{ runId: second.id }]);
    });
    await branch(async db => {
      await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, t.issueId));
      expect(await due(db), "the task has another assignee").toEqual([]);
    });
    await branch(async db => {
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeReason: "issue_assigned" } }).where(eq(heartbeatRuns.id, second.id));
      expect(await due(db), "no comment started it").toEqual([]);
    });
    // Let in and yet refused, because the agent or the task is paused: it waits, and it ends at the bound of its wait, with
    // the task's lock given back and the comment handed back to the task.
    const paused: Record<string, (db: Db) => Promise<unknown>> = {
      agent: db => db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId)),
      task: db => db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" }),
    };
    for (const [what, pause] of Object.entries(paused)) await branch(async db => {
      await pause(db);
      const look = async (minutes: number) => {
        expect(await claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here", now: new Date(Date.now() + minutes * 60_000),
          deferIneligible: false, onError: error => { throw error; } })).toEqual([]);
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
        const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
        return { status: run!.status, errorCode: run!.errorCode, heldByRun: issue!.executionRunId, task: issue!.status };
      };
      expect(await look(5), what).toEqual({ status: "running", errorCode: null, heldByRun: second.id, task: "blocked" });
      expect(await look(11), what).toEqual({ status: "failed", errorCode: "native_warm_owner_handover_timeout", heldByRun: null, task: "blocked" });
    });
    const [taken] = await due(t.db);
    expect(taken).toMatchObject({ runId: second.id });
    const held = await claim();
    expect(await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, runId: second.id, leaseOwner: held.leaseOwner!, attempt: held.attempt,
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never, nextAttemptAt: new Date() })).toMatchObject({ outcome: "handed_back" });
    expect((await claim()).failureCode).toBe("resume_preparation_failed");
    await branch(async db => {
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment was deleted after the first claim").toEqual([]);
    });
    expect(await due(t.db), "the same run is taken once more").toMatchObject([{ runId: second.id }]);
  }, 200_000);

  boxIt("stays refused where its own wake would not start it, and is looked at again", async () => {
    const waiting = await runWaits("in_progress", false, "by hand"), { second, claim } = waiting;
    const id = eq(heartbeatRuns.id, second.id);
    const blocked = (db: Db) => db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
    const assignment = (db: Db) => db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeReason: "issue_assigned" } }).where(id);
    for (const wake of [undefined, assignment]) await branch(async db => {
      await blocked(db);
      await wake?.(db);
      expect(await take(db, second.id), "blocked, and nothing is open").toMatchObject([{ runId: second.id }]);
      expect(JSON.stringify((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!.recoveryHistory),
        "it is no stalled-blocker notice").not.toContain("blockerStallWakeId");
    });
    await branch(async db => {
      await blocked(db);
      expect(await take(db, second.id, 11), "at the bound of its wait it ends, as before").toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(id))[0]).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
      expect((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.executionRunId).toBeNull();
    });
    await branch(async db => {
      await blocked(db);
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, dependencyBlockedInteraction: true } }).where(id);
      expect(await take(db, second.id, 11), "the flag alone is not a comment").toEqual([]);
    });
    const refused: Record<string, (db: Db) => Promise<unknown>> = {
      "no named owner, so no bounded start exception": db => db.update(nativeRunFinalizations)
        .set({ failureDetail: sql`${nativeRunFinalizations.failureDetail} - 'waitingForOwner'` }).where(eq(nativeRunFinalizations.runId, second.id)),
      "it waits for the open task": openDependency,
      "an assignment waits for the open task": async db => { await assignment(db); await openDependency(db); },
      "a stalled-blocker notice retried after a busy workspace": db => db.update(heartbeatRuns).set({ contextSnapshot: {
        ...second.contextSnapshot, wakeReason: "workspace_busy_retry", retryOfRunId: randomUUID(),
        blockerStall: { stalledIssueId: randomUUID(), recoveryAction: { id: randomUUID() } },
      } }).where(id),
      "it began a turn": db => db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: second.id, seq: 9_999, eventType: "turn.started" }),
      "a person stopped it": db => db.update(heartbeatRuns).set({ resultJson: { executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(id),
      "another run holds the task": async db => {
        const other = randomUUID();
        await db.insert(heartbeatRuns).values({ id: other, companyId: t.companyId, agentId: t.agentId, status: "running", invocationSource: "automation", contextSnapshot: { issueId: t.issueId } });
        await db.update(issues).set({ executionRunId: other }).where(eq(issues.id, t.issueId));
      },
      "the task is paused": db => db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" }),
    };
    for (const [why, change] of Object.entries(refused)) await branch(async db => {
      await blocked(db);
      await change(db);
      expect(await take(db, second.id), why).toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(id))[0]!.status, why).toBe("running");
    });
    // Refused after a failed preparation: nobody looked at that run again. It goes on once the other task is done.
    await comesBack(waiting, "failed preparation");
    const blocker = await openDependency();
    await blocked(t.db);
    expect(await take(t.db, second.id)).toEqual([]);
    expect((await claim()).nextAttemptAt!.getTime(), "the next look").toBeGreaterThan(Date.now() + 60_000);
    await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
    expect(await take(t.db, second.id, 2)).toMatchObject([{ runId: second.id }]);
  }, 200_000);
});

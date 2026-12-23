// Fork: a person's or an agent's comment starts a run on a blocked task too. When another server holds the conversation warm,
// that run waits for it, and it has to stay let in while it waits: it was refused at every re-check because the task is
// blocked, although the other server had handed the conversation over, and ended after ten minutes without a turn. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, executionWorkspaces, heartbeatRuns, issueComments, issueRelations, issues, issueTreeHolds, nativeRunFinalizations, workspaceOperations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { describeReattachPreparationFailure } from "../heartbeat/reattach-preparation-failure.js";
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
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // Servers that overlap hear each other as in a deployment.
    coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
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

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here, and it waits. */
  async function runWaits(status: "in_progress" | "blocked", dependency: boolean) {
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (dependency) {
      const blocker = randomUUID();
      await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
      await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    }
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: WORDS }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
    const second = (await t.runs())[1]!;
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    expect((await claim()).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: first!.id } });
    // The other server hears the request, closes its session and says so on its run.
    await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id)))[0]!.failureDetail,
      { timeout: 30_000, interval: 250 }).toMatchObject({ warmSessionClosed: {} });
    return { comment: comment!, second, claim };
  }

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
  ] as const)("ends at the original ten minutes under a pause after %s (open), then answers once without Retry", async (how) => {
    const waiting = await runWaits("in_progress", false), { second, claim } = waiting;
    const original = (await claim()).failureDetail!.waitingForOwner as { since: string };
    const bound = Date.parse(original.since) + 600_000;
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

  boxIt.each([["in progress", "in_progress", false], ["blocked by another task", "blocked", true]] as const)(
    "is answered in the same conversation once the other server has closed it: the task is %s", async (_how, status, dependency) => {
    const { second } = await runWaits(status, dependency);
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
    expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    // An answer on a blocked task checks nothing out: the task still waits for the other one.
    if (dependency) expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  boxIt("keeps its run let in when a preparation fails, is refused as before when the comment is gone, and ends its wait when paused", async () => {
    const { comment, second, claim } = await runWaits("blocked", true);
    const due = (db: Db) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + 60_000), deferIneligible: false, onError: error => { throw error; } });
    await branch(async db => {
      await db.delete(issueComments).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment is gone").toEqual([]);
    });
    await branch(async db => {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, t.issueId));
      expect(await due(db), "the task is done").toEqual([]);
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
    expect(await due(t.db), "the same run is taken once more").toMatchObject([{ runId: second.id }]);
  }, 200_000);
});

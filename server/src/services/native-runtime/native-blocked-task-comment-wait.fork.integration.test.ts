// Fork: a person's or an agent's comment starts a run on a blocked task too, and past an open dependency. When another server
// holds the conversation warm, that run waits for it, and it has to stay let in while it waits: it was refused at every
// re-check, although the other server had handed the conversation over, and ended after ten minutes without a turn. So its own
// wake decides after the wait as it did before it, whatever became of the task meanwhile, for every kind of wake. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issues, issueTreeHolds, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { issueService } from "../issues.js";
import { deferNativeRunForBusyAgentDirectory } from "./native-controller-recovery.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a comment on a blocked task whose conversation another server holds", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // Servers that overlap hear each other as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => { await stopSignals?.(); await t?.close(); });
  const rollback = new Error("end of a branch");
  const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
    .catch(error => { if (error !== rollback) throw error; });

  /** An assignment never waits here: it starts a conversation of its own. A start by hand carries the old one on. */
  type Wake = "comment" | "by hand";
  /** One turn on the other server, which keeps the session warm. Then a wake starts a run here, and it waits. */
  async function runWaits(status: "in_progress" | "blocked", dependency: boolean, wake: Wake = "comment") {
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

  type Case = [string, { status?: "blocked"; dependency?: true; wake?: Wake; back?: Parameters<typeof comesBack>[1]; then?: () => Promise<unknown> }];
  boxIt.each<Case>([
    ["the task is in progress", {}],
    ["the task is blocked by another task", { status: "blocked", dependency: true }],
    ["the task is in progress and waits for another one", { dependency: true }],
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
    if (dependency && status === "blocked") expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  boxIt("keeps its run let in when a preparation fails, is refused as before when the comment is gone, and ends its wait when paused", async () => {
    const { comment, second, claim } = await runWaits("blocked", true);
    const due = (db: Db) => take(db, second.id);
    await branch(async db => {
      await db.delete(issueComments).where(eq(issueComments.id, comment.id));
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
    const refused: Record<string, (db: Db) => Promise<unknown>> = {
      "it waits for the open task": openDependency,
      "an assignment waits for the open task": async db => { await assignment(db); await openDependency(db); },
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

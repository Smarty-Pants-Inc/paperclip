// Fork: a person's or an agent's comment starts a run on a blocked task too. When another server holds the conversation warm,
// that run waits for it, and it has to stay let in while it waits: it was refused at every re-check because the task is
// blocked, although the other server had handed the conversation over, and ended after ten minutes without a turn. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
// The same holds for an open task that waits for another one, and for a paused task: a comment starts its run there too.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { activityLog, agentWakeupRequests, agents, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issues, issueTreeHolds, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { logActivity } from "../activity-log.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { issueService } from "../issues.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { ownerWaitLine } from "./owner-wait-line.fork.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a comment whose task changes while its run waits for another server", () => {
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

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here, and it waits. */
  async function commentWaits(status: "todo" | "in_progress" | "blocked" | "in_review", dependency: boolean | "later", paused = false) {
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const waitsForAnother = async () => {
      const blocker = randomUUID();
      await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
      await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    };
    if (dependency === true) await waitsForAnother();
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    if (paused) await t.db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" });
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
    if (dependency === "later") {
      await waitsForAnother();
      await setStatus("blocked", { actorType: "agent", actorId: t.agentId });
    }
    return { comment: comment!, second, claim };
  }

  /** The server's own re-check, as often as the wait is due, until the run ends. The bound of the wait is ten minutes away. */
  async function recheck(runId: string) {
    const status = async () => (await t.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status;
    for (const end = Date.now() + 45_000; Date.now() < end && await status() === "running";) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${runId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
  }

  /** The status changes with its entry in the task's history, as the task's own route writes both. */
  async function setStatus(status: "done" | "todo" | "blocked", actor: { actorType: "user" | "agent"; actorId: string }) {
    await issueService(t.db).update(t.issueId, { status });
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ status, executionRunId: null });
    await logActivity(t.db, { companyId: t.companyId, ...actor, action: "issue.updated", entityType: "issue", entityId: t.issueId, details: { status } });
  }

  boxIt.each([["in progress", "in_progress", false, false], ["blocked by another task", "blocked", true, false],
    ["in progress and waits for another task", "in_progress", true, false], ["to do and waits for another task", "todo", true, false], ["paused", "in_progress", false, true], ["in review", "in_review", false, false], ["blocked during the wait", "in_progress", "later", false]] as const)(
    "is answered in the same conversation once the other server has closed it: the task is %s", async (_how, status, dependency, paused) => {
    const { second } = await commentWaits(status, dependency, paused);
    await recheck(second.id);
    const opens = await t.opens();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    // An answer on a task that waits for another one checks nothing out: afterwards the task is blocked by it, as after a turn that had no wait.
    if (dependency) expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  boxIt("doesn't start after a person closed the task, and the comment is heard when somebody opens it again", async () => {
    const { comment, second } = await commentWaits("in_progress", false);
    const person = { actorType: "user", actorId: t.owner } as const;
    await setStatus("done", person);
    await recheck(second.id);
    expect((await t.runs())[1]).toMatchObject({ status: "cancelled", errorCode: "issue_terminalized" });
    expect(await t.heard(WORDS)).toBe(0);
    // Whatever looks at the closed task afterwards starts nothing either.
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.drain();
    expect(await t.runs()).toHaveLength(2);
    expect((await t.db.select().from(issueComments).where(eq(issueComments.id, comment.id)))[0]).toMatchObject({ body: WORDS, deletedAt: null });
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ status: "done", executionRunId: null });
    await setStatus("todo", person);
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed", payload: { issueId: t.issueId, mutation: "update" },
      requestedByActorType: "user", requestedByActorId: t.owner, contextSnapshot: { issueId: t.issueId, source: "issue.status_change" } });
    await t.drain();
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.drain();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "cancelled", "succeeded"]);
    expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
  }, 200_000);

  boxIt("is answered when an agent closed the task during the wait", async () => {
    const { second } = await commentWaits("in_progress", false);
    await setStatus("done", { actorType: "agent", actorId: t.agentId });
    await recheck(second.id);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
  }, 200_000);

  boxIt("goes on by the start rule of its own wake, not for a deleted comment, and under a pause only when that one let it in", async () => {
    const { comment, second } = await commentWaits("in_progress", true);
    // A second message that joined the run while it waited.
    const [later] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: "And May." }).returning();
    const rollback = new Error("end of a branch");
    const look = async (what: string, change: (db: Db) => Promise<unknown>, taken: string[]) => {
      await t.db.transaction(async tx => {
        const db = tx as unknown as Db;
        await change(db);
        const claims = await claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here", now: new Date(Date.now() + 60_000),
          deferIneligible: false, onError: error => { throw error; } });
        expect(claims.map(claim => claim.runId), what).toEqual(taken);
        throw rollback;
      }).catch(error => { if (error !== rollback) throw error; });
    };
    const context = (patch: Record<string, unknown>) => (db: Db) => db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, ...patch } }).where(eq(heartbeatRuns.id, second.id));
    const pause = async (db: Db) => (await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" }).returning())[0]!.id;
    const letInUnder = (holdId: string) => context({ treeHoldInteraction: true, activeTreeHold: { holdId, rootIssueId: t.issueId, mode: "pause", interaction: true } });
    await look("nothing changed", async () => {}, [second.id]);
    await look("the comment is gone", db => db.delete(issueComments).where(eq(issueComments.id, comment.id)), []);
    const deleted = (id: string) => (db: Db) => db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, id));
    await look("its writer deleted the comment", deleted(comment.id), []);
    await look("one of its two comments is deleted", async db => { await deleted(later!.id)(db);
      await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system", reason: "issue_execution_same_name", status: "coalesced",
        runId: second.id, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: later!.id, mutation: "comment" } });
      await context({ wakeCommentIds: [comment.id, later!.id] })(db); }, [second.id]);
    // The task's own entry about its end can come a moment later than the end itself. Until then nobody knows who it was.
    const finish = (at: Date, told: Partial<typeof activityLog.$inferInsert> | null) => async (db: Db) => {
      await db.update(issues).set({ status: "done", completedAt: at }).where(eq(issues.id, t.issueId));
      if (told) await db.insert(activityLog).values({ companyId: t.companyId, actorType: "user", actorId: t.owner, action: "issue.updated", entityType: "issue",
        entityId: t.issueId, details: { status: "done" }, createdAt: at, ...told });
    };
    await look("a person finished the task just now", finish(new Date(), {}), []);
    await look("it was finished just now, and nobody is written down yet", finish(new Date(), null), []);
    await look("the server finished the task", finish(new Date(), { actorType: "system", actorId: "native-status-committer" }), [second.id]);
    await look("a person had finished it before the comment", finish(new Date(comment.createdAt.getTime() - 60_000), {}), [second.id]);
    await look("somebody cancelled the task", db => db.update(issues).set({ status: "cancelled", cancelledAt: new Date() }).where(eq(issues.id, t.issueId)), []);
    await look("the task has another assignee", db => db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, t.issueId)), []);
    await look("no comment started it", context({ wakeReason: "issue_assigned" }), []);
    await look("the other task was added while it waited", context({ dependencyBlockedInteraction: false }), [second.id]);
    await look("a person paused the agent", db => db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId)), []);
    await look("a person paused the task after it was let in", pause, []);
    await look("the pause stood when it was let in", async db => { await letInUnder(await pause(db))(db); }, [second.id]);
    await look("a person lifted that pause and paused the task again", async db => {
      const first = await pause(db); await letInUnder(first)(db);
      await db.update(issueTreeHolds).set({ status: "released", releasedAt: new Date() }).where(eq(issueTreeHolds.id, first)); await pause(db);
    }, []);
  }, 200_000);

  boxIt("says why it waits, once for each reason, and at the bound why it did not start", async () => {
    const afterMs = ownerWaitLine.afterMs;
    ownerWaitLine.afterMs = 0;
    const { second } = await commentWaits("in_progress", false).finally(() => { ownerWaitLine.afterMs = afterMs; });
    const look = (minutes: number) => claimNativeSessionResumptions({ db: t.db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + minutes * 60_000), deferIneligible: false, onError: error => { throw error; } });
    const lines = async () => (await t.db.select({ message: heartbeatRunEvents.message, payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, second.id), eq(heartbeatRunEvents.eventType, "native.runner_connection"))).orderBy(heartbeatRunEvents.seq))
      .filter(event => event.payload?.state !== "saving_last_turn").map(event => event.message);
    const said = () => t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, second.id), eq(heartbeatRunEvents.eventType, "native.runner_connection")));
    expect(await said()).toHaveLength(1);
    await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    for (const minutes of [1, 2, 3]) expect(await look(minutes)).toEqual([]);
    expect(await lines()).toEqual(["This turn waits: the agent is paused or can't start."]);
    await t.db.update(agents).set({ status: "idle" }).where(eq(agents.id, t.agentId));
    await t.db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" });
    for (const minutes of [4, 5]) expect(await look(minutes)).toEqual([]);
    expect(await look(11)).toEqual([]);
    expect(await lines()).toEqual(["This turn waits: the agent is paused or can't start.", "This turn waits: the task is paused.",
      "This turn did not start: the task is paused."]);
    const [ended] = await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
    expect(ended).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    expect(ended!.error).toContain("the task is paused");
    expect(ended!.error).not.toContain("did not hand it over");
  }, 200_000);

  boxIt("keeps its run let in when a preparation fails, is refused when the comment is gone, and ends its wait when paused", async () => {
    const { comment, second, claim } = await commentWaits("blocked", true);
    const due = (db: Db) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + 60_000), deferIneligible: false, onError: error => { throw error; } });
    const rollback = new Error("end of a branch");
    const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
      .catch(error => { if (error !== rollback) throw error; });
    await branch(async db => {
      await db.delete(issueComments).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment is gone").toEqual([]);
    });
    await branch(async db => {
      await db.update(issues).set({ status: "done", completedAt: new Date(Date.now() - 60_000) }).where(eq(issues.id, t.issueId));
      expect(await due(db), "the task was closed, and not by a person").toMatchObject([{ runId: second.id }]);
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

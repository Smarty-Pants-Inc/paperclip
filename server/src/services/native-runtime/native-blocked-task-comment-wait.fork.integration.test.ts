// Fork: a person's or an agent's comment starts a run on a blocked task too. When another server holds the conversation warm,
// that run waits for it, and it has to stay let in while it waits: it was refused at every re-check because the task is
// blocked, although the other server had handed the conversation over, and ended after ten minutes without a turn. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, heartbeatRuns, issueComments, issueRelations, issues, issueTreeHolds, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { issueService } from "../issues.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { warmHolderStartWait } from "./warm-holder-request.fork.js";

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
  // These are the waits of a run whose start did not get the session in its first seconds.
  const startWait = warmHolderStartWait.ms;
  beforeEach(() => { warmHolderStartWait.ms = 0; });
  const crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  afterEach(async () => { warmHolderStartWait.ms = startWait; vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcessWork); await stopSignals?.(); await t?.close(); });

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here, and it waits. */
  async function commentWaits(status: "in_progress" | "blocked", dependency: boolean) {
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

  boxIt.each([["in progress", "in_progress", false], ["blocked by another task", "blocked", true]] as const)(
    "is answered in the same conversation once the other server has closed it: the task is %s", async (_how, status, dependency) => {
    const { second } = await commentWaits(status, dependency);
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

  boxIt.each(["", "true"])("keeps its run let in when a preparation fails, is refused as before when the comment is gone, and ends its wait when paused, cross-process work: '%s'", async crossProcess => {
    const { comment, second, claim } = await commentWaits("blocked", true);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess); // Every look from here on.
    const due = (db: Db) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + 60_000), deferIneligible: false, onError: error => { throw error; } });
    const rollback = new Error("end of a branch");
    const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
      .catch(error => { if (error !== rollback) throw error; });
    await branch(async db => {
      await db.delete(issueComments).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment is gone").toEqual([]);
    });
    // A deleted comment keeps its row, without its words. The run is refused from then on, and ends at the bound of its wait.
    const deleteComment = (db: Db) => issueService(db).tombstoneComment(comment.id, { actorType: "user", userId: t.owner });
    await branch(async db => {
      await deleteComment(db);
      expect(await due(db), "its author deleted the comment").toEqual([]);
      expect(await claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here", now: new Date(Date.now() + 11 * 60_000),
        deferIneligible: false, onError: error => { throw error; } })).toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id)))[0]).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
      expect((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ status: "blocked", executionRunId: null });
    });
    await branch(async db => {
      const [later] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: "And May." }).returning();
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeCommentIds: [later!.id, comment.id] } }).where(eq(heartbeatRuns.id, second.id));
      await deleteComment(db);
      expect(await due(db), "another comment of the same run still stands").toMatchObject([{ runId: second.id }]);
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

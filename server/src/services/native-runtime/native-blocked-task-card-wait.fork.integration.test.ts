// Fork: a person's answer to a card starts a run on a blocked task too, as a comment does. When another server holds the
// conversation warm, that run waits for it, and has to stay let in while it waits. The answer can bring a saved comment
// along. Real queue, worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the
// provider is a stand-in.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, heartbeatRuns, issueComments, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { issueService } from "../issues.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";

const WORDS = "Take April as well", COMMENT = "Include the totals.";

describeEmbeddedPostgres("a card answered on a blocked task whose conversation another server holds", () => {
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

  /** One turn on the other server, which keeps the session warm. Then a person answers a card of the agent, and that run waits here. */
  async function answerWaits(status: "in_progress" | "blocked", dependency: boolean, withComment = false) {
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (dependency) {
      const blocker = randomUUID();
      await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
      await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    }
    // Save a comment while the agent is paused. The answer's wake picks it up from the queue.
    let commentId: string | undefined;
    if (withComment) {
      await t.db.update(agents).set({ status: "paused", pauseReason: "manual" }).where(eq(agents.id, t.agentId));
      const comment = await t.say(COMMENT, {}, async (...wake) => {
        await expect(t.heartbeat.wakeup(...wake)).rejects.toMatchObject({ details: { reason: "paused" } });
      });
      commentId = comment.id;
      await t.db.update(agents).set({ status: "active", pauseReason: null }).where(eq(agents.id, t.agentId));
    }
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    // The agent's own question, answered by a person; then the wake as the route sends it.
    const [card] = await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions",
      status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, sourceRunId: first!.id,
      payload: { version: 1, questions: [{ id: "months", prompt: "Which month next?", selectionMode: "single", options: [{ id: "april", label: WORDS }] }] },
      result: { version: 1, answers: [{ questionId: "months", optionIds: ["april"] }] },
      resolvedByUserId: t.owner, resolvedAt: new Date() }).returning();
    const answer = { issueId: t.issueId, interactionId: card!.id, interactionKind: card!.kind, interactionStatus: card!.status,
      sourceCommentId: null, sourceRunId: first!.id };
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, idempotencyKey: `interaction:${card!.id}:answered`,
      payload: { ...answer, mutation: "interaction" },
      contextSnapshot: { ...answer, taskId: t.issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" } });
    await t.drain();
    const second = (await t.runs())[1]!;
    expect(second, "the answer started a run").toBeTruthy();
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    expect((await claim())?.failureDetail, second.error ?? "it waits for the other server").toMatchObject({ waitingForOwner: { runId: first!.id } });
    await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id)))[0]!.failureDetail,
      { timeout: 30_000, interval: 250 }).toMatchObject({ warmSessionClosed: {} });
    if (withComment) expect(second.contextSnapshot).toMatchObject({ interactionId: card!.id, wakeCommentId: commentId, dependencyBlockedInteraction: true });
    return { card: card!, second, commentId };
  }

  boxIt.each([
    ["in progress", "in_progress", false, null],
    ["blocked by another task", "blocked", true, null],
    ["in progress and waits for another one, comment deleted within ten minutes", "in_progress", true, "within"],
    ["blocked, comment deleted within ten minutes", "blocked", true, "within"],
    ["blocked, comment deleted and first look after ten minutes", "blocked", true, "after"],
  ] as const)("reaches the same conversation once the other server has closed it: the task is %s", async (_how, status, dependency, firstLook) => {
    const { second, commentId } = await answerWaits(status, dependency, firstLook !== null);
    if (commentId) await issueService(t.db).tombstoneComment(commentId, { actorType: "user", userId: t.owner });
    if (firstLook === "after") await t.db.update(nativeRunFinalizations).set({
      failureDetail: sql`jsonb_set(${nativeRunFinalizations.failureDetail}, '{waitingForOwner,since}', to_jsonb(clock_timestamp() - interval '601 seconds'))`,
    }).where(eq(nativeRunFinalizations.runId, second.id));
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${second.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      return (await t.runs())[1]!.status;
    }, { timeout: 45_000, interval: 250 }).not.toBe("running");
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    const opens = await t.opens();
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS), "the person's choice stands in the next turn").toBe(1);
    expect(await t.heard(COMMENT), "she took these words back before anyone read them").toBe(0);
    if (dependency) expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  function claimChecks(second: typeof heartbeatRuns.$inferSelect) {
    /** Keeps the server's own timer off this run while the test looks at its claim by itself. Its looks are 60 seconds ahead. */
    const holdTimer = () => t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() + 50_000) })
      .where(and(eq(nativeRunFinalizations.runId, second.id), eq(nativeRunFinalizations.phase, "retryable_failure")));
    const due = (db: Db, minutes = 1) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + minutes * 60_000), deferIneligible: false, onError: error => { throw error; } });
    const rollback = new Error("end of a branch");
    const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
      .catch(error => { if (error !== rollback) throw error; });
    /** The run is refused at every look, and ends at the bound of its wait. */
    const endsRefused = async (db: Db) => {
      const look = async (minutes: number) => {
        expect(await due(db, minutes)).toEqual([]);
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
        const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
        return { status: run!.status, errorCode: run!.errorCode, heldByRun: issue!.executionRunId, task: issue!.status };
      };
      expect(await look(5)).toEqual({ status: "running", errorCode: null, heldByRun: second.id, task: "blocked" });
      expect(await look(11)).toEqual({ status: "failed", errorCode: "native_warm_owner_handover_timeout", heldByRun: null, task: "blocked" });
    };
    return { due, branch, endsRefused, holdTimer };
  }

  boxIt("lets both inputs through after ten minutes, but ends the wait if neither stands", async () => {
    const { card, second, commentId } = await answerWaits("blocked", true, true);
    const { due, branch, endsRefused, holdTimer } = claimChecks(second);
    await holdTimer();
    await branch(async db => {
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, commentId!));
      await db.update(issueThreadInteractions).set({ status: "cancelled" }).where(eq(issueThreadInteractions.id, card.id));
      await endsRefused(db);
    });
    await branch(async db => { expect(await due(db, 11)).toMatchObject([{ runId: second.id }]); });
  }, 200_000);

  boxIt("lets a Retry with the answer in, refuses a run whose card is not a person's answer to this agent, and ends its wait when the agent is paused", async () => {
    const { card, second } = await answerWaits("blocked", true);
    const { due, branch, endsRefused, holdTimer } = claimChecks(second);
    await holdTimer();
    const thisCard = eq(issueThreadInteractions.id, card.id);
    const refused: Record<string, (db: Db) => Promise<unknown>> = {
      "the card is gone": db => db.delete(issueThreadInteractions).where(thisCard),
      "no person answered it": db => db.update(issueThreadInteractions).set({ resolvedByUserId: null }).where(thisCard),
      "the answer was taken back": db => db.update(issueThreadInteractions).set({ status: "cancelled" }).where(thisCard),
      "another agent asked": db => db.update(issueThreadInteractions).set({ createdByAgentId: null }).where(thisCard),
      "the task is done": db => db.update(issues).set({ status: "done" }).where(eq(issues.id, t.issueId)),
    };
    for (const [what, change] of Object.entries(refused)) await branch(async db => {
      await change(db);
      expect(await due(db), what).toEqual([]);
    });
    await branch(async db => { expect(await due(db, 11), "also once the ten minutes are over").toMatchObject([{ runId: second.id }]); });
    // The person's Retry of a stopped run carries the same answered card, under its own reason.
    await branch(async db => {
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeReason: "task_retry" } }).where(eq(heartbeatRuns.id, second.id));
      expect(await due(db), "a Retry with the answer").toMatchObject([{ runId: second.id }]);
    });
    const pause = (db: Db) => db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    await branch(async db => { await pause(db); await endsRefused(db); });
    expect(await due(t.db), "the answer still stands").toMatchObject([{ runId: second.id }]);
    // The preparation fails before the provider starts. The next claim asks again whether the answer still stands.
    const [held] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id));
    expect(await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, runId: second.id, leaseOwner: held!.leaseOwner!, attempt: held!.attempt,
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never, nextAttemptAt: new Date() })).toMatchObject({ outcome: "handed_back" });
    await holdTimer();
    await branch(async db => { await refused["the answer was taken back"]!(db); await endsRefused(db); });
    await branch(async db => { await pause(db); await endsRefused(db); });
    expect(await due(t.db), "it still stands after the failed preparation").toMatchObject([{ runId: second.id }]);
  }, 200_000);
});

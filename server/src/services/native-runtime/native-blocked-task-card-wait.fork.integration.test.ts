// Fork: a person's answer to a card starts a run on a blocked task too, as a comment does. When another server holds the
// conversation warm, that run waits for it, and has to stay let in while it waits. The answer's wake carries a card and no
// comment. Real queue, worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the
// provider is a stand-in.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, heartbeatRuns, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { warmHolderStartWait } from "./warm-holder-request.fork.js";

const WORDS = "Take April as well";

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
  // These are the waits of a run whose start did not get the session in its first seconds.
  const startWait = warmHolderStartWait.ms;
  beforeEach(() => { warmHolderStartWait.ms = 0; });
  afterEach(async () => { warmHolderStartWait.ms = startWait; await stopSignals?.(); await t?.close(); });

  /** One turn on the other server, which keeps the session warm. Then a person answers a card of the agent, and that run waits here. */
  async function answerWaits(status: "in_progress" | "blocked", dependency: boolean) {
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
    return { card: card!, second };
  }

  boxIt.each([["in progress", "in_progress", false], ["blocked by another task", "blocked", true]] as const)(
    "reaches the same conversation once the other server has closed it: the task is %s", async (_how, status, dependency) => {
    const { second } = await answerWaits(status, dependency);
    for (const end = Date.now() + 45_000; Date.now() < end && (await t.runs())[1]!.status === "running";) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${second.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    const opens = await t.opens();
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS), "the person's choice stands in the next turn").toBe(1);
    if (dependency) expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  boxIt("lets a Retry with the answer in, refuses a run whose card is not a person's answer to this agent, and ends its wait when the agent is paused", async () => {
    const { card, second } = await answerWaits("blocked", true);
    const due = (db: Db, minutes = 1) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + minutes * 60_000), deferIneligible: false, onError: error => { throw error; } });
    const rollback = new Error("end of a branch");
    const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
      .catch(error => { if (error !== rollback) throw error; });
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
    // The person's Retry of a stopped run carries the same answered card, under its own reason.
    await branch(async db => {
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeReason: "task_retry" } }).where(eq(heartbeatRuns.id, second.id));
      expect(await due(db), "a Retry with the answer").toMatchObject([{ runId: second.id }]);
    });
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
    const pause = (db: Db) => db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    await branch(async db => { await pause(db); await endsRefused(db); });
    expect(await due(t.db), "the answer still stands").toMatchObject([{ runId: second.id }]);
    // The preparation fails before the provider starts. The next claim asks again whether the answer still stands.
    const [held] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id));
    expect(await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, runId: second.id, leaseOwner: held!.leaseOwner!, attempt: held!.attempt,
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never, nextAttemptAt: new Date() })).toMatchObject({ outcome: "handed_back" });
    await branch(async db => { await refused["the answer was taken back"]!(db); await endsRefused(db); });
    await branch(async db => { await pause(db); await endsRefused(db); });
    expect(await due(t.db), "it still stands after the failed preparation").toMatchObject([{ runId: second.id }]);
  }, 200_000);
});

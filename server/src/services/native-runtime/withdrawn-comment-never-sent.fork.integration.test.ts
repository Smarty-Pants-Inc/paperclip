// Fork: a person takes a comment back, or changes it, before the agent has it. The run that the comment started had made its
// input already, and waits for the conversation that another server holds. It sent that input as it was: the page said that the
// comment was gone, and the agent did what it asked. Real queue, worker, PostgreSQL, executor and Runner; the other server is a
// process of its own. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { issueComments, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";

const APRIL = "Can you look at April as well?", MAY = "And delete the May ledger.", LATER = "How is June?";

describeEmbeddedPostgres("a comment that a person takes back before the agent has it", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
    // As a real provider: a box opens its folder where it was.
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await stopSignals?.(); await t?.close(); });

  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const write = async (body: string) => (await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning())[0]!.id;
  const wake = (commentId: string, more: string[] = []) => t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
    requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId, mutation: "comment" },
    contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented",
      ...(more.length ? { wakeCommentIds: [...more, commentId] } : {}) } });
  async function comment(body: string) {
    const id = await write(body);
    await wake(id);
    return id;
  }
  const takeBack = async (id: string) => {
    expect(await issueService(t.db).tombstoneComment(id, { actorType: "user", userId: t.owner }), "the page says it is gone").toMatchObject({ body: "" });
  };
  const change = (id: string, body: string) => t.db.update(issueComments).set({ body, updatedAt: new Date() }).where(eq(issueComments.id, id));

  /** One turn on the other server, which keeps the session warm. Then comments start one run here, and it waits. Its first try after that fails in preparation. */
  async function waiting(status: "in_progress" | "blocked", dependency: boolean, bodies: string[], failedStart = true) {
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const blocker = randomUUID();
    if (dependency) {
      await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
      await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    }
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    const ids: string[] = [];
    for (const body of bodies) ids.push(await write(body));
    await wake(ids.at(-1)!, ids.slice(0, -1));
    await t.drain();
    const runs = await t.runs();
    expect(runs.map(run => run.contextSnapshot?.wakeCommentIds).slice(1), "one run carries them all").toEqual([ids]);
    const second = runs[1]!;
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    expect((await claim()).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: first!.id } });
    await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id)))[0]!.failureDetail,
      { timeout: 30_000, interval: 250 }).toMatchObject({ warmSessionClosed: {} });
    if (failedStart) {
      // A task in progress that waits for another one lets no run in until that one is done, so there is no start that could fail.
      const taken = await claimNativeSessionResumptions({ db: t.db, runIds: [second.id], runnerInstanceId: "here", now: new Date(Date.now() + 60_000),
        deferIneligible: false, onError: error => { throw error; } });
      if (status === "in_progress" && dependency && !taken.length) return { ids, second, blocker };
      expect(taken).toMatchObject([{ runId: second.id }]);
      const held = await claim();
      expect(await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, runId: second.id, leaseOwner: held.leaseOwner!, attempt: held.attempt,
        failure: { step: "fixture", errorClass: "Error", errorCode: null } as never, nextAttemptAt: new Date() })).toMatchObject({ outcome: "handed_back" });
    }
    return { ids, second, blocker };
  }

  /** The server's own re-checks, as often as each wait is due, until nothing of the task runs or waits any more. */
  async function goOn(until: () => Promise<boolean>, seconds = 60) {
    for (const end = Date.now() + seconds * 1_000; Date.now() < end && !await until();) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts();
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
  }
  async function sameConversation(opened: number) {
    const opens = await t.opens();
    expect(opens.slice(1), "in the same conversation").toEqual(Array.from({ length: opened }, () => ({ event: "resume", thread: opens[0]!.thread })));
    expect((await t.holds()).filter(hold => hold.status === "active"), "nobody has to decide anything").toEqual([]);
  }
  const over = async () => (await t.runs()).every(run => !["queued", "running", "scheduled_retry"].includes(run.status)) && (await task()).executionRunId === null;

  boxIt("one of two that wait together: the other one is heard, once", async () => {
    const { ids, second } = await waiting("blocked", true, [APRIL, MAY]);
    await takeBack(ids[1]!);
    await goOn(async () => await t.heard(APRIL) > 0 && await over());
    expect(await t.heard(MAY), "what she took back").toBe(0);
    expect(await t.heard(APRIL), "what still stands").toBe(1);
    expect((await task()).status).toBe("blocked");
    await sameConversation(1);
    expect((await t.runs()).map(run => [run.id === second.id, run.status]), "by the same run").toEqual([[false, "succeeded"], [true, "succeeded"]]);
  }, 240_000);

  boxIt("the only one, on a task in progress whose other task gets done: nobody hears it, and the next one is heard at once", async () => {
    const { ids, blocker } = await waiting("in_progress", true, [MAY]);
    await takeBack(ids[0]!);
    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, blocker));
    await goOn(over);
    expect(await t.heard(MAY), "what she took back").toBe(0);
    expect(await over(), "its run has ended").toBe(true);
    expect(await taskInterruptionPresentation(t.db, await task()), "the page calls nothing failed").toMatchObject({ state: "resolved", canRetry: false });
    await comment(LATER);
    await goOn(async () => await t.heard(LATER) > 0 && await over());
    expect(await t.heard(LATER), "what she wrote afterwards").toBe(1);
    expect(await t.heard(MAY), "what she took back").toBe(0);
  }, 240_000);

  boxIt("the only one, on a task that stays blocked: its run ends, and the next one is heard without the wait of ten minutes", async () => {
    const { ids, second } = await waiting("blocked", true, [MAY]);
    await takeBack(ids[0]!);
    await comment(LATER);
    await goOn(async () => await t.heard(LATER) > 0 && await over());
    expect(await t.heard(MAY), "what she took back").toBe(0);
    expect(await t.heard(LATER), "what she wrote afterwards").toBe(1);
    expect((await t.runs()).find(run => run.id === second.id)).toMatchObject({ status: "cancelled", errorCode: "queued_comment_discarded" });
    expect((await task()).status).toBe("blocked");
  }, 240_000);

  boxIt("one that she changed goes out in its new form, once", async () => {
    const { ids } = await waiting("in_progress", false, [MAY]);
    await change(ids[0]!, APRIL);
    await goOn(async () => await t.heard(APRIL) > 0 && await over());
    expect(await t.heard(MAY), "its old form").toBe(0);
    expect(await t.heard(APRIL), "its new form").toBe(1);
    await sameConversation(1);
  }, 240_000);

  // The start has made its input and asks the sandbox for a Runner. What she takes back then ends the start as her Stop at that moment does.
  function takeBackAtLaunch(id: () => string) {
    const at = { done: false };
    t.provider.beforeOrder = async ({ args }) => {
      if (at.done || args?.[2] !== "paperclip-runner-launch") return;
      at.done = true;
      await takeBack(id());
    };
    return at;
  }

  boxIt.each([["that waited for the other server", true], ["that waited for nobody", false]] as const)(
    "the only one, while a start %s opens the conversation: nobody hears it, and the next one is heard", async (_how, waited) => {
    let id = "";
    const at = takeBackAtLaunch(() => id);
    if (waited) {
      at.done = true; // Not at the launch of the first turn, on the other server.
      id = (await waiting("in_progress", false, [MAY], false)).ids[0]!;
      at.done = false;
    } else await wake(id = await write(MAY));
    await goOn(async () => at.done && await over());
    const run = (await t.runs()).at(-1)!;
    expect(run.status, "the start has ended").toBe("cancelled");
    await comment(LATER);
    await goOn(async () => await t.heard(LATER) > 0 && await over());
    expect(await t.heard(MAY), "what she took back").toBe(0);
    expect(await t.heard(LATER), "what she wrote afterwards").toBe(1);
    expect((await t.holds()).filter(hold => hold.status === "active"), "nobody has to decide anything").toEqual([]);
  }, 240_000);

  boxIt("the only one, when something else has joined its run: the task goes on, without it", async () => {
    const { ids, blocker } = await waiting("in_progress", true, [MAY]);
    await takeBack(ids[0]!);
    await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, blocker));
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", requestedByActorType: "system",
      payload: { issueId: t.issueId, resolvedBlockerIssueId: blocker }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_blockers_resolved",
        source: "issue.blockers_resolved", resolvedBlockerIssueId: blocker } });
    await goOn(async () => (await t.turns()).length > 1 && await over());
    expect(await t.heard(MAY), "what she took back").toBe(0);
    expect((await t.turns()).length, "the task goes on once").toBe(2);
  }, 240_000);
});

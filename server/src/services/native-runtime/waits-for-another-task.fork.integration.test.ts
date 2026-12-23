// Fork: a message starts a run also on a task that is Blocked because it waits for other tasks. When that run fails before
// its turn, the server goes on by itself once those tasks are done. It took the older wait for somebody's decision, and
// nothing but a person could move the task. Real queue, worker, PostgreSQL, executor and Runner. The other server is a
// process of its own; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agentWakeupRequests, issueComments, issueRelations, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a failed start on a task that waits for another task", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // Servers that overlap hear each other, as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => { await stopSignals?.(); stopSignals = undefined; await t?.close(); });

  async function pass(minutes = 0) {
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }
  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const check = async () => (await t.holds()).map(hold => hold.evidence.freshContinuationCheck as { kind: string; reason: string | null } | undefined);

  /** The task waits for another one. A person writes, and that run waits ten minutes for the server that holds the
   * conversation, which doesn't answer. Only the start of that wait is moved back. */
  async function failedStart() {
    const other = await t.otherServer(), otherTask = randomUUID();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    other.child.kill("SIGSTOP");
    await t.db.insert(issues).values({ id: otherTask, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: otherTask, relatedIssueId: t.issueId, type: "blocks" });
    await issueService(t.db).update(t.issueId, { status: "blocked" });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: WORDS }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
    const second = (await t.runs())[1]!;
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000),
        failureDetail: sql`jsonb_set(${nativeRunFinalizations.failureDetail}, '{waitingForOwner,since}', to_jsonb(${new Date(Date.now() - 605_000).toISOString()}::text))` })
        .where(sql`${nativeRunFinalizations.runId} = ${second.id} and ${nativeRunFinalizations.phase} = 'retryable_failure' and ${nativeRunFinalizations.failureDetail} ? 'waitingForOwner'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      return (await t.runs())[1]!.errorCode;
    }, { timeout: 60_000, interval: 250 }).toBe("native_warm_owner_handover_timeout");
    expect(await task()).toMatchObject({ status: "blocked" });
    // It answers again, and hands the conversation over when it is asked.
    other.child.kill("SIGCONT");
    return { first: first!, otherTask };
  }
  /** The other task is finished, and its end wakes this one as the server's routes do. */
  async function finish(otherTask: string) {
    await issueService(t.db).update(otherTask, { status: "done" });
    await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
  }

  boxIt("is taken up again by the server when the other task is done, in the same conversation", async () => {
    const { first, otherTask } = await failedStart();
    for (const minutes of [0, 0, 1, 5]) await pass(minutes);
    expect(await t.runs(), "nothing starts while the other task is open").toHaveLength(2);
    expect(await check()).toMatchObject([{ kind: "dependency_wait" }]);
    await finish(otherTask);
    // At once: the server's clock is not moved.
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 60_000 }).toBe(1);
    const runs = await t.runs();
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect(runs.at(-1)!.nativeSessionId).toBe(first.nativeSessionId);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect((await task()).status).not.toBe("blocked");
    await pass(65);
    expect(await t.runs(), "once").toHaveLength(3);
  }, 300_000);

  boxIt("stays where it is when a person sets it to Blocked after the other task was done", async () => {
    const { otherTask } = await failedStart();
    await issueService(t.db).update(otherTask, { status: "done" });
    await issueService(t.db).update(t.issueId, { status: "in_progress", actorUserId: t.owner } as never);
    await issueService(t.db).update(t.issueId, { status: "blocked", actorUserId: t.owner } as never);
    for (const minutes of [0, 0, 1, 5, 65]) await pass(minutes);
    expect(await t.runs()).toHaveLength(2);
    expect(await check()).toMatchObject([{ kind: "person_owned", reason: "blocked_by_another_decision" }]);
    expect(await task()).toMatchObject({ status: "blocked" });
    expect(await t.db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${t.issueId} and ${agentWakeupRequests.status} in ('queued', 'claimed')`)).toEqual([]);
  }, 300_000);
});

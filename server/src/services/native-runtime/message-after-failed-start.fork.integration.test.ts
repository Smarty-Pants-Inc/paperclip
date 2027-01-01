import { randomUUID } from "node:crypto";
import { and, asc, eq, isNotNull, like, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";

// Fork: a person's message whose start failed is saved as a request that waits. It used to wait for good in a task that is no chat,
// also when a later turn went well. Real queue, worker, executor and Runner. The start is broken where a machine without room breaks
// it: after the run was claimed and before anything went to the model.
describeEmbeddedPostgres("a message whose start failed", () => {
  const open = piConversationFixture();

  async function task() {
    const t = await open(), ben = randomUUID();
    await t.db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "admin" });
    const say = async (person: string, body: string) => {
      // As the board's own route: a person's words open a finished task again.
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(and(eq(issues.id, t.issueId), eq(issues.status, "done")));
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user",
        authorUserId: person, body }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: person,
        payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return comment!.id;
    };
    const waiting = () => t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"))).orderBy(asc(agentWakeupRequests.requestedAt));
    /** The runs whose turn was asked for this message, by their end. History alone is no request. */
    const askedFor = async (id: string) => (await t.runs()).filter(run =>
      JSON.stringify((run.runnerProfileJson as Record<string, unknown> | null)?.nativeExecutionInput ?? {})
        .includes(`request from the user, message ${id}`)).map(run => run.status);
    const page = async () => {
      const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      return await taskInterruptionPresentation(t.db, issue!) as { state: string; canRetry?: boolean } | null;
    };
    const settle = async () => {
      for (let pass = 0; pass < 3; pass++) { await t.drain(); await t.heartbeat.resumeDeferredExecutionReceipts({}); }
      return t.drain();
    };
    return { ...t, ben, ada: t.owner, say, waiting, askedFor, page, settle };
  }

  const noRoom = "no room on this machine";

  realProcessIt.each(["another person", "the same person"])("is answered when %s wrote during that start", async who => {
    const t = await task();
    let second = "", starts = 0;
    t.edits.beforeDispatch = async () => {
      if (starts++) return;
      second = await t.say(who === "another person" ? t.ben : t.ada, "Check the orange ledger");
      throw new Error(noRoom);
    };
    const first = await t.say(t.ada, "Check the violet ledger");
    await t.settle();
    expect((await t.runs())[1]!.error).toContain(noRoom);
    expect(await t.askedFor(second)).toEqual(["succeeded"]);
    expect(await t.askedFor(first), "once").toEqual(["succeeded"]);
    // Another person's words are a request of their own.
    expect((await t.runs()).slice(2).map(run => run.responsibleUserId)).toEqual(who === "another person" ? [t.ben, t.ada] : [t.ada]);
    expect(await t.waiting()).toEqual([]);
  }, 180_000);

  realProcessIt("is answered once when nobody writes, and not again with the next message", async () => {
    const t = await task();
    let starts = 0;
    t.edits.beforeDispatch = async () => { if (!starts++) throw new Error(noRoom); };
    const first = await t.say(t.ada, "Check the violet ledger");
    await t.settle();
    expect(await t.askedFor(first)).toEqual(["succeeded"]);
    expect(await t.waiting()).toEqual([]);
    for (const person of [t.ben, t.ada]) {
      const next = await t.say(person, "Check the orange ledger");
      await t.settle();
      expect(await t.askedFor(next)).toEqual(["succeeded"]);
    }
    expect(await t.askedFor(first)).toEqual(["succeeded"]);
  }, 180_000);

  // A server before this change answered such a message from the task's history and left its request lying.
  realProcessIt.each(["another person", "the same person"])("is not asked again by the words of %s when a turn that went well had it in its history", async who => {
    const t = await task();
    let starts = 0;
    t.edits.beforeDispatch = async () => { if (!starts++) throw new Error(noRoom); };
    const first = await t.say(t.ada, "Check the violet ledger");
    await t.settle();
    await t.db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null })
      .where(like(agentWakeupRequests.idempotencyKey, "continuous-unanswered:%"));
    // That server's retry had the message in its history only, so the run says nothing of a request.
    await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'firstTurnQueuedInput' - 'wakeCommentIds' - 'parkedInputTaken'` })
      .where(and(eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.status, "succeeded"), isNotNull(heartbeatRuns.retryOfRunId)));
    expect(await t.waiting()).toHaveLength(1);
    const asked = await t.askedFor(first);
    const next = await t.say(who === "another person" ? t.ben : t.ada, "Check the orange ledger");
    await t.settle();
    expect(await t.askedFor(next)).toEqual(["succeeded"]);
    expect(await t.askedFor(first)).toEqual(asked);
  }, 180_000);

  realProcessIt.each(["a closed task", "a closed task of an outside chat"])("starts nothing by itself in %s where an older server left it lying", async where => {
    const t = await task();
    let starts = 0;
    t.edits.beforeDispatch = async () => { if (!starts++) throw new Error(noRoom); };
    await t.say(t.ada, "Check the violet ledger");
    await t.settle();
    await t.db.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null })
      .where(like(agentWakeupRequests.idempotencyKey, "continuous-unanswered:%"));
    await t.db.update(issues).set({ status: "done", ...(where.endsWith("outside chat") ? { originKind: "chat_channel" } : {}) }).where(eq(issues.id, t.issueId));
    const runs = (await t.runs()).length;
    // What a server does by itself when it starts, and after that.
    await t.heartbeat.reapOrphanedRuns();
    await t.heartbeat.promoteDueScheduledRetries();
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.settle();
    expect((await t.runs()).length).toBe(runs);
    expect(await t.waiting()).toHaveLength(1);
  }, 180_000);

  // A chat has its own Retry, and messages that are long over can lie there.
  realProcessIt("stays as it was in a task of an outside chat", async () => {
    const t = await task();
    await t.db.update(issues).set({ originKind: "chat_channel" }).where(eq(issues.id, t.issueId));
    let starts = 0;
    t.edits.beforeDispatch = async () => {
      if (starts++) return;
      await t.say(t.ben, "Check the orange ledger");
      throw new Error(noRoom);
    };
    const first = await t.say(t.ada, "Check the violet ledger");
    await t.settle();
    await t.say(t.ada, "Check the green ledger");
    await t.settle();
    expect(await t.askedFor(first)).toEqual([]);
    expect((await t.waiting()).map(wake => wake.requestedByActorId)).toEqual([t.ada]);
  }, 180_000);

  realProcessIt("is held back by a Stop that a person pressed since", async () => {
    const t = await task();
    let starts = 0;
    t.edits.beforeDispatch = async () => {
      const start = starts++;
      if (start === 0) await t.say(t.ben, "Check the orange ledger");
      if (start === 0) throw new Error(noRoom);
      if (start === 1) await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId,
        status: "cancelled", finishedAt: new Date(), contextSnapshot: { issueId: t.issueId },
        resultJson: { personStop: { requestedAt: new Date().toISOString(), userId: t.ada } } });
    };
    const first = await t.say(t.ada, "Check the violet ledger");
    await t.settle();
    expect((await t.runs()).filter(run => run.status === "succeeded").map(run => run.responsibleUserId)).toEqual([t.ada, t.ben]);
    expect(await t.askedFor(first)).toEqual([]);
    expect((await t.waiting()).map(wake => wake.requestedByActorId)).toEqual([t.ada]);
  }, 180_000);

  realProcessIt("starts once more after another person's answer, and then waits for its person", async () => {
    const t = await task();
    let starts = 0;
    t.edits.beforeDispatch = async () => {
      const start = starts++;
      if (start === 0) await t.say(t.ben, "Check the orange ledger");
      if (start !== 1) throw new Error(noRoom);
    };
    const first = await t.say(t.ada, "Check the violet ledger");
    for (let pass = 0; pass < 3; pass++) await t.settle();
    // Its own second start, and the one that the server gives every failed start.
    expect((await t.runs()).slice(1).map(run => [run.status, run.responsibleUserId])).toEqual([
      ["failed", t.ada], ["succeeded", t.ben], ["failed", t.ada], ["failed", t.ada]]);
    expect(await t.askedFor(first)).toEqual([]);
    expect((await t.waiting()).map(wake => wake.requestedByActorId)).toEqual([t.ada]);
    expect(await t.page()).toMatchObject({ canRetry: true });
  }, 180_000);
});

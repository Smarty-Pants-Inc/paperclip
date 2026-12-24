// Fork: a start fell before its turn, the server began a new conversation, and the task's own one, saved and whole, was refused for good.
// An operator orders the way back (ordered-way-back.fork.ts). Real queue, worker, routes, PostgreSQL, object store, executor and Runner; the
// sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { activityLog, agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups,
  nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { activityRoutes } from "../../routes/activity.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { aiConnectionService } from "../ai-connections.js";
import { releaseSettledNativeRunProcess } from "../native-local-process-stop.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { findWayBack, orderWayBack, takeUpWayBack } from "./ordered-way-back.fork.js";

describeEmbeddedPostgres("a way back into a task's earlier conversation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // The plays share one database: a task that an earlier play left waiting would be served in this one.
    await t.db.update(issues).set({ status: "cancelled" }).where(ne(issues.id, t.issueId));
    await t.db.update(agentWakeupRequests).set({ status: "cancelled" }).where(and(ne(agentWakeupRequests.agentId, t.agentId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])));
    await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(ne(heartbeatRuns.agentId, t.agentId), inArray(heartbeatRuns.status, ["queued", "scheduled_retry"])));
  });
  const shares = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  afterEach(async () => { if (shares === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = shares; await t?.close(); });

  type Run = Awaited<ReturnType<typeof t.runs>>[number];
  const run = async (id: string) => (await t.runs()).find(row => row.id === id)!;
  const pause = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
  /** What the person says is answered, by the server's own work. */
  async function answered(words: string, context: Record<string, unknown> = {}, how: () => Promise<unknown> = () => t.say(words, context)) {
    const before = (await t.turns()).length;
    await how();
    await serverWorksUntil(t, async () => (await t.turns()).length > before, 150_000);
    await t.drain();
    expect((await t.turns()).length, "one turn").toBe(before + 1);
    return { last: (await t.runs()).at(-1)!, turn: (await t.turns()).at(-1)! };
  }
  /** One finished turn, saved. The next start falls before its turn, and the server decides that the task begins anew. */
  async function fallen() {
    await t.say("Check March.");
    const [good] = await t.drain();
    expect(good!.status, good!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await pause();
    t.provider.refuse = ({ direction }) => direction === "in";
    await t.say("Check April too.");
    await t.drain();
    t.provider.refuse = () => false;
    const fell = (await t.runs())[1]!;
    expect(fell.status).toBe("failed");
    expect(await t.turns()).toHaveLength(1);
    // As the server's decision leaves it (fresh-continuation-fallback.ts), with a new start that came to nothing.
    await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('freshContinuationSupersededAt', clock_timestamp())` }).where(eq(heartbeatRuns.id, fell.id));
    await t.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", recoveryState: "blocked", leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: null, controlDeadlineAt: null,
      failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || '{"replacementDenied":"fresh_continuation"}'::jsonb` }).where(eq(nativeRunFinalizations.runId, fell.id));
    await t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await t.db.update(issues).set({ status: "todo", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    return { good: good as Run, fell };
  }
  /** The same, and a new conversation has answered since. */
  async function begunAnew() {
    const { good, fell } = await fallen(), { last: other, turn } = await answered("Please go on.");
    expect(other.status, other.error ?? "").toBe("succeeded");
    expect(other.nativeSessionId, "today the old conversation is refused").not.toBe(good.nativeSessionId);
    expect(turn.before).toBe(0);
    await pause();
    return { good, fell: await run(fell.id), other };
  }
  const order = (good: Run) => orderWayBack(t.db, { companyId: t.companyId, issueId: t.issueId, goodRunId: good.id, orderedBy: t.owner });
  const told = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))).map(row => row.body);
  const person = async () => {
    const id = randomUUID();
    await t.db.insert(authUsers).values({ id, name: "Second", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "admin" });
    return id;
  };

  /** What another person writes in the task. */
  async function saidBy(person: string, body: string) {
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return comment!;
  }

  boxIt.each([["one server", ""], ["servers that share their work", "true"]])("the next message goes on in the earlier conversation, and the one after it (%s)", async (_name, shared) => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = shared;
    const { good, fell: { id: fellId }, other } = await begunAnew(), runs = (await t.runs()).length;
    // The server puts the process of every ended run away once its sandbox is let go, also without an order. That is over before the order comes.
    await expect.poll(() => releaseSettledNativeRunProcess(t.db, fellId), { timeout: 60_000, interval: 250 }).toBe("skipped");
    const fell = await run(fellId);
    expect(fell.processPid).toBeNull();
    expect(await order(good)).toEqual({ ready: true, runId: good.id, from: other.nativeSessionId, to: good.nativeSessionId, forUserId: t.owner });
    await t.drain();
    expect(await t.runs(), "the order starts nothing").toHaveLength(runs);
    const { last, turn } = await answered("And May?");
    expect(last.status, last.error ?? "").toBe("succeeded");
    expect(last.nativeSessionId).toBe(good.nativeSessionId);
    expect(turn.before, "it knows its own turn").toBe(1);
    expect(turn.text).toContain(`Another conversation worked here since (run ${other.id}). What was said in it is in the messages of this turn. Look at your files before you go on.`);
    for (const words of ["Check April too.", "Please go on.", "And May?"]) expect.soft(turn.text, words).toContain(words);
    expect((await told()).filter(body => body.includes("earlier conversation"))).toEqual(["Your agent is back in the earlier conversation of this task, as it was ordered. It gets what was said in the other one since."]);
    await pause();
    const next = await answered("And June?");
    expect(next.last.nativeSessionId).toBe(good.nativeSessionId);
    expect(next.turn.before).toBe(2);
    expect(next.turn.text).not.toContain("Another conversation worked here since");
    // No row of an old run is written: neither by the order nor by the runs after it.
    const { updatedAt: _was, ...as } = fell, { updatedAt: _is, ...is } = await run(fell.id);
    expect(is).toEqual(as);
    expect(await t.db.select({ by: activityLog.actorId, details: activityLog.details }).from(activityLog).where(and(eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.conversation_way_back_ordered"))))
      .toMatchObject([{ by: t.owner, details: { goodRunId: good.id, fromConversation: other.nativeSessionId, toConversation: good.nativeSessionId } }]);
  }, 420_000);

  boxIt("without an order the task stays in the new conversation", async () => {
    const { other } = await begunAnew();
    expect((await answered("And May?")).last.nativeSessionId).toBe(other.nativeSessionId);
  }, 300_000);

  boxIt("an entry that no person wrote is no order, also when it says the same", async () => {
    const { good, other } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    expect(await t.db.update(activityLog).set({ actorType: "plugin", actorId: "history-writer" }).where(and(eq(activityLog.entityId, t.issueId),
      eq(activityLog.action, "issue.conversation_way_back_ordered"))).returning({ id: activityLog.id })).toHaveLength(1);
    expect((await answered("And May?")).last.nativeSessionId).toBe(other.nativeSessionId);
  }, 300_000);

  boxIt("goes back also when no new conversation has answered yet", async () => {
    const { good } = await fallen();
    expect(await order(good), "the sandbox of the fallen start is not put away yet").toEqual({ ready: false, reason: "still_ending" });
    await serverWorksUntil(t, async () => (await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.issueId, t.issueId), inArray(environmentLeases.status, ["active", "pending_cleanup"])))).length === 0, 120_000);
    expect(await order(good)).toMatchObject({ ready: true });
    const { last, turn } = await answered("Please go on.");
    expect(last.nativeSessionId).toBe(good.nativeSessionId);
    expect(turn.before).toBe(1);
    expect(turn.text).toContain("You are back in this conversation. Nobody has worked on the task since your last turn.");
    expect(turn.text).toContain("Check April too.");
  }, 300_000);

  boxIt("goes back into another sandbox when the old one is gone", async () => {
    const { good } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
    const { last, turn } = await answered("And May?");
    expect(last.nativeSessionId, last.error ?? "").toBe(good.nativeSessionId);
    expect(turn.before).toBe(1);
  }, 420_000);

  /** What a person reads when the order didn't work. */
  const givenUp = async () => (await told()).filter(body => body.includes("earlier conversation"));
  const NOT_BACK = "Your agent couldn’t go back to the earlier conversation of this task, as it was ordered.";
  const TRIED = `${NOT_BACK} It was tried twice. The order is over.`;
  const backs = async () => (await t.runs()).filter(run => (run.runnerProfileJson as any)?.lastSavedTurn?.sandbox === "ordered");
  /** In which conversation a run was. */
  const which = (run: Run, good: Run, other: Run) => run.nativeSessionId === good.nativeSessionId ? "the earlier one" : run.nativeSessionId === other.nativeSessionId ? "the present one" : "a new one";

  boxIt.each(["an upload is refused", "an upload is refused to another server", "the save can't be opened", "the save isn't accepted any more"])(
    "starts that fall on the way back: it is tried again, and then the message is answered in the present conversation, once (%s)", async why => {
    const { good, other } = await begunAnew();
    const unfit = why === "the save isn't accepted any more", said = unfit ? `${NOT_BACK} That conversation doesn’t fit your agent’s settings of now. Your agent goes on in the present one.` : TRIED;
    if (unfit) await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} || '{"nativeToolContractFingerprint":"another"}'::jsonb` }).where(eq(heartbeatRuns.id, good.id));
    expect(await order(good)).toMatchObject({ ready: true });
    let refused = 0;
    if (why.startsWith("an upload")) t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && refused++ < 1;
    if (why === "the save can't be opened") {
      await t.db.update(nativeHarnessBackups).set({ manifestSha256: `sha256:${"0".repeat(64)}` }).where(and(eq(nativeHarnessBackups.runId, good.id), eq(nativeHarnessBackups.status, "current")));
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
    }
    const elsewhere = why.endsWith("another server") ? (await t.otherServer()).wakeup : undefined;
    const { last, turn } = await answered("And May?", {}, () => t.say("And May?", {}, elsewhere));
    if (why.startsWith("an upload")) expect(refused).toBeGreaterThan(0);
    expect((await backs()).map(run => run.status)).toEqual(unfit ? ["failed"] : ["failed", "failed"]);
    expect(last.status, last.error ?? "").toBe("succeeded");
    expect({ in: which(last, good, other), knows: turn.before }).toEqual({ in: "the present one", knows: 1 });
    expect(await t.heard("And May?")).toBe(1);
    expect(await givenUp()).toEqual([said]);
    await pause();
    const next = await answered("And June?");
    expect({ in: which(next.last, good, other), knows: next.turn.before }, "and it stays there").toEqual({ in: "the present one", knows: 2 });
    expect(await givenUp(), "said once").toEqual([said]);
    if (why !== "an upload is refused") return;
    await pause();
    // The half-copied conversation still lies in this sandbox, and nobody opens it there. In another one it opens.
    for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
    expect(await order(good), "it can be ordered again").toMatchObject({ ready: true });
    const back = await answered("And July?");
    expect({ in: which(back.last, good, other), knows: back.turn.before }).toEqual({ in: "the earlier one", knows: 1 });
  }, 420_000);

  boxIt.each(["the same person", "another person"])("a message that comes while the way back falls, from %s, is heard once", async who => {
    const { good, other } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    let refused = 0;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "in" || !to.includes("/sessions/") || refused++) return false;
      await (who === "the same person" ? t.say("And June?") : saidBy(await person(), "And June?"));
      return true;
    };
    await t.say("And May?");
    await serverWorksUntil(t, async () => await t.heard("And May?") > 0 && await t.heard("And June?") > 0, 200_000);
    await t.drain();
    expect([await t.heard("And May?"), await t.heard("And June?")]).toEqual([1, 1]);
    const after = (await t.runs()).filter(run => run.status === "succeeded").slice(2);
    // Another person doesn't go on in this person's conversation. That is the rule also without an order.
    if (who === "the same person") expect(new Set(after.map(run => which(run, good, other)))).toEqual(new Set(["the present one"]));
    else expect(after.map(run => [run.responsibleUserId === t.owner, which(run, good, other)])).toEqual([[false, "a new one"]]);
  }, 420_000);

  boxIt("the program never answers while it opens the earlier conversation: the message is answered there at another try or in the present one, and one line says which", async () => {
    const { good, other } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    await t.holdNextResume();
    await t.say("And May?");
    await serverWorksUntil(t, async () => await t.heard("And May?") > 0, 150_000);
    await t.drain();
    process.stdout.write(`SEEN ${JSON.stringify({ heard: await t.heard("And May?"), runs: (await t.runs()).slice(3).map(run => [run.status, run.errorCode, which(run, good, other)]), holds: (await t.holds()).map(hold => [hold.cause, hold.ownerType, hold.status, hold.evidence.recoveryMode, (hold.evidence.freshContinuationCheck as any)?.reason]), said: await givenUp() })}\n`);
    expect(await t.heard("And May?")).toBe(1);
    const at = which((await t.runs()).at(-1)!, good, other);
    expect(at).not.toBe("a new one");
    expect(await givenUp()).toEqual([at === "the present one" ? `${NOT_BACK} It was tried once, and it can’t be tried again now. Your agent goes on in the present one.`
      : "Your agent is back in the earlier conversation of this task, as it was ordered. It gets what was said in the other one since."]);
  }, 420_000);

  boxIt("a Stop while the earlier conversation is being opened leaves the task where it is, and the next message is answered there or in the earlier one, never in a new one", async () => {
    const { good, other } = await begunAnew(), pointer = async () => (await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId)))
      .map(row => [row.sessionParamsJson?.sessionId, row.lastRunId]), was = await pointer();
    expect(await order(good)).toMatchObject({ ready: true });
    let stop: Promise<unknown> | undefined;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction === "in" && to.includes("/sessions/")) stop ??= t.runs().then(runs => t.heartbeat.cancelRun(runs.at(-1)!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } }));
      return false;
    };
    await t.say("And May?");
    await t.drain();
    await stop;
    const [stopped] = await backs();
    expect(stopped!.status).toBe("cancelled");
    expect(await t.turns(), "it was stopped before its turn").toHaveLength(2);
    expect(await pointer()).toEqual(was);
    t.provider.refuse = () => false;
    const { last, turn } = await answered("And June?");
    // The stopped start can have saved the conversation once more, as its own. Then nobody goes back to the ordered save.
    const at = which(last, good, other), present = at === "the present one";
    expect({ at, knows: turn.before }).toEqual({ at: present ? at : "the earlier one", knows: 1 });
    expect(await givenUp()).toEqual([present ? `${NOT_BACK} It was tried once, and it can’t be tried again now. Your agent goes on in the present one.`
      : "Your agent is back in the earlier conversation of this task, as it was ordered. It gets what was said in the other one since."]);
  }, 420_000);

  boxIt("the only turn of the other conversation worked and was stopped: the agent and the person hear that it was there", async () => {
    const { good } = await fallen(), before = (await t.turns()).length;
    await t.endlessNextTurn();
    void t.say("Book May into month.txt.").catch(() => undefined);
    // The server's work doesn't come to rest while this turn goes on.
    const working = serverWorksUntil(t, async () => (await t.turns()).length > before, 90_000).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(before + 1);
    const stopped = (await t.runs()).at(-1)!;
    await expect.poll(async () => (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, stopped.id), eq(heartbeatRunEvents.eventType, "turn.started")))).length, { timeout: 60_000 }).toBeGreaterThan(0);
    // This turn doesn't take the Stop. Its sandbox is gone a while after that, and then nothing holds the run any more.
    const quiet = (what: Promise<unknown>) => Promise.race([what.catch(() => undefined), new Promise(done => setTimeout(done, 30_000))]);
    const stop = t.heartbeat.cancelRun(stopped.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } }).catch(() => undefined);
    await expect.poll(async () => (await run(stopped.id)).status, { timeout: 60_000 }).toBe("cancelled");
    for (const box of t.boxes.values()) box.halt();
    await quiet(Promise.all([stop, working]).then(() => t.drain()));
    await serverWorksUntil(t, async () => (await t.db.select().from(environmentLeases).where(and(eq(environmentLeases.issueId, t.issueId), inArray(environmentLeases.status, ["active", "pending_cleanup"])))).length === 0, 60_000);
    expect(stopped.nativeSessionId ?? (await run(stopped.id)).nativeSessionId).not.toBe(good.nativeSessionId);
    await quiet(pause());
    expect(await order(good)).toMatchObject({ ready: true });
    const { last, turn } = await answered("And June?");
    expect(last.nativeSessionId).toBe(good.nativeSessionId);
    expect.soft(turn.text).toContain(`Another conversation worked here since (run ${stopped.id}).`);
    expect.soft(turn.text).not.toContain("Nobody has worked on the task");
    expect.soft(await givenUp()).toEqual(["Your agent is back in the earlier conversation of this task, as it was ordered. It gets what was said in the other one since."]);
  }, 420_000);

  boxIt("another agent's turn on the task doesn't end the order", async () => {
    const { good } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    const [colleague] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Reviewer", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [theirs] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: colleague!.id, issueId: t.issueId, status: "succeeded", startedAt: new Date(), finishedAt: new Date(), responsibleUserId: t.owner }).returning();
    await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: theirs!.id, agentId: colleague!.id, seq: 1, eventType: "turn.started" });
    const { last, turn } = await answered("And May?");
    expect(last.nativeSessionId).toBe(good.nativeSessionId);
    expect(turn.before).toBe(1);
  }, 420_000);

  boxIt.each([["the save is gone", "its saved copy is gone"], ["the task has another folder", "it can’t be opened any more"]])("%s when the start looks: the message is answered in the present conversation, and one line says why", async (what, why) => {
    const { good, other } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    if (what === "the save is gone") await t.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(and(eq(nativeHarnessBackups.runId, good.id), eq(nativeHarnessBackups.status, "current")));
    else await t.db.update(heartbeatRuns).set({ runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativeExecutionInput,binding,executionWorkspaceId}', to_jsonb(${randomUUID()}::text))` }).where(eq(heartbeatRuns.id, good.id));
    const { last } = await answered("And May?");
    expect(last.nativeSessionId).toBe(other.nativeSessionId);
    expect(await givenUp()).toEqual([`Your agent couldn’t go back to this task’s earlier conversation, because ${why}. It goes on in the current one.`]);
  }, 420_000);

  boxIt("a start that carries another person's message as well doesn't take the order up", async () => {
    const { good } = await begunAnew(), second = await person();
    expect(await order(good)).toMatchObject({ ready: true });
    const [mine, theirs] = await t.db.insert(issueComments).values([t.owner, second].map(authorUserId => ({ companyId: t.companyId, issueId: t.issueId, authorType: "user" as const, authorUserId, body: "And May?" }))).returning();
    const [starts] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, status: "running", responsibleUserId: t.owner }).returning();
    const [taskSession] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId));
    const takesUp = async (ids: string[]) => (await takeUpWayBack(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, runId: starts!.id, person: t.owner,
      context: { wakeCommentId: ids.at(-1), wakeCommentIds: ids }, taskSession: taskSession! }))?.taskSession.sessionParamsJson?.sessionId ?? null;
    expect(await takesUp([theirs!.id, mine!.id])).toBeNull();
    expect(await takesUp([mine!.id])).toBe(good.nativeSessionId);
    await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, starts!.id));
  }, 300_000);

  boxIt("the AI account of the earlier conversation is not the one of now: the order says so, and a start that finds it goes on in the present conversation", async () => {
    const accounts: Record<string, unknown> = {};
    const use = async (name: string) => {
      accounts[name] ??= await aiConnectionService(t.db).save(t.companyId, t.owner, { provider: "openrouter", method: "api_key", ownership: "shared", routing: { kind: "openrouter", protocol: "chat", auth: "bearer", models: [] },
        name, apiKey: `fixture-${name}`, agentIds: [], allAgents: true }, `fixture-${name}`);
      await t.db.update(agents).set({ runtimeConfig: { aiConnection: { provider: "openrouter", method: "api_key", mode: "shared", ...accounts[name] as object } } }).where(eq(agents.id, t.agentId));
    };
    await use("first");
    const { good } = await fallen();
    await use("second");
    const { last: other, turn: anew } = await answered("Please go on.");
    expect({ in: which(other, good, good), knows: anew.before }).toEqual({ in: "a new one", knows: 0 });
    await pause();
    expect(await order(good)).toEqual({ ready: false, reason: "another_account" });
    // The account can change after the order.
    await use("first");
    expect(await order(good)).toMatchObject({ ready: true });
    await use("second");
    const { last, turn } = await answered("And May?");
    expect({ in: which(last, good, other), knows: turn.before }).toEqual({ in: "the present one", knows: 1 });
    expect(turn.text).not.toContain("Another conversation worked here since");
    expect(await backs(), "no start fell for it").toEqual([]);
    expect(await givenUp()).toEqual([`${NOT_BACK} That conversation used another AI account. Your agent goes on in the present one.`]);
  }, 420_000);

  boxIt.each(["asks for a new session", "is another one"])("the person who writes %s: the order is not taken up, and it is over once that run has its turn", async who => {
    const { good, other } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    if (who === "is another one") {
      const second = await person();
      await answered("", {}, () => saidBy(second, "What about May?"));
    } else await answered("Begin again.", { forceFreshSession: true });
    const between = (await t.runs()).at(-1)!;
    expect(between.nativeSessionId).not.toBe(good.nativeSessionId);
    if (who === "asks for a new session") expect(between.nativeSessionId).not.toBe(other.nativeSessionId);
    await pause();
    expect((await answered("And June?")).last.nativeSessionId).not.toBe(good.nativeSessionId);
  }, 420_000);

  boxIt("is not ready where anything is not exactly as asked, and then writes nothing", async () => {
    const { good, fell, other } = await begunAnew();
    const ask = async (id = good.id) => { const found = await orderWayBack(t.db, { companyId: t.companyId, issueId: t.issueId, goodRunId: id, orderedBy: t.owner }); return found.ready ? "ready" : found.reason; };
    /** The answer while this is so; then everything is as before. */
    const while_ = async (change: () => Promise<() => Promise<unknown>>) => { const undo = await change(); const answer = await ask(); await undo(); return answer; };
    const onRun = (id: string, set: Partial<typeof heartbeatRuns.$inferInsert>) => async () => {
      const was = await run(id), back = Object.fromEntries(Object.keys(set).map(key => [key, was[key as keyof Run]]));
      await t.db.update(heartbeatRuns).set(set).where(eq(heartbeatRuns.id, id));
      return () => t.db.update(heartbeatRuns).set(back).where(eq(heartbeatRuns.id, id));
    };
    const event = async (runId: string, eventType: string) => {
      const [row] = await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId, agentId: t.agentId, seq: 1_000_000, eventType, payload: {} } as never).returning();
      return () => t.db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.id, row!.id));
    };
    const onIssue = (set: Partial<typeof issues.$inferInsert>, back: Partial<typeof issues.$inferInsert>) => async () => {
      await t.db.update(issues).set(set).where(eq(issues.id, t.issueId));
      return () => t.db.update(issues).set(back).where(eq(issues.id, t.issueId));
    };
    expect(await ask(randomUUID())).toBe("run_not_found");
    expect(await ask(fell.id), "a run that did not finish").toBe("not_a_finished_turn");
    expect(await ask(other.id), "where the task is").toBe("already_there");
    expect(await while_(onRun(other.id, { status: "running" }))).toBe("a_run_is_working");
    expect(await while_(onRun(good.id, { resultJson: { ...good.resultJson, freshContinuationSupersededAt: new Date().toISOString() } })), "the good run itself is given up").toBe("not_a_finished_turn");
    const save = and(eq(nativeHarnessBackups.runId, good.id), eq(nativeHarnessBackups.status, "current"));
    expect(await while_(async () => { const [row] = await t.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(save).returning();
      return () => t.db.update(nativeHarnessBackups).set({ status: "current" }).where(eq(nativeHarnessBackups.id, row!.id)); })).toBe("no_current_save");
    for (const type of ["session.resumed", "turn.started", "tool.execution.started"]) expect(await while_(() => event(fell.id, type)), type).toBe("worked_since");
    expect(await while_(async () => { const [row] = await t.db.update(environmentLeases).set({ status: "pending_cleanup" }).where(and(eq(environmentLeases.heartbeatRunId, fell.id), inArray(environmentLeases.status, ["expired", "released", "retained", "failed"]))).returning();
      return () => t.db.update(environmentLeases).set({ status: "expired" }).where(eq(environmentLeases.id, row!.id)); })).toBe("still_ending");
    expect(await while_(onRun(other.id, { runnerProfileJson: { ...other.runnerProfileJson, sessionContinuity: { reason: "a new session was asked for" } } }))).toBe("new_conversation_was_asked_for");
    expect(await while_(async () => { const [row] = await t.db.insert(activityLog).values({ companyId: t.companyId, actorType: "user", actorId: t.owner, action: "agent.runtime_session_reset", entityType: "agent", entityId: t.agentId, details: { taskKey: t.issueId } }).returning();
      return () => t.db.delete(activityLog).where(eq(activityLog.id, row!.id)); }), "Reset Sessions").toBe("new_conversation_was_asked_for");
    const input = other.runnerProfileJson as any, moved = structuredClone(input);
    moved.nativeExecutionInput.binding.executionWorkspaceId = randomUUID();
    expect(await while_(onRun(other.id, { runnerProfileJson: moved }))).toBe("another_folder");
    const [colleague] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    expect(await while_(onIssue({ assigneeAgentId: colleague!.id }, { assigneeAgentId: t.agentId }))).toBe("run_not_found");
    expect(await while_(onIssue({ assigneeAgentId: null }, { assigneeAgentId: t.agentId }))).toBe("agent_changed");
    expect(await while_(onIssue({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "waiting", status: "in_review", originKind: "agent_conversation", assigneeUserId: null },
      { conversationAgentId: null, conversationUserId: null, conversationState: null, status: "in_progress", originKind: "manual" }).bind(null))).toBe("chat");
    expect(await t.db.select().from(activityLog).where(and(eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.conversation_way_back_ordered")))).toEqual([]);
    expect(await findWayBack(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, goodRunId: good.id }), "and else it is").toMatchObject({ goodRunId: good.id });

    // The call: an instance admin's only, with the reason in words.
    const app = (isInstanceAdmin: boolean) => { const app = express(); app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin, memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
      app.use("/api", issueRoutes(t.db, getStorageService(), {})); app.use("/api", activityRoutes(t.db)); app.use(errorHandler); return app; };
    const call = (admin: boolean, body: object) => request(app(admin)).post(`/api/issues/${t.issueId}/conversation/go-back`).send(body);
    expect((await call(false, { runId: good.id })).status).toBe(403);
    // Nobody submits the order's entry directly, however it is spelled. Any other entry goes in as before.
    const entry = (action: string) => request(app(true)).post(`/api/companies/${t.companyId}/activity`).send({ actorType: "user", actorId: t.owner, action, entityType: "issue", entityId: t.issueId });
    for (const action of ["issue.conversation_way_back_ordered", " Issue.Conversation_Way_Back_Ordered "]) expect((await entry(action)).status, action).toBe(403);
    expect((await entry("issue.looked_at")).status).toBe(201);
    expect((await call(true, {})).status).toBe(400);
    expect(await call(true, { runId: fell.id })).toMatchObject({ status: 409, body: { ready: false, reason: "not_a_finished_turn", error: "Not ready. The run did not end with a saved, finished turn of its own conversation." } });
    expect(await call(true, { runId: good.id })).toMatchObject({ status: 200, body: { ready: true, runId: good.id, to: good.nativeSessionId } });
  }, 420_000);
});

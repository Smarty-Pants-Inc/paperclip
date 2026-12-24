// Fork: a start fell before its turn, the server began a new conversation, and the task's own one, saved and whole, was refused for good.
// An operator orders the way back (ordered-way-back.fork.ts). Real queue, worker, routes, PostgreSQL, object store, executor and Runner; the
// sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups,
  nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { activityRoutes } from "../../routes/activity.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { findWayBack, orderWayBack } from "./ordered-way-back.fork.js";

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
  async function answered(words: string, context: Record<string, unknown> = {}, how = () => t.say(words, context)) {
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
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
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

  boxIt.each([["one server", ""], ["servers that share their work", "true"]])("the next message goes on in the earlier conversation, and the one after it (%s)", async (_name, shared) => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = shared;
    const { good, fell, other } = await begunAnew(), runs = (await t.runs()).length;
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

  boxIt("starts that fall on the way back: it is tried twice, and then the message is answered in a new conversation, once", async () => {
    const { good } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    let refused = 0;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && refused++ < 1;
    const { last } = await answered("And May?");
    expect(refused).toBeGreaterThan(0);
    expect((await t.runs()).filter(run => (run.runnerProfileJson as any)?.lastSavedTurn?.sandbox === "ordered").map(run => run.status)).toEqual(["failed", "failed"]);
    expect(last.status, last.error ?? "").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(good.nativeSessionId);
    expect(await t.heard("And May?")).toBe(1);
  }, 420_000);

  boxIt.each(["asks for a new session", "is another one"])("the person who writes %s: the order is not taken up, and it is over once that run has its turn", async who => {
    const { good, other } = await begunAnew();
    expect(await order(good)).toMatchObject({ ready: true });
    if (who === "is another one") {
      const second = await person();
      await answered("", {}, async () => {
        const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: second, body: "What about May?" }).returning();
        await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
        return t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: second,
          payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } }) as never;
      });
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

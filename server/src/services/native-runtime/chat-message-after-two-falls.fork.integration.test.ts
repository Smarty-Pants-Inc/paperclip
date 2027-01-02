// Fork: somebody writes to an agent from Telegram, and the task's saved conversation does not open. The server has no start of its own on such a
// task, so the message stayed unanswered as soon as its run fell. Now its own request comes back: once more for the saved conversation, and after
// the second fall for a new one. The answer goes to the chat it came from. The real chat service, queue, PostgreSQL, executor and Runner; in the
// last play the sandbox's files are saved as well. Only Telegram, the model and the sandbox's provider are stand-ins.
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { telegramOn } from "../../__tests__/helpers/telegram-on-task.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const VIOLET = "Check the violet ledger", ORANGE = "Check the orange ledger", GREEN = "Check the green ledger", ANSWER = "March checked.";
type Channel = Awaited<ReturnType<typeof telegramOn>>;

describeEmbeddedPostgres("a message from a connected chat when the saved conversation does not open", () => {
  const open = piConversationFixture(), channels: Channel[] = [];
  afterEach(async () => { for (const channel of channels.splice(0)) await channel.shutdown(); });
  async function task() {
    const t = await open();
    // The plays share one database: what an earlier play left open would be served in this one.
    await t.db.update(issues).set({ status: "cancelled" }).where(ne(issues.id, t.issueId));
    await t.db.update(agentWakeupRequests).set({ status: "cancelled" }).where(and(ne(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "cancelled" }).where(and(ne(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.status, "active")));
    const telegram = await telegramOn(t), before = (await t.opens()).length;
    channels.push(telegram);
    const wakes = () => t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId));
    // Where no conversation opens, the Runner can't be closed in order either.
    const drain = () => t.drain().catch(error => { if (!String(error).includes("did not durably suspend")) throw error; });
    return { ...t, telegram, wakes,
      opened: async () => (await t.opens()).slice(before).map(open => open.split(":")[0]),
      /** The runs after the first turn: how each ended, where it was asked, and whether it stood in the first turn's conversation. */
      later: async () => (await t.runs()).slice(1).map(run => [run.status, String(run.contextSnapshot?.source), run.nativeSessionId === t.first.nativeSessionId ? "saved" : "new"]),
      async person() {
        const id = randomUUID();
        await t.db.insert(authUsers).values({ id, name: "Second", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "admin" });
        return id;
      },
      /** This person writes on the task's page. */
      async write(body: string, person = t.owner) {
        const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
          payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      },
      /** The provider ends so often in a row while it opens the saved conversation, and is well again then. `during`: what happens meanwhile, at each. */
      async falls(times: number, during: (fall: number, runId: string) => Promise<unknown> = async () => undefined, how = "exit") {
        let fall = 0;
        await writeFile(t.mode, how);
        t.edits.beforeResume = async ({ binding: { runId } }) => {
          if (++fall > times) await writeFile(t.mode, "ok");
          else await during(fall, runId);
        };
      },
      /** What the server does by itself. Nobody writes or presses. */
      async passes() {
        for (let pass = 0; pass < 6; pass++) {
          await drain();
          await settleUnrecoverableExecutions(t.db, new Date());
          await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
          // A pass leaves a message alone that it saw within the last half minute.
          await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
          await t.heartbeat.resumeDeferredExecutionReceipts({});
          await t.heartbeat.reconcileStrandedAssignedIssues();
          await drain();
          await telegram.passes();
        }
      } };
  }
  const CHAT = "chat:telegram", PAGE = "issue.comment";

  realProcessIt.each([[1, "saved"], [2, "new"]] as const)("the message is answered once in its chat when its run fell %s times, in the %s conversation", async (times, conversation) => {
    const t = await task(), chat = await t.telegram.chatOf(t.owner), [elsewhere] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Another task", status: "done", assigneeAgentId: t.agentId }).returning();
    const others = [await t.telegram.chatOf(await t.person()), await t.telegram.chatOf(await t.person(), elsewhere!.id)];
    await t.falls(times);
    await chat.say(VIOLET);
    await t.passes();
    expect(await t.later()).toEqual([...Array.from({ length: times }, () => ["failed", CHAT, "saved"]), ["succeeded", CHAT, conversation]]);
    expect(await t.opened()).toEqual([...Array.from({ length: times }, () => "thread/resume"), conversation === "new" ? "thread/start" : "thread/resume"]);
    expect((await t.inputs()).filter(text => text.includes(VIOLET))).toHaveLength(1);
    expect(chat.reads()).toEqual([ANSWER]);
    expect(others.map(other => other.reads()), "nobody else's chat hears of it").toEqual([[], []]);
    expect((await t.holds()).filter(hold => hold.status === "active"), "nothing is left for a person to decide").toEqual([]);
  }, 240_000);

  // What a colleague writes behind a chat's waiting request joins it, and one turn gets both. Written before it, it has a request of its own.
  realProcessIt.each(["before", "after"] as const)("the message came while another run fell, and a colleague wrote on the page %s it: after the second fall both reach the agent, and nobody waits", async when => {
    const t = await task(), writer = await t.person(), colleague = await t.person(), chat = await t.telegram.chatOf(writer);
    const theirs = () => t.write(GREEN, colleague);
    await t.falls(2, async fall => {
      if (fall !== 1) return;
      if (when === "before") await theirs();
      await chat.say(ORANGE);
      if (when === "after") await theirs();
    });
    await t.write(VIOLET);
    await t.passes();
    const chatTurn = ["succeeded", CHAT, "new"], pageTurn = ["succeeded", PAGE, "new"];
    expect(await t.later()).toEqual([["failed", PAGE, "saved"], ["failed", CHAT, "saved"], ...(when === "before" ? [pageTurn, chatTurn] : [chatTurn])]);
    expect((await t.inputs()).at(-1)).toContain(when === "before" ? ORANGE : GREEN);
    expect(chat.reads()).toEqual([ANSWER]);
    expect((await t.wakes()).filter(wake => wake.status === "deferred_issue_execution"), "nobody waits any more").toEqual([]);
  }, 240_000);

  realProcessIt("two persons wrote from their own chats: after the second fall each reads one answer in their own", async () => {
    const t = await task(), mine = await t.telegram.chatOf(t.owner), theirs = await t.telegram.chatOf(await t.person());
    await t.falls(2, async fall => { if (fall === 1) await theirs.say(ORANGE); });
    await mine.say(VIOLET);
    await t.passes();
    expect(await t.later()).toEqual([["failed", CHAT, "saved"], ["failed", CHAT, "saved"], ["succeeded", CHAT, "new"], ["succeeded", CHAT, "new"]]);
    expect([mine.reads(), theirs.reads()]).toEqual([[ANSWER], [ANSWER]]);
  }, 240_000);

  realProcessIt("a new conversation does not open either: it ends as it does for a message from the page", async () => {
    const end = async (from: "chat" | "page") => {
      const t = await task(), chat = from === "chat" ? await t.telegram.chatOf(t.owner) : null;
      await t.falls(99, undefined, "exit-open");
      await (from === "chat" ? chat!.say(VIOLET) : t.write(VIOLET));
      await t.passes();
      const runs = await t.runs(), [issue] = await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId));
      expect(chat?.reads() ?? []).toEqual([]);
      return { last: (await t.later()).at(-1)!.filter(word => word !== CHAT && word !== PAGE), code: runs.at(-1)!.errorCode, opened: (await t.opened()).at(-1), task: issue!.status,
        holds: (await t.holds()).filter(hold => hold.status === "active").map(hold => [hold.cause, hold.ownerType]) };
    };
    const chat = await end("chat");
    expect(chat.opened).toBe("thread/start");
    expect(chat.last).toEqual(["failed", "new"]);
    expect(chat).toEqual(await end("page"));
  }, 240_000);

  // A lock holds the run between its failure and its end, until the press is in.
  realProcessIt.each(["the writer", "somebody else"])("%s presses Stop as the run falls: a Stop holds back nobody else's message", async who => {
    const t = await task(), chat = await t.telegram.chatOf(t.owner), userId = who === "the writer" ? t.owner : await t.person(), app = express();
    app.use(express.json(), (req, _res, next) => { req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId], isInstanceAdmin: false } as never; next(); });
    app.use("/api", agentRoutes(t.db), errorHandler);
    let pressed: Promise<number> | undefined;
    await t.falls(1, (_fall, runId) => new Promise<void>(held => {
      pressed = t.db.transaction(async tx => {
        await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runId)).for("no key update");
        held();
        await expect.poll(async () => (await t.runs()).find(run => run.id === runId)!.status, { timeout: 30_000 }).toBe("failed");
        return (await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({})).status;
      });
    }));
    await chat.say(VIOLET);
    await t.passes();
    expect(await pressed).toBe(200);
    expect(chat.reads()).toEqual(who === "the writer" ? [] : [ANSWER]);
    expect((await t.later()).slice(1).map(([status, source]) => [status, source])).toEqual(who === "the writer" ? [] : [["succeeded", CHAT]]);
  }, 240_000);
});

describeEmbeddedPostgres("the same in a sandbox, where each fallen run's files are saved first", () => {
  const fixture = nativeRestartFixture(), WORDS = "Check April too.", NEXT = "Check May too.";
  objectStorage(fixture);
  (boxSupported ? realProcessIt : realProcessIt.skip)("the message is answered once in its chat, in a new conversation after the second fall, and so is the next one that came while it waited", async () => {
    const t = await refusingSandboxTask(fixture);
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    t.provider.reopenRecordedFolder = true;
    const telegram = await telegramOn(t);
    try {
      const chat = await telegram.chatOf(t.owner), [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
      for (const box of t.boxes.values()) box.halt();
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.crashNextResume(2);
      await chat.say(WORDS);
      let minutes = 0, next = false;
      await expect.poll(async () => {
        // A save that did not go through is tried again some minutes later.
        await t.db.execute(sql`update issue_recovery_actions set evidence = jsonb_set(evidence, '{systemRecovery,nextAttemptAt}', '1') where evidence#>>'{systemRecovery,state}' = 'scheduled'`);
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.drainActiveRunExecutions();
        if (!next && (await t.runs()).filter(run => run.status === "failed").length === 2) { next = true; await chat.say(NEXT); }
        await settleUnrecoverableExecutions(t.db, new Date(Date.now() + ++minutes * 60_000));
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
        await t.heartbeat.resumeDeferredExecutionReceipts({});
        await t.drain();
        await telegram.passes();
        return chat.reads().filter(text => text === "Checked.").length;
      }, { timeout: 180_000, interval: 1_000 }).toBe(2);
      const runs = await t.runs(), took = (run: (typeof runs)[number]) => run.contextSnapshot?.wakeCommentId;
      expect(runs.map(run => [run.status, run.nativeSessionId === first!.nativeSessionId])).toEqual([["succeeded", true], ["failed", true], ["failed", true], ["succeeded", false], ["succeeded", false]]);
      expect(took(runs[2]!)).toBe(took(runs[1]!));
      expect(new Set(runs.slice(3).map(took)), "each has a turn of its own").toEqual(new Set([took(runs[1]!), expect.any(String)]));
      expect(new Set(runs.slice(3).map(run => run.nativeSessionId)).size, "one new conversation").toBe(1);
    } finally {
      await telegram.shutdown();
      await t.close();
    }
  }, 400_000);
});
